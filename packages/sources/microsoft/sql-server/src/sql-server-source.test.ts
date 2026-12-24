import assert from 'node:assert/strict';
import { hash, randomUUID } from 'node:crypto';
import { EventEmitter } from 'node:events';
import type { Socket, SocketAddress } from 'node:net';
import type { TestContext } from 'node:test';

import { createClock } from '@sinonjs/fake-timers';
import { Latch, SemaphoreSlim } from '@zukhruf/async';
import { Proxy, StallAfter, Vanish } from '@zukhruf/chaos';
import { type Handler, Server, type Serving, TcpEndpoint } from '@zukhruf/net';
import { test } from '@zukhruf/parameterized-test';
import { MssqlDataSource } from '@zukhruf/sql/mssql';
import {
  SqlServerAuthenticationFailedError,
  SqlServerConnectionClosedError,
  SqlServerDatabaseNotReachableError,
  SqlServerError,
} from '@zukhruf/sql/sqlserver';
import { waitFor } from '@zukhruf/testing/async';
import { Postgres } from '@zukhruf/testing/postgres';
import {
  type Database,
  SqlServer,
  type SqlServerDatabase as TestDatabase,
} from '@zukhruf/testing/sqlserver';
import postgres from 'postgres';

import {
  Connection,
  Copy,
  PassFailed,
  Pipeline,
  type PipelineClock,
  PipelineError,
  WatchError,
  type WatchEvent,
  passChannels,
} from '@eltjs/elt';
import {
  PostgresDestination,
  PostgresSyncHistory,
  type PostgresTable,
  warehouse as declaration,
  postgresSession,
} from '@eltjs/elt-postgresql';
import { SqlServerDatabase } from '@eltjs/sdk-microsoft-sql-server';

import { SqlServerSource } from './sql-server-source.ts';

const sqlServer = new SqlServer({ environment: process.env });
// Each database is a clone of a template where the warehouse declaration of
// elt-postgresql is applied, as a host applies it before a pass.
const postgresServer = new Postgres({ environment: process.env }).template({
  key: declaration.statements.join(';\n'),
  build: async ({ connectionString }) => {
    await using sql = postgres(connectionString, {
      max: 1,
      onnotice: () => {},
    });
    await declaration.apply(postgresSession(sql), { rows: 'replace' });
  },
});

// A real db_datareader identity, with the additional grants this test needs.
// The database belongs to Zukhruf; this scope owns only the server login.
async function readOnlyLogin(
  database: TestDatabase,
  admin: MssqlDataSource,
  setup: string,
) {
  await using resources = new AsyncDisposableStack();
  const user = `reader_${randomUUID().replaceAll('-', '').slice(0, 12)}`;
  const password = `Reader-${randomUUID()}`;
  await admin.query(
    `CREATE LOGIN [${user}] WITH PASSWORD = '${password}', CHECK_POLICY = OFF`,
    {},
  );
  // SQL Server refuses to drop a login that is logged in, and a connection
  // closed while it streamed stays logged in for a moment after the client
  // lets go, so the drop waits up to five seconds for its sessions to end.
  resources.defer(async () => {
    await admin.query(
      `
      DECLARE @waited int = 0;
      WHILE EXISTS (SELECT 1 FROM sys.dm_exec_sessions WHERE login_name = N'${user}') AND @waited < 100
      BEGIN
        WAITFOR DELAY '00:00:00.050';
        SET @waited += 1;
      END;
      DROP LOGIN [${user}];`,
      {},
    );
  });
  await admin.query(
    `CREATE USER [${user}] FOR LOGIN [${user}]; ALTER ROLE db_datareader ADD MEMBER [${user}]; ${setup.replaceAll('{user}', `[${user}]`)}`,
    {},
  );
  const owned = resources.move();
  return {
    login: user,
    user: `[${user}]`,
    address: {
      ...database.config,
      user,
      password,
      trustServerCertificate: true,
    },
    [Symbol.asyncDispose]: () => owned.disposeAsync(),
  };
}

/**
 * Loads the SQL Server database into the warehouse as a host does: the
 * source is discovered again on every run, each stream lands in a reader
 * view named after it, and checkpoints stay beside the data.
 */
function syncer(
  database: SqlServerDatabase,
  url: string,
  history: PostgresSyncHistory,
  signal: AbortSignal,
) {
  const destination = new PostgresDestination({ url });
  return async () => {
    const source = new SqlServerSource(database);
    const catalog = await source.discover({ signal });
    const pipeline = new Pipeline({
      clock: globalThis,
      history,
      connections: [
        new Connection({
          name: 'sql-server',
          source,
          destination,
          steps: catalog.streams.map(
            (stream) =>
              new Copy(
                stream,
                destination.table(stream.name.replace('.', '_')),
                {
                  id: `${source.identity}/${stream.name}`,
                  ...(stream.sourceDefinedCursor
                    ? {
                        syncMode: 'incremental',
                        destinationSyncMode: 'append_dedup',
                      }
                    : {
                        syncMode: 'full_refresh',
                        destinationSyncMode: 'overwrite',
                      }),
                },
              ),
          ),
        }),
      ],
      admission: new SemaphoreSlim(1),
    });
    return { source, results: await pipeline.run() };
  };
}

// Watches the database into the warehouse, as a host does.
async function watchSqlServer(
  source: SqlServerSource,
  url: string,
  clock: PipelineClock,
  signal: AbortSignal,
) {
  const catalog = await source.discover({ signal });
  const destination = new PostgresDestination({ url });
  return new Pipeline({
    clock,
    history: new PostgresSyncHistory({ url }),
    connections: [
      new Connection({
        name: 'sql-server',
        source,
        destination,
        steps: catalog.streams.map(
          (stream) =>
            new Copy(stream, destination.table(stream.name.replace('.', '_')), {
              id: `${source.identity}/${stream.name}`,
              ...(stream.sourceDefinedCursor
                ? {
                    syncMode: 'incremental',
                    destinationSyncMode: 'append_dedup',
                  }
                : {
                    syncMode: 'full_refresh',
                    destinationSyncMode: 'overwrite',
                  }),
            }),
        ),
      }),
    ],
    admission: new SemaphoreSlim(1),
  }).watch({ signal });
}

// The streams of the next pass of a watch, by name, each of which loaded. A
// copy that fails for a system reason loads again 10 s later on the watch's
// clock, and that retry, which no check made, would read as a wake.
function loadedBy(result: IteratorResult<WatchEvent<PostgresTable>>): string[] {
  assert.ok(!result.done, 'the watch ended before its pass');
  assert.equal(result.value.kind, 'pass');
  const { outcomes } = result.value;
  assert.deepEqual(
    outcomes.flatMap(({ copy, failures }) =>
      failures.map(({ failureType, error }) => [
        copy.from.name,
        failureType,
        String(error),
      ]),
    ),
    [],
  );
  return outcomes.map(({ copy }) => copy.from.name).sort();
}

// A watch on a fake clock, because a check waits 30 s and the hourly
// refresh an hour: each check runs when the test moves the clock past the
// wait. A change that wakes nothing makes no pass, so each check a test
// reads must wake a stream.
async function watcher(t: TestContext, source: SqlServerSource, url: string) {
  // A start in the middle of an hour, so a wake on the hour of the clock
  // differs from a wake an hour after the watch started.
  const clock = createClock(Date.UTC(2026, 10, 6, 7, 12));
  const controller = new AbortController();
  const watch = await watchSqlServer(source, url, clock, controller.signal);
  const check = async () => {
    await waitFor(() => assert.ok(clock.countTimers() > 0), {
      signal: t.signal,
    });
    await clock.tickAsync(30_000);
  };
  return {
    clock,
    // The next pass, or the end of the watch: an async generator starts on
    // its first next().
    next: () => watch.next(),
    // The first check, which wakes every stream.
    first: async () => loadedBy(await watch.next()),
    // Runs the next check.
    check,
    // The streams the next check wakes.
    woken: async () => {
      const next = watch.next();
      await check();
      return loadedBy(await next);
    },
    [Symbol.asyncDispose]: async () => {
      controller.abort();
      await watch.return(undefined);
    },
  };
}

// The change signals of a source that failed, as the pipeline publishes
// each: one for each stream whose signal starts to fail, and one more each
// time its failure type changes while it fails.
function signalFailures(source: SqlServerSource) {
  const failures: PassFailed[] = [];
  const failed = (message: unknown) => {
    if (message instanceof PassFailed && message.connection.source === source)
      failures.push(message);
  };
  passChannels.failure.subscribe(failed);
  return {
    failures,
    [Symbol.dispose]: () => passChannels.failure.unsubscribe(failed),
  };
}

// A transaction that ran text and holds its locks until its disposal, which
// commits it. A copy is in the tests of @eltjs/sdk-microsoft-sql-server
// (docs/copied-from-source-microsoft-sql-server.md).
async function holding(dataSource: MssqlDataSource, text: string) {
  const ran = new Latch();
  const release = new Latch();
  const transaction = dataSource.transaction(async (open) => {
    await open.query(text, {});
    ran.open();
    await release.wait();
  });
  await Promise.race([ran.wait(), transaction]);
  return {
    [Symbol.asyncDispose]: async () => {
      release.open();
      await transaction;
    },
  };
}

// Ends a session that a SELECT found. The session can end on its own after
// that SELECT, and KILL then answers 6106, "Process ID n is not an active
// process ID": the session is gone, as the KILL wanted.
async function kill(admin: MssqlDataSource, session: number) {
  try {
    await admin.query(`KILL ${session}`, {});
  } catch (error) {
    if (!(error instanceof SqlServerError && error.number === 6106))
      throw error;
  }
}

// The sessions SQL Server has open for a login.
async function sessionsOf(admin: MssqlDataSource, login: string) {
  const [row] = await admin.query(
    'SELECT COUNT(*) AS sessions FROM sys.dm_exec_sessions WHERE login_name = @login',
    { login },
  );
  return row?.sessions;
}

// A test that needs a server that is down, that never answers a login, or
// that stops sending in the middle of a read puts a TCP hop between the driver
// and the server: a Server of @zukhruf/net whose connections a Proxy of
// @zukhruf/chaos forwards through its toxics. It is a stand-in because the
// test cannot take the shared server down or make it stall in the middle of a
// read.

// The sockets that a hop accepted, in order, each emitted at its accept and
// handed on to the hop's proxy: what the client received through the hop is
// the socket's bytesWritten. grpc-go's ListenerWrapper.
function recordAccepts(forward: Handler) {
  const accepts = new EventEmitter<{ connection: [Socket] }>();
  const accepted: Socket[] = [];
  const handler: Handler = (socket) => {
    accepted.push(socket);
    accepts.emit('connection', socket);
    forward(socket);
  };
  return { accepts, accepted, handler };
}

// A run expected to fail, with its outcome per copy.
async function failing(run: () => Promise<unknown>) {
  const error = await run().then(
    () => assert.fail('the run should fail'),
    (error: unknown) => error,
  );
  assert.ok(error instanceof PipelineError, String(error));
  return error;
}

// Each kind of failure a run's copies reported, once.
function failureTypes(error: {
  readonly results: readonly {
    readonly failures: readonly { readonly failureType: string }[];
  }[];
}): string[] {
  return [
    ...new Set(
      error.results.flatMap(({ failures }) =>
        failures.map(({ failureType }) => failureType),
      ),
    ),
  ];
}

void test.each([false, true], (snapshot) =>
  test(`a Change Tracking table loads every row, then applies what changed, deletions included, and writes nothing when nothing changed${snapshot ? ', in a database that allows snapshot isolation' : ''}`, async (t) => {
    await using server = await sqlServer.database();
    // The shared server's databases allow snapshot isolation (ADR 0052 of
    // @zukhruf/testing), so each case sets it.
    {
      await using configuration = new AsyncDisposableStack();
      const master = configuration.use(
        new MssqlDataSource({
          connectionString: server.connectionString.replace(
            `Database=${server.database}`,
            'Database=master',
          ),
        }),
      );
      await master.query(
        `ALTER DATABASE [${server.database}] SET ALLOW_SNAPSHOT_ISOLATION ${snapshot ? 'ON' : 'OFF'};`,
        {},
      );
    }
    await using warehouse = await postgresServer.database();
    await using clients = new AsyncDisposableStack();
    const admin = clients.use(
      new MssqlDataSource({ connectionString: server.connectionString }),
    );
    const warehouseSql = clients.adopt(
      postgres(warehouse.connectionString, { max: 2, onnotice: () => {} }),
      (client) => client.end(),
    );
    const history = new PostgresSyncHistory({
      url: warehouse.connectionString,
    });
    await admin.query(
      `
      ALTER DATABASE CURRENT SET CHANGE_TRACKING = ON;
      CREATE TABLE dbo.orders (id int PRIMARY KEY, total decimal(9, 2) NOT NULL);
      ALTER TABLE dbo.orders ENABLE CHANGE_TRACKING;
      INSERT dbo.orders VALUES (1, 1.00), (2, 2.00), (3, 3.00);`,
      {},
    );
    await using reader = await readOnlyLogin(
      server,
      admin,
      'GRANT VIEW CHANGE TRACKING ON dbo.orders TO {user};',
    );
    const sync = syncer(
      new SqlServerDatabase(reader.address),
      warehouse.connectionString,
      history,
      t.signal,
    );
    const loaded = async () =>
      (
        await warehouseSql<
          { id: number; total: string }[]
        >`SELECT id::int AS id, total::text FROM marts.dbo_orders ORDER BY id`
      ).map(({ id, total }) => [id, total]);

    const first = await sync();
    assert.deepEqual(await loaded(), [
      [1, '1.00'],
      [2, '2.00'],
      [3, '3.00'],
    ]);
    assert.equal(first.results[0]?.count, 3);
    await admin.query(
      'UPDATE dbo.orders SET total = 20.00 WHERE id = 2; DELETE dbo.orders WHERE id = 3; INSERT dbo.orders VALUES (4, 4.00);',
      {},
    );

    const second = await sync();

    assert.deepEqual(await loaded(), [
      [1, '1.00'],
      [2, '20.00'],
      [4, '4.00'],
    ]);
    assert.deepEqual(
      second.results.map(({ count, deleted }) => [count, deleted]),
      [[2, 1]],
    );
    const third = await sync();
    assert.deepEqual(
      third.results.map(({ count, deleted }) => [count, deleted]),
      [[0, 0]],
    );
  }),
);

test("a source's identity is sql-server: and the name of the database that DB_NAME() gives, so the id <identity>/<schema>.<table> of each copy stays the same", async (t) => {
  await using server = await sqlServer.database();
  await using admin = new MssqlDataSource({
    connectionString: server.connectionString,
  });
  const [row] = await admin.query('SELECT DB_NAME() AS name', {});

  const source = new SqlServerSource(
    new SqlServerDatabase({ ...server.config, trustServerCertificate: true }),
  );

  assert.equal(source.identity, `sql-server:${String(row?.name)}`);
  await source.discover({ signal: t.signal });
  assert.equal(source.identity, `sql-server:${String(row?.name)}`);
});

test('tables and columns named as Postgres cannot hold them load whole, under names Airbyte would give, and changes apply by their renamed key', async (t) => {
  await using server = await sqlServer.database();
  await using warehouse = await postgresServer.database();
  await using clients = new AsyncDisposableStack();
  const admin = clients.use(
    new MssqlDataSource({ connectionString: server.connectionString }),
  );
  const warehouseSql = clients.adopt(
    postgres(warehouse.connectionString, { max: 2, onnotice: () => {} }),
    (client) => client.end(),
  );
  const history = new PostgresSyncHistory({ url: warehouse.connectionString });
  const sha8 = (name: string) => hash('sha256', name).slice(0, 8);
  // A name past 63 bytes keeps its first 54, `_` and a hash of the name.
  const fitted = (name: string) => `${name.slice(0, 54)}_${sha8(name)}`;
  const part = 'k'.repeat(100);
  const placed = 'd'.repeat(60);
  const longTable = 't'.repeat(100);
  await admin.query(
    `
    ALTER DATABASE CURRENT SET CHANGE_TRACKING = ON;
    CREATE TABLE dbo.[Line Items] (
      [last] int NOT NULL,
      [${part}] int NOT NULL,
      loaded_at nvarchar(20) NOT NULL,
      [Unit Price] money NOT NULL,
      [${placed}] datetimeoffset(0) NOT NULL,
      xmin float NOT NULL,
      PRIMARY KEY ([last], [${part}]));
    ALTER TABLE dbo.[Line Items] ENABLE CHANGE_TRACKING;
    INSERT dbo.[Line Items] VALUES
      (1, 1, N'one', 1.50, '2025-01-02T03:04:05+02:00', 0.5),
      (2, 1, N'two', 2.50, '2025-01-02T03:04:05-01:00', 1.5);
    CREATE TABLE dbo.[${longTable}] (id int PRIMARY KEY);
    INSERT dbo.[${longTable}] VALUES (7);`,
    {},
  );
  await using reader = await readOnlyLogin(
    server,
    admin,
    'GRANT VIEW CHANGE TRACKING ON dbo.[Line Items] TO {user};',
  );
  const sync = syncer(
    new SqlServerDatabase(reader.address),
    warehouse.connectionString,
    history,
    t.signal,
  );
  // The syncer names each reader view <schema>_<table>; the destination then
  // keeps a hash of a name sanitizing changed, and fits a long one.
  const items = `dbo_Line_Items_${sha8('dbo_Line Items')}`;
  const loaded = async () =>
    (
      await warehouseSql.unsafe(
        `SELECT "last"::int AS last, loaded_at_1, "Unit_Price"::text AS price,
          "${fitted(`${placed}_offset`)}"::int AS offset, xmin_1
          FROM marts."${items}" ORDER BY 1`,
      )
    ).map((row) => Object.assign({}, row));

  const first = await sync();

  assert.deepEqual(await loaded(), [
    { last: 1, loaded_at_1: 'one', price: '1.5000', offset: 120, xmin_1: 0.5 },
    { last: 2, loaded_at_1: 'two', price: '2.5000', offset: -60, xmin_1: 1.5 },
  ]);
  assert.deepEqual(
    [
      ...(await warehouseSql.unsafe<{ id: number }[]>(
        `SELECT id::int AS id FROM marts."${fitted(`dbo_${longTable}`)}"`,
      )),
    ].map(({ id }) => id),
    [7],
  );
  const [comment] =
    await warehouseSql`SELECT col_description(${`marts."${items}"`}::regclass, attnum) AS text
    FROM pg_attribute WHERE attrelid = ${`marts."${items}"`}::regclass AND attname = 'loaded_at_1'`;
  assert.match(String(comment?.text), /Source field: "loaded_at"\.$/);
  assert.equal(
    first.results.find(({ copy }) => copy.from.name === 'dbo.Line Items')
      ?.count,
    2,
  );

  await admin.query(
    "UPDATE dbo.[Line Items] SET loaded_at = N'uno' WHERE [last] = 1; DELETE dbo.[Line Items] WHERE [last] = 2;",
    {},
  );
  const second = await sync();

  assert.deepEqual(await loaded(), [
    { last: 1, loaded_at_1: 'uno', price: '1.5000', offset: 120, xmin_1: 0.5 },
  ]);
  const changes = (run: typeof first) =>
    run.results
      .filter(({ copy }) => copy.from.name === 'dbo.Line Items')
      .map(({ count, deleted }) => [count, deleted]);
  assert.deepEqual(changes(second), [[1, 1]]);
  assert.deepEqual(changes(await sync()), [[0, 0]]);
});

test('a truncated Change Tracking table, whose history no longer reaches the last sync, is loaded again in full', async (t) => {
  await using server = await sqlServer.database();
  await using warehouse = await postgresServer.database();
  await using clients = new AsyncDisposableStack();
  const admin = clients.use(
    new MssqlDataSource({ connectionString: server.connectionString }),
  );
  const warehouseSql = clients.adopt(
    postgres(warehouse.connectionString, { max: 2, onnotice: () => {} }),
    (client) => client.end(),
  );
  const history = new PostgresSyncHistory({ url: warehouse.connectionString });
  await admin.query(
    `
    ALTER DATABASE CURRENT SET CHANGE_TRACKING = ON;
    CREATE TABLE dbo.items (id int PRIMARY KEY, name nvarchar(10) NOT NULL);
    ALTER TABLE dbo.items ENABLE CHANGE_TRACKING;
    INSERT dbo.items VALUES (1, N'one'), (2, N'two');`,
    {},
  );
  await using reader = await readOnlyLogin(
    server,
    admin,
    'GRANT VIEW CHANGE TRACKING ON dbo.items TO {user};',
  );
  const sync = syncer(
    new SqlServerDatabase(reader.address),
    warehouse.connectionString,
    history,
    t.signal,
  );
  await sync();

  await admin.query(
    "TRUNCATE TABLE dbo.items; INSERT dbo.items VALUES (3, N'three');",
    {},
  );
  await sync();

  assert.deepEqual(
    [
      ...(await warehouseSql`SELECT id::int AS id, name FROM marts.dbo_items ORDER BY id`),
    ],
    [{ id: 3, name: 'three' }],
  );
});

test('a Change Tracking table truncated after a sync that read the version its tracking began at is loaded again in full', async (t) => {
  await using server = await sqlServer.database();
  await using warehouse = await postgresServer.database();
  await using clients = new AsyncDisposableStack();
  const admin = clients.use(
    new MssqlDataSource({ connectionString: server.connectionString }),
  );
  const warehouseSql = clients.adopt(
    postgres(warehouse.connectionString, { max: 2, onnotice: () => {} }),
    (client) => client.end(),
  );
  const history = new PostgresSyncHistory({ url: warehouse.connectionString });
  // Tracking begins at the current version, after the rows were written, so
  // the first sync reads the version that the tracking began at, and the
  // truncate leaves the tracking generation as it was.
  await admin.query(
    `
    ALTER DATABASE CURRENT SET CHANGE_TRACKING = ON;
    CREATE TABLE dbo.items (id int PRIMARY KEY, name nvarchar(10) NOT NULL);
    INSERT dbo.items VALUES (1, N'one'), (2, N'two');
    ALTER TABLE dbo.items ENABLE CHANGE_TRACKING;`,
    {},
  );
  await using reader = await readOnlyLogin(
    server,
    admin,
    'GRANT VIEW CHANGE TRACKING ON dbo.items TO {user};',
  );
  const sync = syncer(
    new SqlServerDatabase(reader.address),
    warehouse.connectionString,
    history,
    t.signal,
  );
  await sync();

  await admin.query(
    "TRUNCATE TABLE dbo.items; INSERT dbo.items VALUES (3, N'three');",
    {},
  );
  await sync();

  assert.deepEqual(
    [
      ...(await warehouseSql`SELECT id::int AS id, name FROM marts.dbo_items ORDER BY id`),
    ],
    [{ id: 3, name: 'three' }],
  );
});

test('a column added to a Change Tracking table reaches every row: the table loads again', async (t) => {
  await using server = await sqlServer.database();
  await using warehouse = await postgresServer.database();
  await using clients = new AsyncDisposableStack();
  const admin = clients.use(
    new MssqlDataSource({ connectionString: server.connectionString }),
  );
  const warehouseSql = clients.adopt(
    postgres(warehouse.connectionString, { max: 2, onnotice: () => {} }),
    (client) => client.end(),
  );
  const history = new PostgresSyncHistory({ url: warehouse.connectionString });
  await admin.query(
    `
    ALTER DATABASE CURRENT SET CHANGE_TRACKING = ON;
    CREATE TABLE dbo.items (id int PRIMARY KEY, name nvarchar(10) NOT NULL);
    ALTER TABLE dbo.items ENABLE CHANGE_TRACKING;
    INSERT dbo.items VALUES (1, N'one'), (2, N'two');`,
    {},
  );
  await using reader = await readOnlyLogin(
    server,
    admin,
    'GRANT VIEW CHANGE TRACKING ON dbo.items TO {user};',
  );
  const sync = syncer(
    new SqlServerDatabase(reader.address),
    warehouse.connectionString,
    history,
    t.signal,
  );
  await sync();

  await admin.query(
    "ALTER TABLE dbo.items ADD size char(1) NULL; EXEC('UPDATE dbo.items SET size = ''L'' WHERE id = 1');",
    {},
  );
  const { results } = await sync();

  assert.equal(results[0]?.count, 2);
  assert.deepEqual(
    [
      ...(await warehouseSql`SELECT id::int AS id, name, size FROM marts.dbo_items ORDER BY id`),
    ],
    [
      { id: 1, name: 'one', size: 'L' },
      { id: 2, name: 'two', size: null },
    ],
  );
});

test('a column added to a rowversion table reaches every stored row, and a row deleted upstream stays loaded', async (t) => {
  await using server = await sqlServer.database();
  await using warehouse = await postgresServer.database();
  await using clients = new AsyncDisposableStack();
  const admin = clients.use(
    new MssqlDataSource({ connectionString: server.connectionString }),
  );
  const warehouseSql = clients.adopt(
    postgres(warehouse.connectionString, { max: 2, onnotice: () => {} }),
    (client) => client.end(),
  );
  const history = new PostgresSyncHistory({ url: warehouse.connectionString });
  await admin.query(
    `
    CREATE TABLE dbo.events (id int PRIMARY KEY, kind varchar(10) NOT NULL, stamp rowversion);
    INSERT dbo.events (id, kind) VALUES (1, 'open'), (2, 'open');`,
    {},
  );
  await using reader = await readOnlyLogin(server, admin, '');
  const sync = syncer(
    new SqlServerDatabase(reader.address),
    warehouse.connectionString,
    history,
    t.signal,
  );
  await sync();
  // A default fills the existing row without bumping its rowversion, so only
  // a read from the first row brings it.
  await admin.query(
    "DELETE dbo.events WHERE id = 2; ALTER TABLE dbo.events ADD size char(1) NOT NULL DEFAULT 'M';",
    {},
  );

  const { results } = await sync();

  assert.equal(results[0]?.count, 1);
  assert.deepEqual(
    [
      ...(await warehouseSql`SELECT id::int AS id, kind, size FROM marts.dbo_events ORDER BY id`),
    ],
    [
      { id: 1, kind: 'open', size: 'M' },
      { id: 2, kind: 'open', size: null },
    ],
  );
});

test('a rowversion table loads inserts and updates, a row still being written arrives on a later sync, and a deleted row stays loaded', async (t) => {
  await using server = await sqlServer.database();
  {
    await using configuration = new AsyncDisposableStack();
    const master = configuration.use(
      new MssqlDataSource({
        connectionString: server.connectionString.replace(
          `Database=${server.database}`,
          'Database=master',
        ),
      }),
    );
    await master.query(
      `ALTER DATABASE [${server.database}] SET READ_COMMITTED_SNAPSHOT ON;`,
      {},
    );
  }
  await using warehouse = await postgresServer.database();
  await using clients = new AsyncDisposableStack();
  const admin = clients.use(
    new MssqlDataSource({ connectionString: server.connectionString }),
  );
  const warehouseSql = clients.adopt(
    postgres(warehouse.connectionString, { max: 2, onnotice: () => {} }),
    (client) => client.end(),
  );
  const history = new PostgresSyncHistory({ url: warehouse.connectionString });
  await admin.query(
    `
    CREATE TABLE dbo.events (id int PRIMARY KEY, kind varchar(10) NOT NULL, stamp rowversion);
    INSERT dbo.events (id, kind) VALUES (1, 'open'), (2, 'open');`,
    {},
  );
  await using reader = await readOnlyLogin(server, admin, '');
  const sync = syncer(
    new SqlServerDatabase(reader.address),
    warehouse.connectionString,
    history,
    t.signal,
  );
  const loaded = async () =>
    (
      await warehouseSql<
        { id: number; kind: string }[]
      >`SELECT id, kind FROM marts.dbo_events ORDER BY id`
    ).map(({ id, kind }) => `${id}:${kind}`);
  await sync();
  const writer = clients.use(
    new MssqlDataSource({ connectionString: server.connectionString }),
  );
  // A failed assertion rolls the write back.
  await writer.transaction(async (open) => {
    await open.query("INSERT dbo.events (id, kind) VALUES (3, 'open')", {});
    await admin.query(
      "UPDATE dbo.events SET kind = 'closed' WHERE id = 1; DELETE dbo.events WHERE id = 2;",
      {},
    );

    await sync();

    assert.deepEqual(await loaded(), ['1:open', '2:open']);
  });
  await sync();
  assert.deepEqual(await loaded(), ['1:closed', '2:open', '3:open']);
  const { results } = await sync();
  assert.equal(results[0]?.count, 0);
});

test('a keyed table with no change feed writes only the rows that are new or changed and deletes the rows that are gone, and a table with no key is read in full', async (t) => {
  await using server = await sqlServer.database();
  await using warehouse = await postgresServer.database();
  await using clients = new AsyncDisposableStack();
  const admin = clients.use(
    new MssqlDataSource({ connectionString: server.connectionString }),
  );
  const warehouseSql = clients.adopt(
    postgres(warehouse.connectionString, { max: 2, onnotice: () => {} }),
    (client) => client.end(),
  );
  const history = new PostgresSyncHistory({ url: warehouse.connectionString });
  await admin.query(
    `
    CREATE TABLE dbo.log (message nvarchar(20) NOT NULL);
    CREATE TABLE dbo.codes (code char(2) PRIMARY KEY, label nvarchar(20) NOT NULL);
    INSERT dbo.log VALUES (N'started'), (N'stopped');
    INSERT dbo.codes VALUES ('EU', N'Europe'), ('AS', N'Asia'), ('NA', N'North America');`,
    {},
  );
  await using reader = await readOnlyLogin(server, admin, '');
  const sync = syncer(
    new SqlServerDatabase(reader.address),
    warehouse.connectionString,
    history,
    t.signal,
  );
  const loaded = async () => ({
    log: (
      await warehouseSql<
        { message: string }[]
      >`SELECT message FROM marts.dbo_log ORDER BY message`
    ).map(({ message }) => message),
    codes: (
      await warehouseSql<
        { code: string; label: string }[]
      >`SELECT code, label FROM marts.dbo_codes ORDER BY code`
    ).map(({ code, label }) => `${code} ${label}`),
  });
  const written = ({ results }: Awaited<ReturnType<typeof sync>>) =>
    results.map(({ copy, count }) => [copy.from.name, count]);
  await sync();

  await admin.query(
    `
    DELETE dbo.log WHERE message = N'started';
    DELETE dbo.codes WHERE code = 'AS';
    UPDATE dbo.codes SET label = N'Europa' WHERE code = 'EU';
    INSERT dbo.codes VALUES ('AF', N'Africa');`,
    {},
  );
  const changed = await sync();

  // The table with no key loads every row again; the keyed one only the
  // new and the changed row.
  assert.deepEqual(written(changed), [
    ['dbo.codes', 2],
    ['dbo.log', 1],
  ]);
  assert.deepEqual(await loaded(), {
    log: ['stopped'],
    codes: ['AF Africa', 'EU Europa', 'NA North America'],
  });
  const unchanged = await sync();
  assert.deepEqual(written(unchanged), [
    ['dbo.codes', 0],
    ['dbo.log', 1],
  ]);
  assert.deepEqual(await loaded(), {
    log: ['stopped'],
    codes: ['AF Africa', 'EU Europa', 'NA North America'],
  });
});

test('a first load that fails after a committed page resumes after it, loading the rest exactly once', async (t) => {
  await using server = await sqlServer.database();
  await using warehouse = await postgresServer.database();
  await using clients = new AsyncDisposableStack();
  const admin = clients.use(
    new MssqlDataSource({ connectionString: server.connectionString }),
  );
  const warehouseSql = clients.adopt(
    postgres(warehouse.connectionString, { max: 2, onnotice: () => {} }),
    (client) => client.end(),
  );
  const history = new PostgresSyncHistory({
    url: warehouse.connectionString,
  });
  // One page and five rows more; a lone surrogate on the second page fails
  // it. Pages follow id, so id 10003 is always on the second page.
  await admin.query(
    `
    ALTER DATABASE CURRENT SET CHANGE_TRACKING = ON;
    CREATE TABLE dbo.items (id int PRIMARY KEY, name nvarchar(10) NOT NULL);
    ALTER TABLE dbo.items ENABLE CHANGE_TRACKING;
    INSERT dbo.items SELECT TOP (10005) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)), N'item' FROM sys.all_objects AS a CROSS JOIN sys.all_objects AS b;
    UPDATE dbo.items SET name = NCHAR(55296) WHERE id = 10003;`,
    {},
  );
  await using reader = await readOnlyLogin(
    server,
    admin,
    'GRANT VIEW CHANGE TRACKING ON dbo.items TO {user};',
  );
  const sync = syncer(
    new SqlServerDatabase(reader.address),
    warehouse.connectionString,
    history,
    t.signal,
  );

  const error = await failing(sync);

  assert.match(
    String(error.results[0]?.failures[0]?.error),
    /field name has a lone surrogate/,
  );
  assert.equal(error.results[0]?.copy.from.name, 'dbo.items');
  const count = async () =>
    (
      await warehouseSql`SELECT count(*)::int AS rows, count(DISTINCT id)::int AS ids FROM marts.dbo_items`
    )[0];
  assert.deepEqual({ ...(await count()) }, { rows: 10000, ids: 10000 });
  await admin.query(
    "UPDATE dbo.items SET name = N'fixed' WHERE id = 10003;",
    {},
  );
  const { results } = await sync();
  assert.equal(results[0]?.count, 5);
  assert.deepEqual({ ...(await count()) }, { rows: 10005, ids: 10005 });
});

test('a login the server refuses after discovery fails the copy as config, for the user to fix', async (t) => {
  await using server = await sqlServer.database();
  await using warehouse = await postgresServer.database();
  await using clients = new AsyncDisposableStack();
  const admin = clients.use(
    new MssqlDataSource({ connectionString: server.connectionString }),
  );
  await admin.query(
    'CREATE TABLE dbo.items (id int PRIMARY KEY); INSERT dbo.items VALUES (1);',
    {},
  );
  await using reader = await readOnlyLogin(server, admin, '');
  const source = new SqlServerSource(new SqlServerDatabase(reader.address));
  const catalog = await source.discover({ signal: t.signal });
  await admin.query(`ALTER LOGIN ${reader.user} DISABLE;`, {});
  const destination = new PostgresDestination({
    url: warehouse.connectionString,
  });

  const error = await failing(() =>
    new Pipeline({
      clock: globalThis,
      history: new PostgresSyncHistory({ url: warehouse.connectionString }),
      connections: [
        new Connection({
          name: 'sql-server',
          source,
          destination,
          steps: catalog.streams.map(
            (stream) =>
              new Copy(
                stream,
                destination.table(stream.name.replace('.', '_')),
                {
                  id: `${source.identity}/${stream.name}`,
                  ...(stream.sourceDefinedCursor
                    ? {
                        syncMode: 'incremental',
                        destinationSyncMode: 'append_dedup',
                      }
                    : {
                        syncMode: 'full_refresh',
                        destinationSyncMode: 'overwrite',
                      }),
                },
              ),
          ),
        }),
      ],
      admission: new SemaphoreSlim(1),
    }).run(),
  );

  assert.deepEqual(
    error.results.map(({ copy, failures }) => [
      copy.from.name,
      failures.map(
        ({ error }) => error instanceof SqlServerAuthenticationFailedError,
      ),
    ]),
    [['dbo.items', [true]]],
  );
  assert.deepEqual(failureTypes(error), ['config']);
});

test('a read whose session the server kills fails its attempt as transient, and the run tries the copy again and loads its rows', async (t) => {
  await using server = await sqlServer.database();
  await using warehouse = await postgresServer.database();
  await using clients = new AsyncDisposableStack();
  const admin = clients.use(
    new MssqlDataSource({ connectionString: server.connectionString }),
  );
  const warehouseSql = clients.adopt(
    postgres(warehouse.connectionString, { max: 1, onnotice: () => {} }),
    (client) => client.end(),
  );
  await admin.query(
    'CREATE TABLE dbo.items (id int PRIMARY KEY); INSERT dbo.items VALUES (1);',
    {},
  );
  await using reader = await readOnlyLogin(server, admin, '');
  const source = new SqlServerSource(new SqlServerDatabase(reader.address));
  const catalog = await source.discover({ signal: t.signal });
  const destination = new PostgresDestination({
    url: warehouse.connectionString,
  });
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url: warehouse.connectionString }),
    connections: [
      new Connection({
        name: 'sql-server',
        source,
        destination,
        steps: catalog.streams.map(
          (stream) =>
            new Copy(stream, destination.table(stream.name.replace('.', '_')), {
              id: `${source.identity}/${stream.name}`,
              ...(stream.sourceDefinedCursor
                ? {
                    syncMode: 'incremental',
                    destinationSyncMode: 'append_dedup',
                  }
                : {
                    syncMode: 'full_refresh',
                    destinationSyncMode: 'overwrite',
                  }),
            }),
        ),
      }),
    ],
    admission: new SemaphoreSlim(1),
  });

  // The TRUNCATE holds a schema lock on the table until its commit, which
  // the read waits for under any isolation level; the INSERT puts the row
  // back, so the commit leaves the table as it was.
  const blocker = await holding(
    admin,
    'TRUNCATE TABLE dbo.items; INSERT dbo.items VALUES (1);',
  );
  const running = pipeline.run();
  try {
    const read = await waitFor(
      async () => {
        const [blocked] = await admin.query(
          'SELECT session_id AS [spid] FROM sys.dm_exec_requests WHERE blocking_session_id <> 0 AND database_id = DB_ID()',
          {},
        );
        assert.ok(blocked);
        return Number(blocked.spid);
      },
      { signal: t.signal },
    );
    await kill(admin, read);
  } finally {
    await blocker[Symbol.asyncDispose]();
  }
  const results = await running;

  assert.deepEqual(
    results.map(({ count }) => count),
    [1],
  );
  const [failed, succeeded, ...others] =
    await warehouseSql`SELECT status, failure_type, error FROM marts.sync_attempts ORDER BY attempt_id`;
  assert.deepEqual(others, []);
  assert.deepEqual(
    [failed?.status, failed?.failure_type, succeeded?.status],
    ['failed', 'transient', 'succeeded'],
  );
  assert.match(
    String(failed?.error),
    /Cannot continue the execution because the session is in the kill state\./,
  );
});

test('a tracked table the login cannot track falls back to its rowversion or to a snapshot, says which grant would help, and a table hidden later fails only its own copy and deletes none of its rows', async (t) => {
  await using server = await sqlServer.database();
  await using warehouse = await postgresServer.database();
  await using clients = new AsyncDisposableStack();
  const admin = clients.use(
    new MssqlDataSource({ connectionString: server.connectionString }),
  );
  const warehouseSql = clients.adopt(
    postgres(warehouse.connectionString, { max: 2, onnotice: () => {} }),
    (client) => client.end(),
  );
  const history = new PostgresSyncHistory({ url: warehouse.connectionString });
  await admin.query(
    `
    ALTER DATABASE CURRENT SET CHANGE_TRACKING = ON;
    CREATE TABLE dbo.plain (id int PRIMARY KEY, name nvarchar(10) NOT NULL);
    CREATE TABLE dbo.stamped (id int PRIMARY KEY, name nvarchar(10) NOT NULL, stamp rowversion);
    ALTER TABLE dbo.plain ENABLE CHANGE_TRACKING;
    ALTER TABLE dbo.stamped ENABLE CHANGE_TRACKING;
    INSERT dbo.plain VALUES (1, N'a');
    INSERT dbo.stamped (id, name) VALUES (1, N'b');`,
    {},
  );
  await using reader = await readOnlyLogin(server, admin, '');
  const sync = syncer(
    new SqlServerDatabase(reader.address),
    warehouse.connectionString,
    history,
    t.signal,
  );

  const { source } = await sync();
  const catalog = await source.discover({ signal: t.signal });

  const plain = catalog.streams.find(({ name }) => name === 'dbo.plain');
  const stamped = catalog.streams.find(({ name }) => name === 'dbo.stamped');
  assert.deepEqual(plain?.supportedSyncModes, ['full_refresh', 'incremental']);
  assert.equal(plain.emitsDeletes, true);
  assert.match(
    String(plain.jsonSchema.description),
    /Granting the login VIEW CHANGE TRACKING ON \[dbo\]\.\[plain\] would read only changes and deletions/,
  );
  assert.equal(stamped?.sourceDefinedCursor, true);
  assert.equal(stamped.emitsDeletes, undefined);
  const names = async () => ({
    plain: (
      await warehouseSql<{ name: string }[]>`SELECT name FROM marts.dbo_plain`
    ).map(({ name }) => name),
    stamped: (
      await warehouseSql<{ name: string }[]>`SELECT name FROM marts.dbo_stamped`
    ).map(({ name }) => name),
  });
  assert.deepEqual(await names(), { plain: ['a'], stamped: ['b'] });
  await admin.query("UPDATE dbo.stamped SET name = N'c' WHERE id = 1;", {});
  const { results } = await sync();
  // The snapshot writes nothing for its unchanged row; the rowversion read
  // only the update.
  assert.deepEqual(
    results.map(({ copy, count }) => [copy.from.name, count]),
    [
      ['dbo.plain', 0],
      ['dbo.stamped', 1],
    ],
  );
  assert.deepEqual(await names(), { plain: ['a'], stamped: ['c'] });
  // Refused after the copies were declared: the run's own discovery no
  // longer lists a table with no readable column, so its copy fails alone.
  const discovered = new SqlServerSource(new SqlServerDatabase(reader.address));
  const discoveredCatalog = await discovered.discover({ signal: t.signal });
  await admin.query(`DENY SELECT ON dbo.plain TO ${reader.user};`, {});
  const destination = new PostgresDestination({
    url: warehouse.connectionString,
  });
  const error = await failing(() =>
    new Pipeline({
      clock: globalThis,
      history,
      connections: [
        new Connection({
          name: 'sql-server',
          source: discovered,
          destination,
          steps: discoveredCatalog.streams.map(
            (stream) =>
              new Copy(
                stream,
                destination.table(stream.name.replace('.', '_')),
                {
                  id: `${discovered.identity}/${stream.name}`,
                  ...(stream.sourceDefinedCursor
                    ? {
                        syncMode: 'incremental',
                        destinationSyncMode: 'append_dedup',
                      }
                    : {
                        syncMode: 'full_refresh',
                        destinationSyncMode: 'overwrite',
                      }),
                },
              ),
          ),
        }),
      ],
      admission: new SemaphoreSlim(1),
    }).run(),
  );
  assert.deepEqual(
    error.results.map(({ copy, failures }) => [
      copy.from.name,
      failures.map(({ error }) => String(error)),
    ]),
    [
      ['dbo.stamped', []],
      ['dbo.plain', ['TypeError: Unknown stream: dbo.plain']],
    ],
  );
  assert.deepEqual(failureTypes(error), ['config']);
  // A read that failed is no complete scan, so no row it did not list is
  // deleted.
  assert.deepEqual(await names(), { plain: ['a'], stamped: ['c'] });
  // The next sync no longer finds a table the login cannot read.
  const { source: rediscovered } = await sync();
  assert.deepEqual(
    (await rediscovered.discover({ signal: t.signal })).streams.map(
      ({ name }) => name,
    ),
    ['dbo.stamped'],
  );
});

test('every type arrives in Postgres exactly, beside the offset and base type it needs, under the descriptions SQL Server keeps', async (t) => {
  await using server = await sqlServer.database();
  await using warehouse = await postgresServer.database();
  await using clients = new AsyncDisposableStack();
  const admin = clients.use(
    new MssqlDataSource({ connectionString: server.connectionString }),
  );
  const warehouseSql = clients.adopt(
    postgres(warehouse.connectionString, { max: 2, onnotice: () => {} }),
    (client) => client.end(),
  );
  const history = new PostgresSyncHistory({ url: warehouse.connectionString });
  await admin.query(
    `
    CREATE TABLE dbo.everything (
      id bigint PRIMARY KEY, amount decimal(38, 10), cash money, wide float,
      stamp7 datetime2(7), stamp3 datetime2(3), legacy datetime, coarse smalldatetime,
      moment datetimeoffset(7), moment3 datetimeoffset(3), clock time(7), clock0 time(0), day date,
      bytes varbinary(max), node hierarchyid, place geography, anything sql_variant, version rowversion,
      note nvarchar(20), email varchar(50) MASKED WITH (FUNCTION = 'email()') NULL);
    EXEC sp_addextendedproperty 'MS_Description', N'Every type, once', 'SCHEMA', 'dbo', 'TABLE', 'everything';
    EXEC sp_addextendedproperty 'MS_Description', N'What someone wrote', 'SCHEMA', 'dbo', 'TABLE', 'everything', 'COLUMN', 'note';
    INSERT dbo.everything (id, amount, cash, wide, stamp7, stamp3, legacy, coarse, moment, moment3, clock, clock0, day, bytes, node, place, anything, note, email) VALUES
      (9223372036854775807, -9999999999999999999999999999.9999999999, 922337203685477.5807, 0.1,
       '2025-01-02T03:04:05', '2025-01-02T03:04:05.123', '1753-01-01T00:00:00.997', '2079-06-06T23:59:00',
       '2025-01-02T03:04:05.1234567-14:00', '2025-01-02T03:04:05.123+05:30', '23:59:59.9999999', '12:00:00', '0001-01-01',
       0x00FF, '/1/2/', geography::STGeomFromText('POINT(-122.349 47.651 10 3)', 4326), CAST(1.50 AS decimal(5, 2)),
       N'hello', 'someone@example.com'),
      (1, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL);`,
    {},
  );
  await using reader = await readOnlyLogin(server, admin, '');
  const sync = syncer(
    new SqlServerDatabase(reader.address),
    warehouse.connectionString,
    history,
    t.signal,
  );

  await sync();

  const [row] = await warehouseSql`
    SELECT id::text, amount::text, cash::text, wide, stamp7, stamp3::text, legacy::text, coarse::text,
      moment, moment_offset, moment3, moment3_offset, clock, clock0::text, day::text,
      encode(bytes, 'hex') AS bytes, node, place, anything, anything_type, version::text ~ '^[0-9]+$' AS version, note, email
    FROM marts.dbo_everything WHERE id <> 1`;
  assert.deepEqual(
    { ...row },
    {
      id: '9223372036854775807',
      amount: '-9999999999999999999999999999.9999999999',
      cash: '922337203685477.5807',
      wide: 0.1,
      stamp7: '2025-01-02T03:04:05.0000000',
      stamp3: '2025-01-02 03:04:05.123',
      legacy: '1753-01-01 00:00:00.997',
      coarse: '2079-06-06 23:59:00',
      moment: '2025-01-02T17:04:05.1234567Z',
      moment_offset: '-840',
      moment3: new Date('2025-01-01T21:34:05.123Z'),
      moment3_offset: '330',
      clock: '23:59:59.9999999',
      clock0: '12:00:00',
      day: '0001-01-01',
      bytes: '00ff',
      node: '/1/2/',
      place: 'SRID=4326;POINT (-122.349 47.651 10 3)',
      anything: '1.50',
      anything_type: 'decimal',
      version: true,
      note: 'hello',
      email: 'sXXX@XXXX.com',
    },
  );
  // A null column leaves its sibling null too.
  const [empty] = await warehouseSql`
    SELECT moment, moment_offset, anything, anything_type, node, place FROM marts.dbo_everything WHERE id = 1`;
  assert.deepEqual(
    { ...empty },
    {
      moment: null,
      moment_offset: null,
      anything: null,
      anything_type: null,
      node: null,
      place: null,
    },
  );
  const comments = Object.fromEntries(
    (
      await warehouseSql<{ name: string; comment: string | null }[]>`
        SELECT attname AS name, col_description(attrelid, attnum) AS comment
        FROM pg_attribute WHERE attrelid = 'marts.dbo_everything'::regclass AND attname IN ('note', 'email', 'moment_offset', 'anything_type', 'version')`
    ).map(({ name, comment }) => [name, comment]),
  );
  assert.equal(comments.note, 'What someone wrote.');
  assert.match(String(comments.email), /Dynamic data masking applies/);
  assert.match(
    String(comments.moment_offset),
    /offset from UTC, in minutes, moment was written with/,
  );
  assert.match(
    String(comments.anything_type),
    /type of the value anything holds/,
  );
  assert.match(String(comments.version), /rowversion/);
  const [table] =
    await warehouseSql`SELECT obj_description('marts.dbo_everything'::regclass) AS comment`;
  assert.match(
    String(table?.comment),
    /Source record meaning: Every type, once\. Read by its rowversion column version: inserts and updates apply; deletions are not seen\./,
  );
});

test('a discovery that an open ALTER blocks fails with the reason of its signal when the signal aborts, stops its queries on the server and closes its sessions, and a discovery after the commit gives every table', async (t) => {
  await using server = await sqlServer.database();
  await using clients = new AsyncDisposableStack();
  const admin = clients.use(
    new MssqlDataSource({ connectionString: server.connectionString }),
  );
  await admin.query(
    `
    CREATE TABLE dbo.items (id int PRIMARY KEY);
    CREATE TABLE dbo.other (id int PRIMARY KEY);`,
    {},
  );
  // A server permission, so it is granted in master.
  await using reader = await readOnlyLogin(
    server,
    admin,
    "EXEC master.sys.sp_executesql N'GRANT VIEW SERVER STATE TO {user}';",
  );
  const source = new SqlServerSource(new SqlServerDatabase(reader.address));
  const requests = async (where: string) =>
    (
      await admin.query(
        `SELECT COUNT(*) AS requests FROM sys.dm_exec_requests AS r JOIN sys.dm_exec_sessions AS s ON s.session_id = r.session_id WHERE s.login_name = @login ${where}`,
        { login: reader.login },
      )
    )[0]?.requests;
  {
    await using _blocker = await holding(
      admin,
      'ALTER TABLE dbo.other ADD note nvarchar(10) NULL;',
    );
    const stop = new AbortController();
    const discovery = source.discover({ signal: stop.signal });
    // SQL Server can miss a cancel that reaches it in the first millisecond
    // of a query, and then runs the query to its end (#8000), so the stop
    // comes only when each of the three queries of the tables waits on the
    // ALTER.
    await waitFor(
      async () =>
        assert.equal(await requests('AND r.blocking_session_id <> 0'), 3),
      { signal: t.signal },
    );

    const reason = new Error('The host stopped discovery');
    stop.abort(reason);

    await assert.rejects(discovery, (error) => error === reason);
    assert.equal(await requests(''), 0);
    await waitFor(
      async () => assert.equal(await sessionsOf(admin, reader.login), 0),
      { signal: t.signal },
    );
  }
  const catalog = await source.discover({ signal: t.signal });
  assert.deepEqual(
    catalog.streams.map(({ name }) => name),
    ['dbo.items', 'dbo.other'],
  );
});

// The requests that the clients sent through a hop, in the order they began
// over every accepted socket: each request as its socket and the bytes that
// the server had sent the client when the request began. TDS is half duplex,
// so a request begins at a chunk of the client that comes after bytes of the
// server; 'request' fires as it begins.
class Requests extends EventEmitter<{ request: [socket: Socket] }> {
  readonly #begun: { readonly socket: Socket; readonly start: number }[] = [];

  // At the accept, before the proxy reads the socket. The socket is paused
  // first: a 'data' listener on a socket that is not paused starts its flow,
  // and the chunks that come before the proxy reads would not reach the
  // server. Paused, the listener sees each chunk as the proxy reads it.
  watch(socket: Socket): void {
    let seen = -1;
    socket.pause();
    socket.on('data', () => {
      if (socket.bytesWritten > seen) {
        this.#begun.push({ socket, start: socket.bytesWritten });
        this.emit('request', socket);
      }
      seen = socket.bytesWritten;
    });
  }

  // The requests of these sockets, in the order they began.
  of(...sockets: readonly Socket[]) {
    return this.#begun.filter(({ socket }) => sockets.includes(socket));
  }

  // The requests of these sockets after the login of each, which is its first
  // logins requests: under load a login can end after the queries of another
  // connection, so a query is known by its place on its own socket.
  queries(logins: number, ...sockets: readonly Socket[]) {
    const sent = new Map<Socket, number>();
    return this.of(...sockets).filter(({ socket }) => {
      const own = (sent.get(socket) ?? 0) + 1;
      sent.set(socket, own);
      return own > logins;
    });
  }
}

// Where a stall stops discovery, in the bytes the server sends on each
// connection that runs its queries: right after its login, at the first byte
// of the answer to its first query, as in backlog #4206; in the tables; and
// in the last writes, which discovery reads last, from the request of the
// last writes on.
void test.each(
  [
    [
      'right after it logs in',
      ({ login }) => ({ from: 'the start', bytes: login + 1 }),
    ],
    ['while it reads the tables', () => ({ from: 'the start', bytes: 20_000 })],
    [
      'while it reads the last writes',
      ({ lastWrites }) => ({
        from: 'the last writes',
        bytes: Math.floor(lastWrites / 2),
      }),
    ],
  ] as const satisfies readonly (readonly [
    string,
    (bytes: { login: number; lastWrites: number }) => {
      readonly from: 'the start' | 'the last writes';
      readonly bytes: number;
    },
  ])[],
  ([when, stallAt]) =>
    test(`a discovery whose server stops sending ${when} fails with the reason of its signal when the signal aborts, and a discovery after the server sends again gives every table`, async (t) => {
      await using server = await sqlServer.database();
      await using clients = new AsyncDisposableStack();
      const admin = clients.use(
        new MssqlDataSource({
          connectionString: server.connectionString,
        }),
      );
      // Names long enough that the stall positions fall inside the read of
      // the tables and inside the read of the last writes.
      await admin.query(
        `
      DECLARE @table int = 0;
      WHILE @table < 800
      BEGIN
        DECLARE @create nvarchar(max) = CONCAT(N'CREATE TABLE dbo.', REPLICATE(N'n', 110), N'_', @table, N' (id int PRIMARY KEY)');
        EXEC(@create);
        SET @table += 1;
      END;`,
        {},
      );
      // A server permission, so it is granted in master.
      await using reader = await readOnlyLogin(
        server,
        admin,
        "EXEC master.sys.sp_executesql N'GRANT VIEW SERVER STATE TO {user}';",
      );
      await using proxy = new Proxy(
        { host: server.host, port: server.port },
        { clock: globalThis },
      );
      const { accepts, accepted, handler } = recordAccepts(proxy.forward);
      const requests = new Requests();
      accepts.on('connection', (socket) => requests.watch(socket));
      await using hop = await new Server(handler, {
        allowHalfOpen: true,
      }).serve(new TcpEndpoint());
      const address = {
        ...reader.address,
        server: hop.address.address,
        port: hop.address.port,
      };
      const source = new SqlServerSource(new SqlServerDatabase(address));
      await source.discover({ signal: t.signal });
      // The connections of opening the session: the pool's try, which
      // carries only its login, and three more, each with its login. The
      // pool lends a connection five times, and checks only its socket at
      // each lend: the version, the tables, the columns and the keys, which
      // run at once, and the last writes. Which of the three carries which
      // query varies by run, but the last writes are the fifth query, since
      // they wait for every answer before them.
      assert.equal(accepted.length, 4);
      const [tryConnection, ...queryConnections] = accepted;
      assert.ok(tryConnection);
      const login = tryConnection.bytesWritten;
      assert.ok(login < 20_000, `a login of ${login} bytes`);
      const logins = requests.of(tryConnection).length;
      const queries = requests.queries(logins, ...queryConnections);
      assert.equal(queries.length, 5);
      const lastWritesRequest = queries.at(-1);
      assert.ok(lastWritesRequest);
      const lastWrites =
        lastWritesRequest.socket.bytesWritten - lastWritesRequest.start;
      const { from, bytes } = stallAt({ login, lastWrites });
      assert.ok(bytes < lastWrites, `${bytes} of ${lastWrites} bytes`);
      const stall = new StallAfter({ stream: 'downstream', bytes });
      // Each connection that sent the request of the last writes, with the
      // bytes the server had sent it then.
      const lastWritesSent: (readonly [Socket, number])[] = [];
      {
        using stalled = new DisposableStack();
        if (from === 'the start') stalled.use(proxy.add(stall));
        // The requests of this discovery, counted over its own sockets.
        // The socket is paused, so a toxic added here is on before the
        // proxy forwards the request. The toxic counts the bytes that reach
        // it after its add, and the client sends the last writes only after
        // it read every answer before them, so only the last writes count.
        // A request is a query once its connection sent its login, so the
        // last writes are found by their place among the queries, not among
        // all requests: under load a login of another connection can end
        // after them (backlog #9265).
        const ownFrom = accepted.length;
        const sentOn = new Map<Socket, number>();
        let queries = 0;
        const onRequest = (socket: Socket) => {
          if (accepted.indexOf(socket) < ownFrom) return;
          const own = (sentOn.get(socket) ?? 0) + 1;
          sentOn.set(socket, own);
          if (own <= logins) return;
          queries += 1;
          if (queries !== 5) return;
          if (from === 'the last writes') stalled.use(proxy.add(stall));
          lastWritesSent.push([socket, socket.bytesWritten]);
        };
        requests.on('request', onRequest);
        stalled.defer(() => {
          requests.off('request', onRequest);
        });
        const stop = new AbortController();
        const discovery = source.discover({ signal: stop.signal });
        await stall.reached;

        const reason = new Error('The host stopped discovery');
        // What the clients send after the abort is no request of the
        // discovery, and could count up to the last writes: the attention
        // that cancels each statement in flight, and the rest of each login
        // still under way.
        requests.off('request', onRequest);
        stop.abort(reason);

        await assert.rejects(discovery, (error) => error === reason);
        // A stall from the last writes on holds them on their one
        // connection, after exactly its bytes.
        // The message names each discovery's requests per connection, so a
        // run that holds another request than the last writes says why
        // (backlog #9265).
        const sent = lastWritesSent.map(
          ([socket, before]) => socket.bytesWritten - before,
        );
        const expected = from === 'the last writes' ? [bytes] : [];
        const perSocket = (sockets: readonly Socket[]) =>
          sockets
            .map((socket) => {
              const own = requests.of(socket).length;
              return `${own} requests/${socket.bytesWritten} B`;
            })
            .join(', ');
        assert.deepEqual(
          sent,
          expected,
          `sent ${JSON.stringify(sent)}, expected ${JSON.stringify(expected)}; ${queries} queries of this discovery seen; first discovery: ${perSocket(accepted.slice(0, ownFrom))}; this discovery: ${perSocket(accepted.slice(ownFrom))}`,
        );
      }
      const catalog = await source.discover({ signal: t.signal });
      assert.equal(catalog.streams.length, 800);
    }),
);

test('two databases that each hold a table of one name load side by side in one pipeline', async (t) => {
  await using billing = await sqlServer.database();
  await using impact = await sqlServer.database();
  await using warehouse = await postgresServer.database();
  await using clients = new AsyncDisposableStack();
  const warehouseSql = clients.adopt(
    postgres(warehouse.connectionString, { max: 2, onnotice: () => {} }),
    (client) => client.end(),
  );
  for (const [server, name] of [
    [billing, "N'invoice'"],
    [impact, "N'brief'"],
  ] as const) {
    const admin = clients.use(
      new MssqlDataSource({ connectionString: server.connectionString }),
    );
    await admin.query(
      `CREATE TABLE dbo.files (id int PRIMARY KEY, name nvarchar(10) NOT NULL); INSERT dbo.files VALUES (1, ${name});`,
      {},
    );
  }
  // Each connection names its reader views after its database.
  const connection = async (name: string, server: TestDatabase) => {
    const source = new SqlServerSource(
      new SqlServerDatabase({ ...server.config, trustServerCertificate: true }),
    );
    const catalog = await source.discover({ signal: t.signal });
    const destination = new PostgresDestination({
      url: warehouse.connectionString,
    });
    return new Connection({
      name,
      source,
      destination,
      steps: catalog.streams.map(
        (stream) =>
          new Copy(
            stream,
            destination.table(`${name}_${stream.name.replace('.', '_')}`),
            {
              id: `${source.identity}/${stream.name}`,
              ...(stream.sourceDefinedCursor
                ? {
                    syncMode: 'incremental',
                    destinationSyncMode: 'append_dedup',
                  }
                : {
                    syncMode: 'full_refresh',
                    destinationSyncMode: 'overwrite',
                  }),
            },
          ),
      ),
    });
  };

  await new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url: warehouse.connectionString }),
    connections: [
      await connection('billing', billing),
      await connection('impact', impact),
    ],
    admission: new SemaphoreSlim(2),
  }).run();

  assert.deepEqual(
    {
      billing: (
        await warehouseSql<
          { name: string }[]
        >`SELECT name FROM marts.billing_dbo_files`
      ).map(({ name }) => name),
      impact: (
        await warehouseSql<
          { name: string }[]
        >`SELECT name FROM marts.impact_dbo_files`
      ).map(({ name }) => name),
    },
    { billing: ['invoice'], impact: ['brief'] },
  );
});

test('a column already named as a datetimeoffset or sql_variant sibling would be leaves the sibling the next free name, and changes still apply by key', async (t) => {
  await using server = await sqlServer.database();
  await using warehouse = await postgresServer.database();
  await using clients = new AsyncDisposableStack();
  const admin = clients.use(
    new MssqlDataSource({ connectionString: server.connectionString }),
  );
  const warehouseSql = clients.adopt(
    postgres(warehouse.connectionString, { max: 2, onnotice: () => {} }),
    (client) => client.end(),
  );
  const history = new PostgresSyncHistory({ url: warehouse.connectionString });
  await admin.query(
    `
    ALTER DATABASE CURRENT SET CHANGE_TRACKING = ON;
    CREATE TABLE dbo.clashing (
      anything sql_variant PRIMARY KEY,
      anything_type int NOT NULL,
      placed datetimeoffset(0) NOT NULL,
      placed_offset int NOT NULL,
      placed_offset_1 int NOT NULL,
      PLACED_OFFSET_2 int NOT NULL);
    ALTER TABLE dbo.clashing ENABLE CHANGE_TRACKING;
    -- One row each: a VALUES list gives a column one type across its rows.
    INSERT dbo.clashing VALUES (CAST(1 AS int), 7, '2025-01-02T03:04:05+02:00', 8, 9, 10);
    INSERT dbo.clashing VALUES (CAST(N'two' AS nvarchar(10)), 70, '2025-01-02T03:04:05-01:00', 80, 90, 100);`,
    {},
  );
  await using reader = await readOnlyLogin(
    server,
    admin,
    'GRANT VIEW CHANGE TRACKING ON dbo.clashing TO {user};',
  );
  const sync = syncer(
    new SqlServerDatabase(reader.address),
    warehouse.connectionString,
    history,
    t.signal,
  );
  const loaded = async () =>
    (
      await warehouseSql<
        Record<string, unknown>[]
      >`SELECT anything, anything_type::int, anything_type_1,
        placed_offset::int, placed_offset_1::int, "PLACED_OFFSET_2"::int AS upper, placed_offset_3::int
        FROM marts.dbo_clashing ORDER BY anything`
    ).map((row) => ({ ...row }));

  await sync();

  assert.deepEqual(await loaded(), [
    {
      anything: '1',
      anything_type: 7,
      anything_type_1: 'int',
      placed_offset: 8,
      placed_offset_1: 9,
      upper: 10,
      placed_offset_3: 120,
    },
    {
      anything: 'two',
      anything_type: 70,
      anything_type_1: 'nvarchar',
      placed_offset: 80,
      placed_offset_1: 90,
      upper: 100,
      placed_offset_3: -60,
    },
  ]);
  const [placed] =
    await warehouseSql`SELECT col_description('marts.dbo_clashing'::regclass, attnum) AS text
    FROM pg_attribute WHERE attrelid = 'marts.dbo_clashing'::regclass AND attname = 'placed'`;
  assert.match(String(placed?.text), /placed_offset_3 holds the offset/);

  await admin.query(
    "DELETE dbo.clashing WHERE anything = CAST(N'two' AS nvarchar(10));",
    {},
  );
  const { results } = await sync();

  // Applied by Change Tracking as one deletion, not by reading the table again.
  assert.deepEqual(
    results.map(({ count, deleted }) => [count, deleted]),
    [[0, 1]],
  );
  assert.deepEqual(
    (await loaded()).map(({ anything }) => anything),
    ['1'],
  );
});

test('a watch wakes only the streams whose change counter moved', async () => {
  await using server = await sqlServer.database();
  await using clients = new AsyncDisposableStack();
  const admin = clients.use(
    new MssqlDataSource({ connectionString: server.connectionString }),
  );
  await admin.query(
    `
    ALTER DATABASE CURRENT SET CHANGE_TRACKING = ON;
    CREATE TABLE dbo.tracked (id int PRIMARY KEY);
    ALTER TABLE dbo.tracked ENABLE CHANGE_TRACKING;
    CREATE TABLE dbo.stamped (id int PRIMARY KEY, stamp rowversion);
    CREATE TABLE dbo.plain (id int PRIMARY KEY);`,
    {},
  );
  await using reader = await readOnlyLogin(
    server,
    admin,
    'GRANT VIEW CHANGE TRACKING ON dbo.tracked TO {user};',
  );
  const source = new SqlServerSource(new SqlServerDatabase(reader.address));
  await using warehouse = await postgresServer.database();
  const controller = new AbortController();
  const watch = await watchSqlServer(
    source,
    warehouse.connectionString,
    globalThis,
    controller.signal,
  );
  const woken = async () => loadedBy(await watch.next());
  try {
    assert.deepEqual(await woken(), [
      'dbo.plain',
      'dbo.stamped',
      'dbo.tracked',
    ]);

    await admin.query('INSERT dbo.tracked VALUES (1);', {});
    assert.deepEqual(await woken(), ['dbo.tracked']);
    await admin.query('INSERT dbo.stamped (id) VALUES (1);', {});
    assert.deepEqual(await woken(), ['dbo.stamped']);
  } finally {
    controller.abort();
    await watch.return(undefined);
  }
});

test('a watch checks again one poll interval after a check, when the host gives the interval', async (t) => {
  await using server = await sqlServer.database();
  await using clients = new AsyncDisposableStack();
  const admin = clients.use(
    new MssqlDataSource({ connectionString: server.connectionString }),
  );
  await admin.query(
    'CREATE TABLE dbo.stamped (id int PRIMARY KEY, stamp rowversion);',
    {},
  );
  await using reader = await readOnlyLogin(server, admin, '');
  const source = new SqlServerSource(new SqlServerDatabase(reader.address), {
    pollIntervalMs: 1000,
  });
  await using warehouse = await postgresServer.database();
  const clock = createClock(Date.UTC(2026, 10, 6, 7, 12));
  const controller = new AbortController();
  const watch = await watchSqlServer(
    source,
    warehouse.connectionString,
    clock,
    controller.signal,
  );
  try {
    assert.deepEqual(loadedBy(await watch.next()), ['dbo.stamped']);
    await admin.query('INSERT dbo.stamped (id) VALUES (1);', {});

    const next = watch.next();
    await waitFor(() => assert.ok(clock.countTimers() > 0), {
      signal: t.signal,
    });
    const waited = clock.now;
    await clock.nextAsync();

    assert.equal(clock.now - waited, 1000);
    assert.deepEqual(loadedBy(await next), ['dbo.stamped']);
  } finally {
    controller.abort();
    await watch.return(undefined);
  }
});

test('a watch wakes a keyed table with no change feed within one check of an insert, an update of a column with statistics, a statistics refresh, or a truncate, with a login that reads nothing more', async (t) => {
  await using server = await sqlServer.database();
  await using clients = new AsyncDisposableStack();
  const admin = clients.use(
    new MssqlDataSource({ connectionString: server.connectionString }),
  );
  // The index gives title statistics, which SQL Server counts changes in.
  // It builds the statistics of a table created empty when a query first
  // needs them, as the queries of a real database have; here the refresh
  // builds them.
  await admin.query(
    `
    CREATE TABLE dbo.notes (id int PRIMARY KEY, title nvarchar(20) NOT NULL);
    CREATE INDEX notes_title ON dbo.notes (title);
    CREATE TABLE dbo.other (id int PRIMARY KEY);
    INSERT dbo.notes VALUES (1, N'a');
    INSERT dbo.other VALUES (1);
    UPDATE STATISTICS dbo.notes;
    UPDATE STATISTICS dbo.other;`,
    {},
  );
  await using reader = await readOnlyLogin(server, admin, '');
  const source = new SqlServerSource(new SqlServerDatabase(reader.address));
  const catalog = await source.discover({ signal: t.signal });
  // The login cannot read when each table was last written.
  assert.match(
    String(
      catalog.streams.find(({ name }) => name === 'dbo.notes')?.jsonSchema
        .description,
    ),
    /Granting the login VIEW SERVER STATE \(VIEW DATABASE STATE on Azure SQL Database\) would wake a watch on any write, also to a column with no statistics\./,
  );
  await using warehouse = await postgresServer.database();
  await using watch = await watcher(t, source, warehouse.connectionString);
  assert.deepEqual(await watch.first(), ['dbo.notes', 'dbo.other']);

  await admin.query("INSERT dbo.notes VALUES (2, N'b');", {});
  assert.deepEqual(await watch.woken(), ['dbo.notes']);
  await admin.query("UPDATE dbo.notes SET title = N'c' WHERE id = 1;", {});
  assert.deepEqual(await watch.woken(), ['dbo.notes']);
  await admin.query('UPDATE STATISTICS dbo.notes;', {});
  assert.deepEqual(await watch.woken(), ['dbo.notes']);
  // The refresh sets the count back to 0, the count the last check read,
  // and an update leaves the row count as it was.
  await admin.query(
    "UPDATE dbo.notes SET title = N'd' WHERE id = 1; UPDATE STATISTICS dbo.notes;",
    {},
  );
  assert.deepEqual(await watch.woken(), ['dbo.notes']);
  await admin.query('TRUNCATE TABLE dbo.notes;', {});
  assert.deepEqual(await watch.woken(), ['dbo.notes']);
});

test('an update of a column with no statistics waits for the hour, which wakes the tables read in full or by snapshot and not those read by Change Tracking or rowversion', async (t) => {
  await using server = await sqlServer.database();
  await using clients = new AsyncDisposableStack();
  const admin = clients.use(
    new MssqlDataSource({ connectionString: server.connectionString }),
  );
  await admin.query(
    `
    ALTER DATABASE CURRENT SET CHANGE_TRACKING = ON;
    CREATE TABLE dbo.tracked (id int PRIMARY KEY);
    ALTER TABLE dbo.tracked ENABLE CHANGE_TRACKING;
    CREATE TABLE dbo.stamped (id int PRIMARY KEY, stamp rowversion);
    CREATE TABLE dbo.tracked_stamped (id int PRIMARY KEY, stamp rowversion);
    ALTER TABLE dbo.tracked_stamped ENABLE CHANGE_TRACKING;
    CREATE TABLE dbo.notes (id int PRIMARY KEY, body nvarchar(50) NOT NULL);
    CREATE TABLE dbo.log (message nvarchar(20) NOT NULL);
    CREATE TABLE dbo.other (id int PRIMARY KEY);
    INSERT dbo.notes VALUES (1, N'x');
    INSERT dbo.other VALUES (1);
    UPDATE STATISTICS dbo.notes;
    UPDATE STATISTICS dbo.other;`,
    {},
  );
  await using reader = await readOnlyLogin(
    server,
    admin,
    'GRANT VIEW CHANGE TRACKING ON dbo.tracked TO {user}; GRANT VIEW CHANGE TRACKING ON dbo.tracked_stamped TO {user};',
  );
  const source = new SqlServerSource(new SqlServerDatabase(reader.address));
  const catalog = await source.discover({ signal: t.signal });
  const described = (name: string) =>
    String(
      catalog.streams.find((stream) => stream.name === name)?.jsonSchema
        .description,
    );
  // Change Tracking comes before the rowversion.
  assert.match(described('dbo.tracked_stamped'), /Change Tracking/);
  assert.match(described('dbo.log'), /Granting the login VIEW SERVER STATE/);
  await using warehouse = await postgresServer.database();
  await using watch = await watcher(t, source, warehouse.connectionString);
  assert.deepEqual(await watch.first(), [
    'dbo.log',
    'dbo.notes',
    'dbo.other',
    'dbo.stamped',
    'dbo.tracked',
    'dbo.tracked_stamped',
  ]);

  // Only the insert into dbo.other moves a count. On and off in CI this check
  // also woke dbo.stamped (backlog #9436): the message names @@DBTS before
  // and after, so a failure shows whether a row with a rowversion was
  // written or the watch woke the stream by itself.
  const lastRowversion = async () => {
    const [row] = await admin.query(
      'SELECT CAST(@@DBTS AS bigint) AS dbts',
      {},
    );
    return String(row?.dbts);
  };
  const dbtsBefore = await lastRowversion();
  await admin.query(
    "UPDATE dbo.notes SET body = N'y' WHERE id = 1; INSERT dbo.other VALUES (2);",
    {},
  );
  const woken = await watch.woken();
  assert.deepEqual(
    woken,
    ['dbo.other'],
    `woke ${JSON.stringify(woken)}; @@DBTS ${dbtsBefore} before the writes, ${await lastRowversion()} after the check`,
  );
  // The rowversion moves, which a table read by Change Tracking ignores.
  await admin.query('INSERT dbo.stamped (id) VALUES (1);', {});
  assert.deepEqual(await watch.woken(), ['dbo.stamped']);
  // 51 minutes after the start, past 08:00 on the clock.
  watch.clock.setSystemTime(watch.clock.now + 50 * 60_000);
  await admin.query('INSERT dbo.other VALUES (3);', {});
  assert.deepEqual(await watch.woken(), ['dbo.other']);
  watch.clock.setSystemTime(watch.clock.now + 10 * 60_000);
  assert.deepEqual(await watch.woken(), ['dbo.log', 'dbo.notes', 'dbo.other']);
});

test('a login that may read when each table was last written wakes a table within one check of an update of a column with no statistics, and a table with no key or statistics after an insert', async (t) => {
  await using server = await sqlServer.database();
  await using clients = new AsyncDisposableStack();
  const admin = clients.use(
    new MssqlDataSource({ connectionString: server.connectionString }),
  );
  await admin.query(
    `
    CREATE TABLE dbo.notes (id int PRIMARY KEY, body nvarchar(50) NOT NULL);
    CREATE TABLE dbo.log (message nvarchar(20) NOT NULL);
    INSERT dbo.notes VALUES (1, N'x');
    UPDATE STATISTICS dbo.notes;`,
    {},
  );
  // A server permission, so it is granted in master.
  await using reader = await readOnlyLogin(
    server,
    admin,
    "EXEC master.sys.sp_executesql N'GRANT VIEW SERVER STATE TO {user}';",
  );
  const source = new SqlServerSource(new SqlServerDatabase(reader.address));
  const catalog = await source.discover({ signal: t.signal });
  assert.doesNotMatch(
    String(
      catalog.streams.find(({ name }) => name === 'dbo.notes')?.jsonSchema
        .description,
    ),
    /VIEW SERVER STATE/,
  );
  await using warehouse = await postgresServer.database();
  await using watch = await watcher(t, source, warehouse.connectionString);
  assert.deepEqual(await watch.first(), ['dbo.log', 'dbo.notes']);

  await admin.query("UPDATE dbo.notes SET body = N'y' WHERE id = 1;", {});
  assert.deepEqual(await watch.woken(), ['dbo.notes']);
  await admin.query("INSERT dbo.log VALUES (N'started');", {});
  assert.deepEqual(await watch.woken(), ['dbo.log']);
});

test('a watch wakes a table whose statistics SQL Server has not built within one check of an insert or a delete, with a login that reads nothing more', async (t) => {
  await using server = await sqlServer.database();
  await using clients = new AsyncDisposableStack();
  const admin = clients.use(
    new MssqlDataSource({ connectionString: server.connectionString }),
  );
  // Created empty, and no query has needed their statistics since, so
  // SQL Server has not built them and they count nothing.
  await admin.query(
    `
    CREATE TABLE dbo.notes (id int PRIMARY KEY, title nvarchar(20) NOT NULL);
    CREATE TABLE dbo.other (id int PRIMARY KEY);`,
    {},
  );
  await using reader = await readOnlyLogin(server, admin, '');
  const source = new SqlServerSource(new SqlServerDatabase(reader.address));
  await using warehouse = await postgresServer.database();
  await using watch = await watcher(t, source, warehouse.connectionString);
  assert.deepEqual(await watch.first(), ['dbo.notes', 'dbo.other']);

  await admin.query("INSERT dbo.notes VALUES (1, N'a');", {});
  assert.deepEqual(await watch.woken(), ['dbo.notes']);
  await admin.query('DELETE dbo.notes WHERE id = 1;', {});
  assert.deepEqual(await watch.woken(), ['dbo.notes']);
});

test('a login the server refuses during a watch fails every stream as config after one login attempt, and no later check tries it again', async (t) => {
  await using server = await sqlServer.database();
  await using clients = new AsyncDisposableStack();
  const admin = clients.use(
    new MssqlDataSource({ connectionString: server.connectionString }),
  );
  // Three sync strategies, so the first check reads the database version,
  // the statistics and the row counts.
  await admin.query(
    `
    ALTER DATABASE CURRENT SET CHANGE_TRACKING = ON;
    CREATE TABLE dbo.tracked (id int PRIMARY KEY);
    ALTER TABLE dbo.tracked ENABLE CHANGE_TRACKING;
    CREATE TABLE dbo.stamped (id int PRIMARY KEY, stamp rowversion);
    CREATE TABLE dbo.plain (id int PRIMARY KEY);`,
    {},
  );
  await using reader = await readOnlyLogin(
    server,
    admin,
    'GRANT VIEW CHANGE TRACKING ON dbo.tracked TO {user};',
  );
  const source = new SqlServerSource(new SqlServerDatabase(reader.address));
  await using warehouse = await postgresServer.database();
  await using watch = await watcher(t, source, warehouse.connectionString);
  await admin.query(`ALTER LOGIN ${reader.user} DISABLE;`, {});
  const failedLogins = async () =>
    (
      await admin.query("EXEC sp_readerrorlog 0, 1, N'Login failed', @login", {
        login: reader.login,
      })
    ).length;

  // The watch's own discovery meets the refused login, so no stream loads.
  const first = await watch.next();
  assert.ok(!first.done);
  assert.equal(first.value.kind, 'pass');
  assert.deepEqual(
    first.value.outcomes.map(({ copy, failures }) => [
      copy.from.name,
      failures.map(({ error, failureType }) => [
        error instanceof SqlServerAuthenticationFailedError,
        failureType,
      ]),
    ]),
    [
      ['dbo.plain', [[true, 'config']]],
      ['dbo.stamped', [[true, 'config']]],
      ['dbo.tracked', [[true, 'config']]],
    ],
  );
  // The connection stopped, which ends the watch.
  await assert.rejects(watch.next(), WatchError);
  // The time of three checks.
  await watch.clock.tickAsync(3 * 30_000);
  // A login that a check tried would be refused before this one, which comes
  // after it.
  await assert.rejects(
    new SqlServerDatabase(reader.address).open({ signal: t.signal }),
    SqlServerAuthenticationFailedError,
  );
  await waitFor(async () => assert.ok((await failedLogins()) >= 2), {
    signal: t.signal,
  });
  assert.equal(await failedLogins(), 2);
});

test('the change checks of a watch, 35 seconds apart in real time, read on the server sessions that the first check logged in to', async (t) => {
  await using server = await sqlServer.database();
  await using clients = new AsyncDisposableStack();
  const admin = clients.use(
    new MssqlDataSource({ connectionString: server.connectionString }),
  );
  // Three sync strategies, so each check reads the database version, the
  // statistics and the row counts.
  await admin.query(
    `
    ALTER DATABASE CURRENT SET CHANGE_TRACKING = ON;
    CREATE TABLE dbo.tracked (id int PRIMARY KEY);
    ALTER TABLE dbo.tracked ENABLE CHANGE_TRACKING;
    CREATE TABLE dbo.stamped (id int PRIMARY KEY, stamp rowversion);
    CREATE TABLE dbo.plain (id int PRIMARY KEY);`,
    {},
  );
  await using reader = await readOnlyLogin(
    server,
    admin,
    'GRANT VIEW CHANGE TRACKING ON dbo.tracked TO {user};',
  );
  const loggedIn = async () =>
    (
      await admin.query(
        `SELECT CONCAT(session_id, ' ', CONVERT(varchar(27), login_time, 126)) AS session FROM sys.dm_exec_sessions WHERE login_name = @login ORDER BY session`,
        { login: reader.login },
      )
    ).map(({ session }) => session);
  const source = new SqlServerSource(new SqlServerDatabase(reader.address));
  await using warehouse = await postgresServer.database();
  await using watch = await watcher(t, source, warehouse.connectionString);
  await watch.first();
  // A check that finds no change makes no pass, so the sessions of the
  // login are those of the checks once the pass's own have ended.
  await watch.check();
  // The server tells how long each session has been idle, on its own clock.
  // A session that ended is not in the list.
  await waitFor(
    async () => {
      const sessions = await admin.query(
        'SELECT DATEDIFF(second, last_request_end_time, GETDATE()) AS idle FROM sys.dm_exec_sessions WHERE login_name = @login',
        { login: reader.login },
      );
      assert.ok(sessions.every(({ idle }) => Number(idle) >= 35));
    },
    { signal: t.signal, interval: 1000 },
  );
  const first = await loggedIn();
  // The row makes the next check start a pass, which tells that the check
  // ended.
  await admin.query('INSERT dbo.plain VALUES (1);', {});
  const woken = await watch.woken();

  assert.ok(woken.includes('dbo.plain'), String(woken));
  assert.ok(first.length > 0);
  // The sessions of the pass end after it; those of the checks stay.
  await waitFor(async () => assert.deepEqual(await loggedIn(), first), {
    signal: t.signal,
  });
});

test('a server that cannot be reached at the start of a watch fails every stream as system, and the discovery after the back-off opens it again and wakes every stream', async (t) => {
  await using server = await sqlServer.database();
  await using clients = new AsyncDisposableStack();
  const admin = clients.use(
    new MssqlDataSource({ connectionString: server.connectionString }),
  );
  await admin.query(
    `
    ALTER DATABASE CURRENT SET CHANGE_TRACKING = ON;
    CREATE TABLE dbo.tracked (id int PRIMARY KEY);
    ALTER TABLE dbo.tracked ENABLE CHANGE_TRACKING;
    CREATE TABLE dbo.plain (id int PRIMARY KEY);
    INSERT dbo.tracked VALUES (1);
    INSERT dbo.plain VALUES (1);`,
    {},
  );
  await using reader = await readOnlyLogin(
    server,
    admin,
    'GRANT VIEW CHANGE TRACKING ON dbo.tracked TO {user};',
  );
  await using proxy = new Proxy(
    { host: server.host, port: server.port },
    { clock: globalThis },
  );
  const hop = new Server(proxy.forward, { allowHalfOpen: true });
  // Both servings of the hop, so each outlives the watch.
  await using servings = new AsyncDisposableStack();
  const serving = servings.use(await hop.serve(new TcpEndpoint()));
  const { port } = serving.address;
  const source = new SqlServerSource(
    new SqlServerDatabase({
      ...reader.address,
      server: serving.address.address,
      port,
    }),
  );
  await using warehouse = await postgresServer.database();
  await using watch = await watcher(t, source, warehouse.connectionString);
  // The server goes down: once the connections of the discovery end, the
  // hop stops listening, so each connect is refused.
  await serving.shutdown(t.signal);

  // The watch's own discovery meets the server first.
  const first = await watch.next();
  assert.ok(!first.done);
  assert.equal(first.value.kind, 'pass');
  assert.deepEqual(
    first.value.outcomes.map(({ copy, failures }) => [
      copy.from.name,
      failures.map(({ error, failureType }) => [
        error instanceof SqlServerDatabaseNotReachableError,
        failureType,
      ]),
    ]),
    [
      ['dbo.plain', [[true, 'system']]],
      ['dbo.tracked', [[true, 'system']]],
    ],
  );
  servings.use(await hop.serve(new TcpEndpoint({ port })));
  const pass = watch.next();
  // Past the back-off of the first retry, at most 10 s: the discovery
  // succeeds, and its first check wakes every stream.
  await watch.check();
  assert.deepEqual(loadedBy(await pass), ['dbo.plain', 'dbo.tracked']);
});

test('a check that times out while the server has not answered its login fails every stream with the open and its time', async (t) => {
  await using server = await sqlServer.database();
  await using clients = new AsyncDisposableStack();
  const admin = clients.use(
    new MssqlDataSource({ connectionString: server.connectionString }),
  );
  await admin.query(
    `
    ALTER DATABASE CURRENT SET CHANGE_TRACKING = ON;
    CREATE TABLE dbo.tracked (id int PRIMARY KEY);
    ALTER TABLE dbo.tracked ENABLE CHANGE_TRACKING;
    CREATE TABLE dbo.plain (id int PRIMARY KEY);`,
    {},
  );
  await using reader = await readOnlyLogin(
    server,
    admin,
    'GRANT VIEW CHANGE TRACKING ON dbo.tracked TO {user};',
  );
  await using proxy = new Proxy(
    { host: server.host, port: server.port },
    { clock: globalThis },
  );
  const { accepts, handler } = recordAccepts(proxy.forward);
  await using hop = await new Server(handler, {
    allowHalfOpen: true,
  }).serve(new TcpEndpoint());
  const source = new SqlServerSource(
    new SqlServerDatabase({
      ...reader.address,
      server: hop.address.address,
      port: hop.address.port,
    }),
  );
  await using warehouse = await postgresServer.database();
  const warehouseSql = clients.adopt(
    postgres(warehouse.connectionString, { max: 1, onnotice: () => {} }),
    (client) => client.end(),
  );
  using signals = signalFailures(source);
  await using watch = await watcher(t, source, warehouse.connectionString);
  const blockedRequests = async () =>
    (
      await admin.query(
        'SELECT COUNT(*) AS requests FROM sys.dm_exec_requests AS r JOIN sys.dm_exec_sessions AS s ON s.session_id = r.session_id WHERE s.login_name = @login AND r.blocking_session_id <> 0',
        { login: reader.login },
      )
    )[0]?.requests;
  // The watch's own discovery runs first, and its first check follows it at
  // once. An open ALTER, which leaves the table as it was, holds the
  // discovery while its three queries of the tables wait, each on a
  // connection it has opened; the rest of the discovery reuses those. So the
  // first connection the hop accepts after the commit is the check's, and
  // from its accept no byte, end or error of the server reaches it.
  using silence = new DisposableStack();
  const accepting = Promise.withResolvers<Socket>();
  {
    await using _blocker = await holding(
      admin,
      'ALTER TABLE dbo.plain ADD note int NULL; ALTER TABLE dbo.plain DROP COLUMN note;',
    );
    void watch.next();
    await waitFor(async () => assert.equal(await blockedRequests(), 3), {
      signal: t.signal,
    });
    accepts.once('connection', (socket) => {
      silence.use(proxy.add(new Vanish({ stream: 'downstream' })));
      accepting.resolve(socket);
    });
  }
  const held = await accepting.promise;

  await watch.clock.tickAsync(10_000);

  await waitFor(() => assert.equal(signals.failures.length, 2), {
    signal: t.signal,
  });
  assert.deepEqual(
    signals.failures.map(({ error }) =>
      Error.isError(error) && error.cause instanceof DOMException
        ? error.cause.name
        : error,
    ),
    ['TimeoutError', 'TimeoutError'],
  );
  assert.deepEqual(
    [
      ...(await warehouseSql`SELECT c.stream, a.error FROM _warehouse.sync_attempts AS a JOIN _warehouse.extraction_coverage AS c ON c.attempt_id = a.id WHERE a.status = 'failed' ORDER BY c.stream`),
    ],
    [
      { stream: 'dbo.plain', error: 'timed out in open after 10000 ms' },
      { stream: 'dbo.tracked', error: 'timed out in open after 10000 ms' },
    ],
  );
  // No byte of the server reached the connection that the check opened.
  assert.equal(held.bytesWritten, 0);
});

test('a watch that stops closes the session its checks opened', async (t) => {
  await using server = await sqlServer.database();
  await using clients = new AsyncDisposableStack();
  const admin = clients.use(
    new MssqlDataSource({ connectionString: server.connectionString }),
  );
  await admin.query(
    'CREATE TABLE dbo.plain (id int PRIMARY KEY); INSERT dbo.plain VALUES (1);',
    {},
  );
  await using reader = await readOnlyLogin(server, admin, '');
  const source = new SqlServerSource(new SqlServerDatabase(reader.address));
  await using warehouse = await postgresServer.database();
  {
    await using watch = await watcher(t, source, warehouse.connectionString);

    assert.deepEqual(await watch.first(), ['dbo.plain']);
    // The pass closed its own session, so this one is the watch's.
    assert.ok(Number(await sessionsOf(admin, reader.login)) > 0);
  }

  // An idle connection that nothing closed stays 30 s.
  await waitFor(
    async () => assert.equal(await sessionsOf(admin, reader.login), 0),
    { signal: t.signal },
  );
});

test('a check whose queries an open TRUNCATE blocks for longer than their lock timeout fails no stream and wakes only the stream whose rowversion moved, and the next check after the commit wakes the truncated table', async (t) => {
  await using server = await sqlServer.database();
  await using clients = new AsyncDisposableStack();
  const admin = clients.use(
    new MssqlDataSource({ connectionString: server.connectionString }),
  );
  await admin.query(
    `
    CREATE TABLE dbo.other (id int PRIMARY KEY);
    CREATE TABLE dbo.plain (id int PRIMARY KEY);
    CREATE TABLE dbo.stamped (id int PRIMARY KEY, stamp rowversion);
    INSERT dbo.other VALUES (1);
    INSERT dbo.plain VALUES (1);`,
    {},
  );
  // A server permission, so it is granted in master. With it, a check reads
  // the statistics, the row counts and the last writes.
  await using reader = await readOnlyLogin(
    server,
    admin,
    "EXEC master.sys.sp_executesql N'GRANT VIEW SERVER STATE TO {user}';",
  );
  const source = new SqlServerSource(new SqlServerDatabase(reader.address));
  await using warehouse = await postgresServer.database();
  const warehouseSql = clients.adopt(
    postgres(warehouse.connectionString, { max: 1, onnotice: () => {} }),
    (client) => client.end(),
  );
  using signals = signalFailures(source);
  await using watch = await watcher(t, source, warehouse.connectionString);
  assert.deepEqual(await watch.first(), [
    'dbo.other',
    'dbo.plain',
    'dbo.stamped',
  ]);
  {
    await using blocker = await holding(admin, 'TRUNCATE TABLE dbo.other;');
    await admin.query('INSERT dbo.stamped (id) VALUES (1);', {});

    // The statistics, the row counts and the last writes wait on the lock
    // and give no news; the database version takes no lock.
    const locked = await watch.woken();
    const failed =
      await warehouseSql`SELECT count(*)::int AS attempts FROM _warehouse.sync_attempts WHERE status = 'failed'`;
    await blocker[Symbol.asyncDispose]();
    const committedWoken = await watch.woken();

    assert.deepEqual(locked, ['dbo.stamped']);
    assert.deepEqual(signals.failures, []);
    assert.deepEqual([...failed], [{ attempts: 0 }]);
    assert.deepEqual(committedWoken, ['dbo.other']);
  }
});

test('a check that times out while the server stops sending the answers to its queries fails each stream with the query it waited on and its time', async (t) => {
  await using server = await sqlServer.database();
  await using clients = new AsyncDisposableStack();
  const admin = clients.use(
    new MssqlDataSource({ connectionString: server.connectionString }),
  );
  await admin.query(
    'CREATE TABLE dbo.plain (id int PRIMARY KEY); INSERT dbo.plain VALUES (1);',
    {},
  );
  await using reader = await readOnlyLogin(server, admin, '');
  await using proxy = new Proxy(
    { host: server.host, port: server.port },
    { clock: globalThis },
  );
  await using hop = await new Server(proxy.forward, {
    allowHalfOpen: true,
  }).serve(new TcpEndpoint());
  const source = new SqlServerSource(
    new SqlServerDatabase({
      ...reader.address,
      server: hop.address.address,
      port: hop.address.port,
    }),
  );
  await using warehouse = await postgresServer.database();
  const warehouseSql = clients.adopt(
    postgres(warehouse.connectionString, { max: 1, onnotice: () => {} }),
    (client) => client.end(),
  );
  using signals = signalFailures(source);
  await using watch = await watcher(t, source, warehouse.connectionString);
  assert.deepEqual(await watch.first(), ['dbo.plain']);
  // The session of the watch is open, so the check waits in its queries.
  const stall = new StallAfter({ stream: 'downstream', bytes: 1 });
  const stalled = proxy.add(stall);
  void watch.next();
  await watch.check();
  await stall.reached;
  try {
    await watch.clock.tickAsync(10_000);

    await waitFor(() => assert.equal(signals.failures.length, 1), {
      signal: t.signal,
    });
    assert.deepEqual(
      [
        ...(await warehouseSql`SELECT c.stream, a.error FROM _warehouse.sync_attempts AS a JOIN _warehouse.extraction_coverage AS c ON c.attempt_id = a.id WHERE a.status = 'failed'`),
      ],
      [
        {
          stream: 'dbo.plain',
          error: 'timed out in statistics after 10000 ms',
        },
      ],
    );
  } finally {
    stalled[Symbol.dispose]();
  }
});

test('a watch wakes a Change Tracking table within one check of a truncate, which moves no Change Tracking version, and the read empties it', async (t) => {
  await using server = await sqlServer.database();
  await using clients = new AsyncDisposableStack();
  const admin = clients.use(
    new MssqlDataSource({ connectionString: server.connectionString }),
  );
  await admin.query(
    `
    ALTER DATABASE CURRENT SET CHANGE_TRACKING = ON;
    CREATE TABLE dbo.items (id int PRIMARY KEY);
    ALTER TABLE dbo.items ENABLE CHANGE_TRACKING;
    CREATE TABLE dbo.other (id int PRIMARY KEY);
    ALTER TABLE dbo.other ENABLE CHANGE_TRACKING;
    INSERT dbo.items VALUES (1), (2);`,
    {},
  );
  await using reader = await readOnlyLogin(
    server,
    admin,
    'GRANT VIEW CHANGE TRACKING ON dbo.items TO {user}; GRANT VIEW CHANGE TRACKING ON dbo.other TO {user};',
  );
  const source = new SqlServerSource(new SqlServerDatabase(reader.address));
  await using warehouse = await postgresServer.database();
  const warehouseSql = clients.adopt(
    postgres(warehouse.connectionString, { max: 1, onnotice: () => {} }),
    (client) => client.end(),
  );
  await using watch = await watcher(t, source, warehouse.connectionString);
  assert.deepEqual(await watch.first(), ['dbo.items', 'dbo.other']);

  await admin.query('TRUNCATE TABLE dbo.items;', {});
  assert.deepEqual(await watch.woken(), ['dbo.items']);
  assert.deepEqual(
    [...(await warehouseSql`SELECT id FROM marts.dbo_items`)],
    [],
  );
});

// A table large enough that its read outlasts every buffer of the hop, the
// sockets and the driver, as one Pipeline over it.
async function largeTableRead(
  warehouse: Database,
  admin: MssqlDataSource,
  hop: Serving<SocketAddress>,
  reader: Awaited<ReturnType<typeof readOnlyLogin>>,
  clock: PipelineClock,
  signal: AbortSignal,
) {
  await admin.query(
    `
    CREATE TABLE dbo.bookings (note nvarchar(2000) NOT NULL);
    INSERT dbo.bookings
      SELECT TOP (${largeTableRows}) REPLICATE(N'x', 2000)
      FROM sys.all_objects AS a CROSS JOIN sys.all_objects AS b;`,
    {},
  );
  const source = new SqlServerSource(
    new SqlServerDatabase({
      ...reader.address,
      server: hop.address.address,
      port: hop.address.port,
    }),
  );
  const catalog = await source.discover({ signal });
  const destination = new PostgresDestination({
    url: warehouse.connectionString,
  });
  return new Pipeline({
    clock,
    history: new PostgresSyncHistory({ url: warehouse.connectionString }),
    connections: [
      new Connection({
        name: 'sql-server',
        source,
        destination,
        steps: catalog.streams.map(
          (stream) =>
            new Copy(stream, destination.table(stream.name.replace('.', '_')), {
              id: `${source.identity}/${stream.name}`,
              ...(stream.sourceDefinedCursor
                ? {
                    syncMode: 'incremental',
                    destinationSyncMode: 'append_dedup',
                  }
                : {
                    syncMode: 'full_refresh',
                    destinationSyncMode: 'overwrite',
                  }),
            }),
        ),
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
}

const largeTableRows = 4000;
const hourMs = 3_600_000;

test('a read whose server stops sending fails as a transient failure, which the run tries again on its back-off, and the next run loads every row', async (t) => {
  await using server = await sqlServer.database();
  await using warehouse = await postgresServer.database();
  await using clients = new AsyncDisposableStack();
  const admin = clients.use(
    new MssqlDataSource({ connectionString: server.connectionString }),
  );
  await using reader = await readOnlyLogin(server, admin, '');
  await using proxy = new Proxy(
    { host: server.host, port: server.port },
    { clock: globalThis },
  );
  await using hop = await new Server(proxy.forward, {
    allowHalfOpen: true,
  }).serve(new TcpEndpoint());
  const clock = createClock(Date.UTC(2026, 10, 9, 7, 12));
  const pipeline = await largeTableRead(
    warehouse,
    admin,
    hop,
    reader,
    clock,
    t.signal,
  );

  const stall = new StallAfter({ stream: 'downstream', bytes: 1_000_000 });
  const stalled = proxy.add(stall);
  let settled = false;
  const run = failing(() => pipeline.run()).finally(() => {
    settled = true;
  });
  await stall.reached;
  assert.equal(settled, false);
  // Checks on the clock, with real time between them for what the hop forwarded
  // before it stalled to drain, and for the driver to give up on its cancel.
  await waitFor(
    async () => {
      await clock.tickAsync(hourMs);
      assert.ok(settled);
    },
    { signal: t.signal, interval: 500 },
  );
  const error = await run;

  assert.deepEqual(
    error.results.flatMap(({ failures }) =>
      failures.map(({ error: failure, failureType }) => [
        failure instanceof SqlServerConnectionClosedError,
        failureType,
        // The check that found no row between two checks an hour apart.
        String(failure),
      ]),
    ),
    [
      [
        true,
        'transient',
        'SqlServerConnectionClosedError: The server sent no row for over 3600000 ms',
      ],
    ],
  );
  stalled[Symbol.dispose]();
  const loaded = await pipeline.run();
  assert.deepEqual(
    loaded.flatMap(({ count }) => count),
    [largeTableRows],
  );
});

test('a stop ends a read whose server stopped sending', async (t) => {
  await using server = await sqlServer.database();
  await using warehouse = await postgresServer.database();
  await using clients = new AsyncDisposableStack();
  const admin = clients.use(
    new MssqlDataSource({ connectionString: server.connectionString }),
  );
  // A read then waits for a lock of its table, and reads no row version.
  await admin.query(
    'ALTER DATABASE CURRENT SET READ_COMMITTED_SNAPSHOT OFF WITH ROLLBACK IMMEDIATE; ALTER DATABASE CURRENT SET ALLOW_SNAPSHOT_ISOLATION OFF;',
    {},
  );
  await using reader = await readOnlyLogin(server, admin, '');
  await using proxy = new Proxy(
    { host: server.host, port: server.port },
    { clock: globalThis },
  );
  await using hop = await new Server(proxy.forward, {
    allowHalfOpen: true,
  }).serve(new TcpEndpoint());
  const pipeline = await largeTableRead(
    warehouse,
    admin,
    hop,
    reader,
    globalThis,
    t.signal,
  );
  const controller = new AbortController();

  // The lock of the table holds the read before its first row, so the read
  // waits on a driver with no row when the server's bytes stop, the answer to a
  // cancel among them. A stop while rows still arrive ends at the next row,
  // with no help.
  await using _locked = await holding(
    admin,
    'SELECT TOP (1) note FROM dbo.bookings WITH (TABLOCKX, HOLDLOCK)',
  );
  const run = pipeline.run({ signal: controller.signal });
  await waitFor(
    async () => {
      const [requests] = await admin.query(
        "SELECT COUNT(*) AS waiting FROM sys.dm_exec_requests AS r CROSS APPLY sys.dm_exec_sql_text(r.sql_handle) AS t WHERE r.blocking_session_id <> 0 AND r.database_id = DB_ID() AND CHARINDEX('bookings', t.text) > 0",
        {},
      );
      assert.equal(requests?.waiting, 1);
    },
    { signal: t.signal },
  );
  const stall = new StallAfter({ stream: 'downstream', bytes: 0 });
  using _stalled = proxy.add(stall);
  await stall.reached;
  const stop = new Error('stop');
  controller.abort(stop);
  const outcome = await run.then(
    () => 'the run finished',
    (error: unknown) => error,
  );

  assert.equal(outcome, stop);
});

test('a read that keeps making progress outlasts the limit: it fails on silence, not on its length', async (t) => {
  await using server = await sqlServer.database();
  await using warehouse = await postgresServer.database();
  await using clients = new AsyncDisposableStack();
  const admin = clients.use(
    new MssqlDataSource({ connectionString: server.connectionString }),
  );
  await using reader = await readOnlyLogin(server, admin, '');
  await using proxy = new Proxy(
    { host: server.host, port: server.port },
    { clock: globalThis },
  );
  await using hop = await new Server(proxy.forward, {
    allowHalfOpen: true,
  }).serve(new TcpEndpoint());
  const clock = createClock(Date.UTC(2026, 10, 9, 7, 12));
  const pipeline = await largeTableRead(
    warehouse,
    admin,
    hop,
    reader,
    clock,
    t.signal,
  );

  const first = new StallAfter({ stream: 'downstream', bytes: 1_000_000 });
  const firstStalled = proxy.add(first);
  const run = pipeline.run();
  await first.reached;
  await clock.tickAsync(hourMs - 60_000);
  // Added before the first goes, so it counts what the first held.
  const again = new StallAfter({ stream: 'downstream', bytes: 1_000_000 });
  const againStalled = proxy.add(again);
  firstStalled[Symbol.dispose]();
  await again.reached;
  await clock.tickAsync(hourMs - 60_000);
  againStalled[Symbol.dispose]();
  const loaded = await run;

  assert.deepEqual(
    loaded.flatMap(({ count }) => count),
    [largeTableRows],
  );
});

test('a login refused at a new connection during a watch fails its streams as config once, and no later check tries it again', async (t) => {
  await using server = await sqlServer.database();
  await using warehouse = await postgresServer.database();
  await using clients = new AsyncDisposableStack();
  const admin = clients.use(
    new MssqlDataSource({ connectionString: server.connectionString }),
  );
  await admin.query(
    'CREATE TABLE dbo.items (id int PRIMARY KEY); INSERT dbo.items VALUES (1);',
    {},
  );
  await using reader = await readOnlyLogin(server, admin, '');
  await using proxy = new Proxy(
    { host: server.host, port: server.port },
    { clock: globalThis },
  );
  const { accepted, handler } = recordAccepts(proxy.forward);
  await using hop = await new Server(handler, {
    allowHalfOpen: true,
  }).serve(new TcpEndpoint());
  const database = new SqlServerDatabase({
    ...reader.address,
    server: hop.address.address,
    port: hop.address.port,
  });
  const source = new SqlServerSource(database);
  using signals = signalFailures(source);
  await using watch = await watcher(t, source, warehouse.connectionString);
  await watch.first();

  await admin.query(`ALTER LOGIN ${reader.user} DISABLE;`, {});
  try {
    const sessions = await admin.query(
      `SELECT session_id AS id FROM sys.dm_exec_sessions WHERE QUOTENAME(login_name) = '${reader.user}'`,
      {},
    );
    for (const { id } of sessions) await kill(admin, Number(id));
    const closed = () => assert.ok(accepted.every((socket) => socket.closed));
    // The server can answer a KILL before the client reads the end of the
    // session, and a check that meets such a session fails as transient.
    await waitFor(closed, { signal: t.signal });
    const before = accepted.length;
    await watch.check();
    // The check runs the two queries of the table at once, each on a new
    // connection, and fails at the first refused login, while the other login
    // can still be on its way.
    await waitFor(
      () => {
        assert.equal(accepted.length, before + 2);
        closed();
        assert.ok(signals.failures.length > 0);
      },
      { signal: t.signal },
    );
    for (let check = 0; check < 3; check += 1) await watch.check();
    // A login that a check tried would connect before this one, which comes
    // after it.
    await assert.rejects(
      database.open({ signal: t.signal }),
      SqlServerAuthenticationFailedError,
    );

    assert.deepEqual(
      signals.failures.map(({ error, failureType }) => [
        error instanceof SqlServerAuthenticationFailedError,
        failureType,
      ]),
      [[true, 'config']],
    );
    assert.equal(accepted.length, before + 3);
  } finally {
    await admin.query(`ALTER LOGIN ${reader.user} ENABLE;`, {});
  }
});

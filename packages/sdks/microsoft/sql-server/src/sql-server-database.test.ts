import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { inspect } from 'node:util';

import { waitFor } from '@testrig/eventually';
import { test } from '@testrig/parameterized';
import {
  SqlServer,
  type SqlServerDatabase as TestDatabase,
} from '@testrig/sqlserver';
import { MssqlDataSource } from '@zukhruf/sql/mssql';
import {
  SqlServerAuthenticationFailedError,
  SqlServerConnectionClosedError,
  SqlServerDatabaseNotReachableError,
  SqlServerError,
  SqlServerLockTimeoutError,
  SqlServerPermissionDeniedError,
} from '@zukhruf/sql/sqlserver';

import {
  ChangeHistoryExpiredError,
  type ChangePosition,
  OffsetTimestamp,
  type SqlServerChange,
  SqlServerDatabase,
  type SqlServerLogin,
  type SqlServerSession,
  type SqlServerTable,
  VariantValue,
} from './index.ts';

// A read of a test: on the real clock, and nothing stops it.
const reading = { clock: globalThis, signal: undefined };

const sqlServer = new SqlServer({ environment: process.env });

// The login of a test database, whose server signs its own certificate.
const passwordLogin = ({
  server,
  port,
  database,
  user,
  password,
}: TestDatabase['config']): SqlServerLogin => ({
  server,
  port,
  database,
  signIn: { kind: 'password', user, password },
  trustServerCertificate: true,
});

// A real db_datareader identity, with the additional grants this test needs. Its
// password holds a semicolon and braces, which an address carries whole.
async function readOnlyLogin(
  database: TestDatabase,
  admin: MssqlDataSource,
  setup: string,
) {
  await using resources = new AsyncDisposableStack();
  const { user, config } = resources.use(await database.login());
  const password = `Reader;{${randomUUID()}}`;
  await admin.query(
    `ALTER LOGIN [${user}] WITH PASSWORD = '${password}'; ALTER ROLE db_datareader ADD MEMBER [${user}]; ${setup.replaceAll('{user}', `[${user}]`)}`,
    {},
  );
  const owned = resources.move();
  return {
    user: `[${user}]`,
    login: passwordLogin({ ...config, password }),
    [Symbol.asyncDispose]: () => owned.disposeAsync(),
  };
}

// A transaction that ran text and holds its locks until its disposal, which
// commits it.
async function holding(dataSource: MssqlDataSource, text: string) {
  const ran: PromiseWithResolvers<void> = Promise.withResolvers();
  const release: PromiseWithResolvers<void> = Promise.withResolvers();
  const transaction = dataSource.transaction(async (open) => {
    await open.query(text, {});
    ran.resolve();
    await release.promise;
  });
  await Promise.race([ran.promise, transaction]);
  return {
    [Symbol.asyncDispose]: async () => {
      release.resolve();
      await transaction;
    },
  };
}

// Every row a read yields, each as its primary key values.
async function keys(
  rows: AsyncIterable<{ readonly position: readonly string[] }>,
) {
  return Array.fromAsync(rows, (row) => [...row.position]);
}

function table(
  tables: readonly SqlServerTable[],
  name: string,
): SqlServerTable {
  const found = tables.find(
    (table) => `${table.schema}.${table.name}` === name,
  );
  assert.ok(found, `discovery lists ${name}`);
  return found;
}

async function changes(
  session: SqlServerSession,
  of: SqlServerTable,
  since: ChangePosition,
) {
  await using set = await session.changes(of, since, reading);
  const read: SqlServerChange[] = await Array.fromAsync(set);
  return { position: set.position, read };
}

test('a server that cannot be reached is not reachable, and a login it refuses fails its authentication, neither naming the password', async () => {
  await using scratch = await sqlServer.database();
  const unreachable = new SqlServerDatabase({
    server: 'localhost',
    port: 1,
    database: 'shop',
    signIn: { kind: 'password', user: 'sa', password: 'never-printed' },
  });
  const refusing = new SqlServerDatabase(
    passwordLogin({
      ...scratch.config,
      user: `nobody_${randomUUID().slice(0, 8)}`,
      password: 'never-printed',
    }),
  );

  const down = await unreachable.open().then(
    () => assert.fail('nothing listens on port 1'),
    (error: unknown) => error,
  );
  const refused = await refusing.open().then(
    () => assert.fail('no such login'),
    (error: unknown) => error,
  );

  assert.ok(down instanceof SqlServerDatabaseNotReachableError, String(down));
  assert.ok(
    refused instanceof SqlServerAuthenticationFailedError,
    String(refused),
  );
  for (const error of [down, refused]) {
    // The driver's error, kept as the cause, prints with it.
    assert.ok(Error.isError(error.cause));
    assert.doesNotMatch(inspect(error, { depth: Infinity }), /never-printed/);
  }
});

test('an address gives the server a password that holds a semicolon and braces whole, and trusts a self-signed certificate only when it says so', async () => {
  await using scratch = await sqlServer.database();
  await using clients = new AsyncDisposableStack();
  const admin = clients.use(
    new MssqlDataSource({ connectionString: scratch.connectionString }),
  );
  await using reader = await readOnlyLogin(scratch, admin, '');
  const { server, port, database, signIn } = reader.login;

  const untrusted = await new SqlServerDatabase({
    server,
    port,
    database,
    signIn,
  })
    .open()
    .then(
      () => assert.fail('nothing signed the certificate of the server'),
      (error: unknown) => error,
    );

  await using session = await new SqlServerDatabase(reader.login).open();
  assert.deepEqual(await session.tables(), []);
  assert.ok(
    untrusted instanceof SqlServerDatabaseNotReachableError,
    String(untrusted),
  );
});

// A server with no Microsoft Entra ID refuses the login before the driver asks
// for a token. The driver reads getToken only for a sign-in by credential, so
// that read tells which sign-in it got.
test('a credential reaches the driver as the sign-in, and a server without Microsoft Entra ID refuses it', async () => {
  await using scratch = await sqlServer.database();
  const { server, port, database } = scratch.config;
  const looks: string[] = [];
  const credential = {
    get getToken() {
      looks.push('getToken');
      return async () => null;
    },
  };
  const signsIn = new SqlServerDatabase({
    server,
    port,
    database,
    signIn: { kind: 'credential', credential },
    trustServerCertificate: true,
  });

  const refused = await signsIn.open().then(
    () => assert.fail('the server has no Microsoft Entra ID'),
    (error: unknown) => error,
  );

  assert.ok(
    refused instanceof SqlServerAuthenticationFailedError,
    String(refused),
  );
  assert.ok(looks.length > 0, 'the driver looks for getToken');
});

test('discovery shows only what the login may read, and a read refused later names the permission it needs', async () => {
  await using scratch = await sqlServer.database();
  await using clients = new AsyncDisposableStack();
  const admin = clients.use(
    new MssqlDataSource({ connectionString: scratch.connectionString }),
  );
  await admin.query(
    `
    ALTER DATABASE CURRENT SET CHANGE_TRACKING = ON;
    CREATE TABLE dbo.orders (id int PRIMARY KEY, total decimal(9, 2));
    ALTER TABLE dbo.orders ENABLE CHANGE_TRACKING;
    CREATE TABLE dbo.people (id int, region char(2), secret nvarchar(10), name nvarchar(10), CONSTRAINT people_key PRIMARY KEY (id, region));
    INSERT dbo.orders VALUES (1, 9.50);
    INSERT dbo.people VALUES (1, 'EU', N's', N'Ada');`,
    {},
  );
  await using reader = await readOnlyLogin(
    scratch,
    admin,
    'DENY SELECT ON dbo.people (region) TO {user};',
  );
  const database = new SqlServerDatabase(reader.login);
  {
    await using session = await database.open();
    const tables = await session.tables();
    const orders = table(tables, 'dbo.orders');
    const people = table(tables, 'dbo.people');

    // Tracked, but the login lacks VIEW CHANGE TRACKING.
    assert.equal(orders.changeTracking, 'denied');
    await assert.rejects(
      changes(session, orders, { version: '0', generation: '' }),
      (error: unknown) =>
        error instanceof SqlServerPermissionDeniedError &&
        /VIEW CHANGE TRACKING permission was denied on the object 'orders'/.test(
          error.message,
        ),
    );
    // A key the login cannot read in full identifies nothing.
    assert.deepEqual(
      people.columns.map(({ name }) => name),
      ['id', 'secret', 'name'],
    );
    assert.deepEqual(people.unreadable, ['region']);
    assert.deepEqual(people.primaryKey, []);

    // Grants revoked after discovery.
    await admin.query(
      `DENY SELECT ON dbo.people (secret) TO ${reader.user}; DENY SELECT ON dbo.orders TO ${reader.user};`,
      {},
    );
    await assert.rejects(
      keys(session.rows(people, reading)),
      (error: unknown) =>
        error instanceof SqlServerPermissionDeniedError &&
        /The SELECT permission was denied on the column 'secret' of the object 'people'/.test(
          error.message,
        ),
    );
    await assert.rejects(
      keys(session.rows(orders, reading)),
      (error: unknown) =>
        error instanceof SqlServerPermissionDeniedError &&
        /The SELECT permission was denied on the object 'orders'/.test(
          error.message,
        ),
    );
  }
  await admin.query(
    `REVOKE SELECT ON dbo.orders FROM ${reader.user}; GRANT VIEW CHANGE TRACKING ON dbo.orders TO ${reader.user};`,
    {},
  );
  await using session = await database.open();

  assert.equal(
    table(await session.tables(), 'dbo.orders').changeTracking,
    'readable',
  );
});

// Every key page by page, each page read after the last key of the one before.
// A page that reads a key again, as one that restarts or stands still does,
// fails here naming that key rather than paging until the test times out.
async function pagedBy(
  session: SqlServerSession,
  of: SqlServerTable,
  size: number,
) {
  const read: string[][] = [];
  const seen = new Set<string>();
  let after: readonly string[] | null = null;
  for (;;) {
    const page = await keys(session.page(of, after, size, reading));
    for (const key of page) {
      const text = JSON.stringify(key);
      assert.ok(!seen.has(text), `${of.quoted} paged ${text} twice`);
      seen.add(text);
    }
    read.push(...page);
    if (page.length < size) return read;
    after = page.at(-1) ?? null;
  }
}

// A change as plain values, so a set of them compares regardless of order.
function described(change: SqlServerChange): string {
  return change.type === 'upsert'
    ? `upsert ${JSON.stringify(change.row.values)}`
    : `delete ${JSON.stringify(change.key)}`;
}

test('a Change Tracking version the history no longer covers, after a truncate or ahead of the database, is refused as expired', async (t) => {
  await using scratch = await sqlServer.database();
  await using clients = new AsyncDisposableStack();
  const admin = clients.use(
    new MssqlDataSource({ connectionString: scratch.connectionString }),
  );
  await admin.query(
    `
    ALTER DATABASE CURRENT SET CHANGE_TRACKING = ON;
    CREATE TABLE dbo.items (id int PRIMARY KEY, v int);
    ALTER TABLE dbo.items ENABLE CHANGE_TRACKING;
    INSERT dbo.items VALUES (1, 1);`,
    {},
  );
  await using reader = await readOnlyLogin(
    scratch,
    admin,
    'GRANT VIEW CHANGE TRACKING ON dbo.items TO {user};',
  );
  await using session = await new SqlServerDatabase(reader.login).open();
  const items = table(await session.tables(), 'dbo.items');
  const synced = await session.changeTrackingPosition(items);
  await admin.query('UPDATE dbo.items SET v = 2;', {});
  const { position } = await changes(session, items, synced);

  // Nothing changed in between, so the truncate leaves the minimum valid
  // version where the last read stopped: only the generation shows it.
  await admin.query('TRUNCATE TABLE dbo.items;', {});

  await assert.rejects(
    changes(session, items, position),
    ChangeHistoryExpiredError,
  );
  const truncated = await session.changeTrackingPosition(items);
  await assert.rejects(
    changes(session, items, {
      ...truncated,
      version: String(BigInt(truncated.version) + 1n),
    }),
    ChangeHistoryExpiredError,
  );
  const [tracking] = await admin.query(
    "SELECT CONVERT(varchar(30), create_date, 126) AS began FROM sys.internal_tables WHERE parent_object_id = OBJECT_ID(N'dbo.items')",
    {},
  );
  // Rows changed while tracking was off leave no history at all.
  await admin.query(
    'ALTER TABLE dbo.items DISABLE CHANGE_TRACKING; INSERT dbo.items VALUES (3, 3);',
    {},
  );
  // The new tracking begins at a later time of the server than the old one.
  await waitFor(
    async () => {
      const [clock] = await admin.query(
        'SELECT IIF(GETDATE() > CONVERT(datetime, @began, 126), 1, 0) AS later',
        { began: String(tracking?.began) },
      );
      assert.equal(clock?.later, 1);
    },
    { signal: t.signal },
  );
  await admin.query(
    `ALTER TABLE dbo.items ENABLE CHANGE_TRACKING; GRANT VIEW CHANGE TRACKING ON dbo.items TO ${reader.user};`,
    {},
  );
  await assert.rejects(
    changes(session, items, truncated),
    ChangeHistoryExpiredError,
  );
});

test('stopping a read or a change set partway frees its connection for later reads and for closing', async () => {
  await using scratch = await sqlServer.database();
  await using clients = new AsyncDisposableStack();
  {
    await using configuration = new AsyncDisposableStack();
    const master = configuration.use(
      new MssqlDataSource({
        connectionString: scratch.connectionString.replace(
          `Database=${scratch.database}`,
          'Database=master',
        ),
      }),
    );
    await master.query(
      `ALTER DATABASE [${scratch.database}] SET ALLOW_SNAPSHOT_ISOLATION ON;`,
      {},
    );
  }
  const admin = clients.use(
    new MssqlDataSource({ connectionString: scratch.connectionString }),
  );
  await admin.query(
    `
    ALTER DATABASE CURRENT SET CHANGE_TRACKING = ON;
    CREATE TABLE dbo.numbers (id int PRIMARY KEY);
    ALTER TABLE dbo.numbers ENABLE CHANGE_TRACKING;
    INSERT dbo.numbers VALUES (0);
    INSERT dbo.numbers SELECT TOP (20000) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) FROM sys.all_objects AS a CROSS JOIN sys.all_objects AS b;`,
    {},
  );
  await using reader = await readOnlyLogin(
    scratch,
    admin,
    'GRANT VIEW CHANGE TRACKING ON dbo.numbers TO {user};',
  );
  await using session = await new SqlServerDatabase(reader.login).open();
  const numbers = table(await session.tables(), 'dbo.numbers');

  // More abandoned reads, and abandoned snapshots, than the session holds
  // connections.
  for (let read = 0; read < 6; read += 1) {
    const rows = session.rows(numbers, reading);
    await rows.next();
    await rows.return(undefined);
    // From the first insert, before the 20000 inserts, so the set is still
    // streaming. Version 0, where the tracking began, has expired.
    await using set = await session.changes(
      numbers,
      {
        ...(await session.changeTrackingPosition(numbers)),
        version: '1',
      },
      reading,
    );
    await set[Symbol.asyncIterator]().next();
  }

  assert.deepEqual(await keys(session.page(numbers, ['19998'], 10, reading)), [
    ['19999'],
    ['20000'],
  ]);
});

void test.each([false, true], (snapshot) =>
  test(`changes report each changed key once, as its row now or as a deletion${snapshot ? ', from one snapshot' : ''}`, async () => {
    await using scratch = await sqlServer.database();
    await using clients = new AsyncDisposableStack();
    // The shared server's databases allow snapshot isolation (ADR 0052 of
    // @zukhruf/testing), so each case sets it.
    {
      await using configuration = new AsyncDisposableStack();
      const master = configuration.use(
        new MssqlDataSource({
          connectionString: scratch.connectionString.replace(
            `Database=${scratch.database}`,
            'Database=master',
          ),
        }),
      );
      await master.query(
        `ALTER DATABASE [${scratch.database}] SET ALLOW_SNAPSHOT_ISOLATION ${snapshot ? 'ON' : 'OFF'};`,
        {},
      );
    }
    const admin = clients.use(
      new MssqlDataSource({ connectionString: scratch.connectionString }),
    );
    await admin.query(
      `
      ALTER DATABASE CURRENT SET CHANGE_TRACKING = ON;
      CREATE TABLE dbo.lines (orderId int, line int, amount decimal(9, 2), placed datetimeoffset(7), CONSTRAINT lines_key PRIMARY KEY (orderId, line));
      ALTER TABLE dbo.lines ENABLE CHANGE_TRACKING;
      INSERT dbo.lines VALUES (1, 1, 1.00, '2025-01-02T03:04:05.1234567+05:30'), (1, 2, 2.00, NULL), (2, 1, 3.00, NULL);`,
      {},
    );
    await using reader = await readOnlyLogin(
      scratch,
      admin,
      'GRANT VIEW CHANGE TRACKING ON dbo.lines TO {user};',
    );
    await using session = await new SqlServerDatabase(reader.login).open();
    const lines = table(await session.tables(), 'dbo.lines');
    const synced = await session.changeTrackingPosition(lines);
    await admin.query(
      `
      UPDATE dbo.lines SET amount = 11.00 WHERE orderId = 1 AND line = 1;
      DELETE dbo.lines WHERE orderId = 1 AND line = 2;
      INSERT dbo.lines VALUES (3, 1, 4.00, NULL);
      UPDATE dbo.lines SET amount = 5.00 WHERE orderId = 3;
      DELETE dbo.lines WHERE orderId = 2;
      INSERT dbo.lines VALUES (2, 1, 6.00, NULL);`,
      {},
    );

    await using set = await session.changes(lines, synced, reading);
    // Written after the change set took its version but before it reads: a
    // snapshot does not see it; without one it is read now and again later.
    await admin.query('INSERT dbo.lines VALUES (4, 1, 7.00, NULL);', {});
    const read: SqlServerChange[] = await Array.fromAsync(set);

    assert.ok(BigInt(set.position.version) > BigInt(synced.version));
    assert.equal(set.position.generation, synced.generation);
    assert.deepEqual(read.map(described).sort(), [
      'delete [1,2]',
      `upsert ${JSON.stringify([1, 1, '11.00', new OffsetTimestamp('2025-01-01T21:34:05.1234567Z', 330)])}`,
      'upsert [2,1,"6.00",null]',
      'upsert [3,1,"5.00",null]',
      ...(snapshot ? [] : ['upsert [4,1,"7.00",null]']),
    ]);
    assert.deepEqual(
      (await changes(session, lines, set.position)).read.map(described),
      ['upsert [4,1,"7.00",null]'],
    );
  }),
);

test('rowversion reads stop below the oldest open write, so a row still being written is read once it commits, and pages resume after the last version', async () => {
  await using scratch = await sqlServer.database();
  await using clients = new AsyncDisposableStack();
  {
    await using configuration = new AsyncDisposableStack();
    const master = configuration.use(
      new MssqlDataSource({
        connectionString: scratch.connectionString.replace(
          `Database=${scratch.database}`,
          'Database=master',
        ),
      }),
    );
    await master.query(
      `ALTER DATABASE [${scratch.database}] SET READ_COMMITTED_SNAPSHOT ON;`,
      {},
    );
  }
  const admin = clients.use(
    new MssqlDataSource({ connectionString: scratch.connectionString }),
  );
  await admin.query(
    `
    CREATE TABLE dbo.events (id int PRIMARY KEY, stamp rowversion);
    INSERT dbo.events (id) VALUES (1), (2), (3);`,
    {},
  );
  await using reader = await readOnlyLogin(scratch, admin, '');
  await using session = await new SqlServerDatabase(reader.login).open();
  const events = table(await session.tables(), 'dbo.events');
  const stamp = events.rowversion;
  assert.ok(stamp);
  const read = async (above: string, below: string) => {
    const ids: unknown[] = [];
    let last = above;
    for (;;) {
      let count = 0;
      for await (const row of session.rowversions(
        events,
        last,
        below,
        1,
        reading,
      )) {
        const previous = last;
        const version = row.value(stamp);
        last =
          typeof version === 'string'
            ? version
            : assert.fail(`the version is ${inspect(version)}, no string`);
        // A page that does not resume above the last version never ends.
        assert.ok(
          BigInt(last) > BigInt(previous),
          `version ${last} is not above ${previous}`,
        );
        ids.push(row.values[0]);
        count += 1;
      }
      if (count === 0) return { ids, last };
    }
  };
  const writer = clients.use(
    new MssqlDataSource({ connectionString: scratch.connectionString }),
  );
  let last = '';
  // A failed assertion rolls the write back, which would otherwise hold the
  // database until the test times out.
  await writer.transaction(async (open) => {
    await open.query('INSERT dbo.events (id) VALUES (4)', {});
    // Committed after 4 began, so its rowversion is above 4's.
    await admin.query('INSERT dbo.events (id) VALUES (5);', {});

    const first = await read('0', await session.minActiveRowversion());

    assert.deepEqual(first.ids, [1, 2, 3]);
    last = first.last;
  });
  const second = await read(last, await session.minActiveRowversion());
  assert.deepEqual(second.ids, [4, 5]);
});

test('the database version moves when a rowversion or a tracked table changes, and has no Change Tracking part while tracking is off', async () => {
  await using scratch = await sqlServer.database();
  await using clients = new AsyncDisposableStack();
  const admin = clients.use(
    new MssqlDataSource({ connectionString: scratch.connectionString }),
  );
  await admin.query(
    'CREATE TABLE dbo.stamped (id int PRIMARY KEY, note int, stamp rowversion);',
    {},
  );
  await using reader = await readOnlyLogin(scratch, admin, '');
  await using session = await new SqlServerDatabase(reader.login).open();
  const untracked = await session.version();
  assert.equal(untracked.changeTracking, null);

  await admin.query('INSERT dbo.stamped (id, note) VALUES (1, 1);', {});
  const inserted = await session.version();
  assert.ok(BigInt(inserted.rowversion) > BigInt(untracked.rowversion));
  await admin.query(
    'ALTER DATABASE CURRENT SET CHANGE_TRACKING = ON; ALTER TABLE dbo.stamped ENABLE CHANGE_TRACKING;',
    {},
  );
  const tracked = await session.version();
  assert.notEqual(tracked.changeTracking, null);

  await admin.query('UPDATE dbo.stamped SET note = 2;', {});

  const updated = await session.version();
  assert.notEqual(updated.changeTracking, null);
  assert.ok(
    BigInt(String(updated.changeTracking)) >
      BigInt(String(tracked.changeTracking)),
  );
  assert.ok(BigInt(updated.rowversion) > BigInt(tracked.rowversion));
});

void test.each(['statistics', 'rowCounts', 'lastWrites'] as const, (read) =>
  test(`${read}, a query of the values of every table, that waits for a lock longer than its lock timeout fails with SqlServerLockTimeoutError, and the same query with no lock timeout waits as long as the lock is held`, async (t) => {
    await using scratch = await sqlServer.database();
    await using clients = new AsyncDisposableStack();
    const admin = clients.use(
      new MssqlDataSource({ connectionString: scratch.connectionString }),
    );
    await admin.query(
      'CREATE TABLE dbo.other (id int PRIMARY KEY); INSERT dbo.other VALUES (1);',
      {},
    );
    // A server permission, so it is granted in master.
    await using reader = await readOnlyLogin(
      scratch,
      admin,
      "EXEC master.sys.sp_executesql N'GRANT VIEW SERVER STATE TO {user}';",
    );
    // The open reads on one connection, and each query after it borrows that
    // same idle connection again.
    await using session = await new SqlServerDatabase(reader.login).open();

    await using blocker = await holding(admin, 'TRUNCATE TABLE dbo.other;');
    const started = performance.now();
    const refused = await session[read]({ lockTimeout: 500 }).catch(
      (error: unknown) => error,
    );
    const refusedAfter = performance.now() - started;
    let settled = false;
    const waiting = session[read]()
      .catch((error: unknown) => error)
      .finally(() => {
        settled = true;
      });
    // The server tells how long the read has waited: longer than the lock
    // timeout that ended the read before it.
    await waitFor(
      async () => {
        if (settled) return;
        const [blocked] = await admin.query(
          'SELECT MAX(wait_time) AS waited FROM sys.dm_exec_requests WHERE blocking_session_id <> 0 AND database_id = DB_ID()',
          {},
        );
        assert.ok(
          Number(blocked?.waited) >= 1000,
          `${read} has waited ${String(blocked?.waited)} ms`,
        );
      },
      { signal: t.signal },
    );
    const settledWhileHeld = settled;
    await blocker[Symbol.asyncDispose]();

    assert.ok(refused instanceof SqlServerLockTimeoutError, inspect(refused));
    assert.ok(
      refusedAfter >= 500,
      `${read} was refused after ${refusedAfter} ms`,
    );
    assert.equal(settledWhileHeld, false);
    const values = await waiting;
    assert.ok(values instanceof Map, inspect(values));
    assert.ok(values.has('[dbo].[other]'));
  }),
);

test('a session that reads 35 seconds after its last read, longer than a watch waits between checks, reads on the server session that it logged in to first', async (t) => {
  await using scratch = await sqlServer.database();
  await using clients = new AsyncDisposableStack();
  const admin = clients.use(
    new MssqlDataSource({ connectionString: scratch.connectionString }),
  );
  await using reader = await readOnlyLogin(scratch, admin, '');
  const loggedIn = async () =>
    (
      await admin.query(
        `SELECT CONCAT(session_id, ' ', CONVERT(varchar(27), login_time, 126)) AS session FROM sys.dm_exec_sessions WHERE QUOTENAME(login_name) = '${reader.user}' ORDER BY session`,
        {},
      )
    ).map(({ session }) => session);
  await using session = await new SqlServerDatabase(reader.login).open();
  await session.version();
  const first = await loggedIn();

  // The server tells how long the session has been idle, on its own clock.
  await waitFor(
    async () => {
      const [idle] = await admin.query(
        `SELECT MIN(DATEDIFF(second, last_request_end_time, GETDATE())) AS seconds FROM sys.dm_exec_sessions WHERE QUOTENAME(login_name) = '${reader.user}'`,
        {},
      );
      // A session that ended is not in the list, and the test then fails below.
      if (idle?.seconds !== null) assert.ok(Number(idle?.seconds) >= 35);
    },
    { signal: t.signal, interval: 1000 },
  );
  await session.version();

  assert.equal(first.length, 1);
  assert.deepEqual(await loggedIn(), first);
});

test('two queries of a data source, one after the other, run on the server session that the first logged in to', async () => {
  await using scratch = await sqlServer.database();
  await using dataSource = new SqlServerDatabase(
    passwordLogin(scratch.config),
  ).dataSource();
  const serverSession = () =>
    dataSource.query(
      `SELECT CONCAT(session_id, ' ', CONVERT(varchar(27), login_time, 126)) AS session FROM sys.dm_exec_sessions WHERE session_id = @@SPID`,
      {},
    );

  const first = await serverSession();
  const second = await serverSession();

  assert.equal(first.length, 1);
  assert.deepEqual(second, first);
});

test('discovery lists user tables but not views, each with its key in key order, its rowversion, its Change Tracking and its descriptions', async () => {
  await using scratch = await sqlServer.database();
  await using clients = new AsyncDisposableStack();
  const admin = clients.use(
    new MssqlDataSource({ connectionString: scratch.connectionString }),
  );
  await admin.query(
    `
    ALTER DATABASE CURRENT SET CHANGE_TRACKING = ON;
    EXEC('CREATE SCHEMA sales');
    CREATE TABLE dbo.orders (region char(2), id int, stamp rowversion, note nvarchar(10), CONSTRAINT orders_key PRIMARY KEY (id, region));
    CREATE TABLE sales.items (id uniqueidentifier PRIMARY KEY, body xml);
    ALTER TABLE sales.items ENABLE CHANGE_TRACKING;
    CREATE TABLE dbo.log (message nvarchar(max));
    EXEC('CREATE VIEW dbo.recent AS SELECT id FROM dbo.orders');
    EXEC sp_addextendedproperty 'MS_Description', N'Orders as placed', 'SCHEMA', 'dbo', 'TABLE', 'orders';
    EXEC sp_addextendedproperty 'MS_Description', N'What the buyer wrote', 'SCHEMA', 'dbo', 'TABLE', 'orders', 'COLUMN', 'note';`,
    {},
  );
  await using reader = await readOnlyLogin(
    scratch,
    admin,
    'GRANT VIEW CHANGE TRACKING ON sales.items TO {user};',
  );
  await using session = await new SqlServerDatabase(reader.login).open();

  const tables = await session.tables();

  assert.deepEqual(
    tables.map(({ schema, name }) => `${schema}.${name}`),
    ['dbo.log', 'dbo.orders', 'sales.items'],
  );
  const orders = table(tables, 'dbo.orders');
  assert.deepEqual(
    orders.columns.map(({ name, type, nullable, description }) => [
      name,
      type,
      nullable,
      description,
    ]),
    [
      ['region', 'char(2)', false, null],
      ['id', 'int', false, null],
      ['stamp', 'timestamp', false, null],
      ['note', 'nvarchar(10)', true, 'What the buyer wrote'],
    ],
  );
  assert.equal(orders.description, 'Orders as placed');
  assert.deepEqual(
    orders.primaryKey.map(({ name }) => name),
    ['id', 'region'],
  );
  assert.equal(orders.rowversion?.name, 'stamp');
  assert.equal(orders.changeTracking, 'off');
  assert.equal(orders.pageable, true);
  const items = table(tables, 'sales.items');
  assert.equal(items.changeTracking, 'readable');
  assert.equal(items.rowversion, undefined);
  const log = table(tables, 'dbo.log');
  assert.deepEqual(log.primaryKey, []);
  assert.equal(log.pageable, false);
});

test('paging by two over every kind of key reads each row once, in the order the key sorts', async () => {
  await using scratch = await sqlServer.database();
  await using clients = new AsyncDisposableStack();
  const admin = clients.use(
    new MssqlDataSource({ connectionString: scratch.connectionString }),
  );
  // Each kind: its key columns, and its rows.
  const kinds: Record<string, [string, string]> = {
    words: [
      'a int, b varchar(10) COLLATE SQL_Latin1_General_CP1_CI_AS, PRIMARY KEY (a, b)',
      "(1, 'co-op'), (1, 'coop'), (1, 'co'), (1, 'cop'), (1, 'Coat'), (1, 'co-z'), (1, 'cob'), (2, '-a'), (2, 'a')",
    ],
    cased: [
      'k nvarchar(10) COLLATE Latin1_General_CS_AS PRIMARY KEY',
      "(N'a'), (N'A'), (N'b'), (N'B'), (N'ä'), (N'Ä'), (N'z')",
    ],
    padded: ['k char(5) PRIMARY KEY', "('a'), ('a b'), ('ab'), ('b'), ('')"],
    guids: [
      'k uniqueidentifier PRIMARY KEY',
      "('00000000-0000-0000-0000-000000000001'), ('01000000-0000-0000-0000-000000000000'), ('00000000-0000-0000-0100-000000000000'), ('00000000-0001-0000-0000-000000000000'), ('00000000-0000-0001-0000-000000000000'), ('FFFFFFFF-FFFF-FFFF-FFFF-FFFFFFFFFFFF')",
    ],
    precise: [
      'k datetime2(7) PRIMARY KEY',
      "('2025-01-02T03:04:05.0000001'), ('2025-01-02T03:04:05.0000002'), ('2025-01-02T03:04:05'), ('0001-01-01'), ('9999-12-31T23:59:59.9999999')",
    ],
    offsets: [
      'k datetimeoffset(7) PRIMARY KEY',
      "('2025-01-02T03:04:05+05:30'), ('2025-01-02T03:04:05-03:45'), ('2025-01-02T03:04:05.0000001+00:00'), ('2025-01-01T21:34:05.0000002+00:00'), ('2025-01-02T03:04:05+00:00')",
    ],
    amounts: [
      'k decimal(19, 4) PRIMARY KEY',
      '(-1.5), (-0.0001), (0), (0.0001), (10), (922337203685477.5807)',
    ],
    // Trailing zero bytes do not count, so 0x00, 0x0000 and 0x are one key.
    bytes: [
      'k varbinary(8) PRIMARY KEY',
      '(0x00), (0x0001), (0x01), (0xFF), (0x00FF), (0xFF01)',
    ],
    counts: [
      'k bigint PRIMARY KEY',
      '(-9223372036854775808), (-1), (0), (1), (9007199254740993), (9223372036854775807)',
    ],
    moments: [
      'd date, t time(7), PRIMARY KEY (d, t)',
      "('2025-01-01', '00:00:00'), ('2025-01-01', '23:59:59.9999999'), ('0001-01-01', '12:00:00.0000001'), ('2025-01-01', '12:00:00.0000001')",
    ],
    tree: [
      'k hierarchyid PRIMARY KEY',
      "('/'), ('/1/'), ('/1/1/'), ('/2/'), ('/1/2/'), ('/1.5/')",
    ],
    ratios: [
      'k float PRIMARY KEY',
      '(-1e308), (-0.1), (0), (0.1), (2.2250738585072014e-308), (1.7976931348623157e308)',
    ],
    flags: [
      'flag bit, n smallint, PRIMARY KEY (flag, n)',
      '(1, -1), (0, 5), (1, 0), (0, -32768)',
    ],
  };
  await admin.query(
    Object.entries(kinds)
      .map(
        ([name, [columns, rows]]) =>
          `CREATE TABLE dbo.[${name}] (${columns}); INSERT dbo.[${name}] VALUES ${rows};`,
      )
      .join('\n'),
    {},
  );
  await using reader = await readOnlyLogin(scratch, admin, '');
  await using session = await new SqlServerDatabase(reader.login).open();
  const tables = await session.tables();

  for (const name of Object.keys(kinds)) {
    const of = table(tables, `dbo.${name}`);
    // One page holds the table as ORDER BY sorts it, with no position to cast.
    const sorted = await keys(session.page(of, null, 1000, reading));
    const inserted = (kinds[name]?.[1].match(/\(/g) ?? []).length;
    assert.equal(sorted.length, inserted, name);

    assert.deepEqual(await pagedBy(session, of, 2), sorted, name);
    assert.equal(
      new Set(sorted.map((key) => JSON.stringify(key))).size,
      sorted.length,
      name,
    );
  }
});

test('every type reads back exactly, at its limits, as the text or number that keeps it whole', async () => {
  await using scratch = await sqlServer.database();
  await using clients = new AsyncDisposableStack();
  const admin = clients.use(
    new MssqlDataSource({ connectionString: scratch.connectionString }),
  );
  // A batch cannot use a type it creates.
  await admin.query('CREATE TYPE dbo.Phone FROM nvarchar(20) NULL;', {});
  await admin.query(
    `
    CREATE TABLE dbo.everything (
      id int PRIMARY KEY,
      tiny tinyint, small smallint, whole int, big bigint, flag bit,
      wide decimal(38, 10), round numeric(5, 0), cash money, petty smallmoney,
      approx float, single real,
      day date, stamp7 datetime2(7), stamp0 datetime2(0), stamp3 datetime2(3), legacy datetime, coarse smalldatetime,
      moment datetimeoffset(7), moment0 datetimeoffset(0),
      clock7 time(7), clock0 time(0), clock3 time(3),
      fixed char(5), fixedWide nchar(5), name nvarchar(max), latin varchar(20), old text, oldWide ntext,
      bytes binary(4), blob varbinary(max), picture image,
      guid uniqueidentifier, doc xml, node hierarchyid, place geography, shape geometry, anything sql_variant,
      version rowversion,
      phone dbo.Phone,
      email varchar(50) MASKED WITH (FUNCTION = 'email()') NULL);
    INSERT dbo.everything (id, tiny, small, whole, big, flag, wide, round, cash, petty, approx, single, day, stamp7, stamp0, stamp3, legacy, coarse, moment, moment0, clock7, clock0, clock3, fixed, fixedWide, name, latin, old, oldWide, bytes, blob, picture, guid, doc, node, place, shape, anything, phone, email) VALUES
      (1, 255, 32767, 2147483647, 9223372036854775807, 1,
       9999999999999999999999999999.9999999999, 99999, 922337203685477.5807, 214748.3647,
       1.7976931348623157e308, 3.4028234663852886e38,
       '9999-12-31', '9999-12-31T23:59:59.9999999', '9999-12-31T23:59:59', '9999-12-31T23:59:59.999', '9999-12-31T23:59:59.997', '2079-06-06T23:59:00',
       '9999-12-31T23:59:59.9999999+00:00', '2025-06-01T12:00:00+14:00',
       '23:59:59.9999999', '23:59:59', '23:59:59.999',
       'ab', N'é', N'😀 astral', 'café', 'text', N'ntext',
       0x00FF00FF, 0x0102, 0xFF,
       '6F9619FF-8B86-D011-B42D-00C04FC964FF', '<a b="1"/>', '/1/2/',
       geography::STGeomFromText('POINT(-122.349 47.651 10 3)', 4326), geometry::STGeomFromText('LINESTRING(0 0, 1 1)', 0),
       CAST(1.50 AS decimal(5, 2)), N'555-0100', 'someone@example.com'),
      (2, 0, -32768, -2147483648, -9223372036854775808, 0,
       -0.0000000001, -99999, -922337203685477.5808, -214748.3648,
       2.2250738585072014e-308, 1.1754943508222875e-38,
       '0001-01-01', '0001-01-01T00:00:00', '0001-01-01T00:00:00', '2025-01-02T03:04:05', '1753-01-01T00:00:00', '1900-01-01T00:00:00',
       '2025-01-02T03:04:05-14:00', '2025-01-02T03:04:05+05:30',
       '00:00:00', '00:00:00', '00:00:00',
       '', N'', N'', '', '', N'',
       0x00000000, 0x, 0x,
       '00000000-0000-0000-0000-000000000000', '', '/',
       geography::Point(0, 0, 4326), geometry::STGeomFromText('POINT(1 2 3)', 3857),
       CAST(CAST('2025-01-02T03:04:05.1234567' AS datetime2(7)) AS sql_variant), N'', NULL),
      (3, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL);`,
    {},
  );
  await using reader = await readOnlyLogin(scratch, admin, '');
  await using session = await new SqlServerDatabase(reader.login).open();
  const everything = table(await session.tables(), 'dbo.everything');

  const rows: unknown[][] = await Array.fromAsync(
    session.page(everything, null, 10, reading),
    (row) => [...row.values],
  );

  const version = everything.columns.findIndex(
    ({ name }) => name === 'version',
  );
  for (const row of rows)
    assert.match(String(row.splice(version, 1)[0]), /^\d+$/);
  assert.deepEqual(rows, [
    [
      1,
      255,
      32767,
      2147483647,
      '9223372036854775807',
      true,
      '9999999999999999999999999999.9999999999',
      '99999',
      '922337203685477.5807',
      '214748.3647',
      1.7976931348623157e308,
      3.4028234663852886e38,
      '9999-12-31',
      '9999-12-31T23:59:59.9999999',
      '9999-12-31T23:59:59',
      '9999-12-31T23:59:59.999',
      '9999-12-31T23:59:59.997',
      '2079-06-06T23:59:00',
      new OffsetTimestamp('9999-12-31T23:59:59.9999999Z', 0),
      new OffsetTimestamp('2025-05-31T22:00:00Z', 840),
      '23:59:59.9999999',
      '23:59:59',
      '23:59:59.999',
      'ab   ',
      'é    ',
      '😀 astral',
      'café',
      'text',
      'ntext',
      'AP8A/w==',
      'AQI=',
      '/w==',
      '6F9619FF-8B86-D011-B42D-00C04FC964FF',
      '<a b="1"/>',
      '/1/2/',
      'SRID=4326;POINT (-122.349 47.651 10 3)',
      'SRID=0;LINESTRING (0 0, 1 1)',
      new VariantValue('1.50', 'decimal'),
      '555-0100',
      'sXXX@XXXX.com',
    ],
    [
      2,
      0,
      -32768,
      -2147483648,
      '-9223372036854775808',
      false,
      '-0.0000000001',
      '-99999',
      '-922337203685477.5808',
      '-214748.3648',
      2.2250738585072014e-308,
      1.1754943508222875e-38,
      '0001-01-01',
      '0001-01-01T00:00:00.0000000',
      '0001-01-01T00:00:00',
      '2025-01-02T03:04:05.000',
      '1753-01-01T00:00:00.000',
      '1900-01-01T00:00:00',
      new OffsetTimestamp('2025-01-02T17:04:05.0000000Z', -840),
      new OffsetTimestamp('2025-01-01T21:34:05Z', 330),
      '00:00:00.0000000',
      '00:00:00',
      '00:00:00.000',
      '     ',
      '     ',
      '',
      '',
      '',
      '',
      'AAAAAA==',
      '',
      '',
      '00000000-0000-0000-0000-000000000000',
      '',
      '/',
      'SRID=4326;POINT (0 0)',
      'SRID=3857;POINT (1 2 3)',
      new VariantValue('2025-01-02T03:04:05.1234567', 'datetime2'),
      '',
      null,
    ],
    [3, ...Array.from({ length: 39 }, () => null)],
  ]);
  const column = (name: string) =>
    everything.columns.find((column) => column.name === name);
  assert.equal(column('phone')?.type, 'nvarchar(20)');
  assert.equal(column('email')?.masked, true);
  assert.equal(column('name')?.masked, false);
});

test('a database that is offline fails its login as no refused login, and a wrong password on it fails its authentication', async () => {
  await using scratch = await sqlServer.database();
  await using clients = new AsyncDisposableStack();
  const admin = clients.use(
    new MssqlDataSource({
      connectionString: scratch.connectionString.replace(
        `Database=${scratch.database}`,
        'Database=master',
      ),
    }),
  );
  await admin.query(
    `ALTER DATABASE [${scratch.database}] SET OFFLINE WITH ROLLBACK IMMEDIATE`,
    {},
  );
  try {
    const offline = await new SqlServerDatabase(passwordLogin(scratch.config))
      .open()
      .then(
        () => assert.fail('the database is offline'),
        (error: unknown) => error,
      );
    const refused = await new SqlServerDatabase(
      passwordLogin({ ...scratch.config, password: 'wrong-one' }),
    )
      .open()
      .then(
        () => assert.fail('the password is wrong'),
        (error: unknown) => error,
      );

    // The server's first message names the database, not the login.
    assert.ok(offline instanceof SqlServerError, String(offline));
    assert.ok(
      !(offline instanceof SqlServerAuthenticationFailedError),
      String(offline),
    );
    assert.ok(
      refused instanceof SqlServerAuthenticationFailedError,
      String(refused),
    );
  } finally {
    await admin.query(`ALTER DATABASE [${scratch.database}] SET ONLINE`, {});
  }
});

test('a connection lost in the middle of a read is closed', async () => {
  await using scratch = await sqlServer.database();
  await using clients = new AsyncDisposableStack();
  {
    await using configuration = new AsyncDisposableStack();
    const master = configuration.use(
      new MssqlDataSource({
        connectionString: scratch.connectionString.replace(
          `Database=${scratch.database}`,
          'Database=master',
        ),
      }),
    );
    // A read under READ_COMMITTED_SNAPSHOT, which the databases of
    // @zukhruf/testing turn on (its ADR 0052), reads the last committed
    // version of a locked row and does not wait for the lock below.
    await master.query(
      `ALTER DATABASE [${scratch.database}] SET READ_COMMITTED_SNAPSHOT OFF;`,
      {},
    );
  }
  const admin = clients.use(
    new MssqlDataSource({ connectionString: scratch.connectionString }),
  );
  await admin.query(
    `
    CREATE TABLE dbo.bookings (id int PRIMARY KEY, note nvarchar(100) NOT NULL);
    INSERT dbo.bookings
      SELECT TOP (1000) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)), REPLICATE(N'x', 100)
      FROM sys.all_objects AS a CROSS JOIN sys.all_objects AS b;`,
    {},
  );
  await using reader = await readOnlyLogin(scratch, admin, '');
  await using session = await new SqlServerDatabase(reader.login).open();
  const [bookings] = (await session.tables()).filter(
    ({ name }) => name === 'bookings',
  );
  assert.ok(bookings);
  // The read waits on the lock of the last row, so the server is still
  // running it when the connection is killed. Without it, a whole result
  // fits in the buffers between server and client, such as those of an SSH
  // forward to a remote engine, and the server has ended the statement
  // before the first row reaches the read. The rows before the lock fill
  // more than one network packet, so the first of them reaches the read.
  clients.use(
    await holding(
      admin,
      `UPDATE dbo.bookings SET note = N'y' WHERE id = 1000;`,
    ),
  );

  let killed = false;
  const lost = await (async () => {
    for await (const _ of session.rows(bookings, reading)) {
      if (killed) continue;
      killed = true;
      const sessions = await admin.query(
        `SELECT session_id AS id FROM sys.dm_exec_sessions WHERE QUOTENAME(login_name) = '${reader.user}'`,
        {},
      );
      for (const { id } of sessions)
        await admin.query(`KILL ${Number(id)}`, {});
    }
    return assert.fail('the read should end when its connection is lost');
  })().catch((error: unknown) => error);

  assert.ok(lost instanceof SqlServerConnectionClosedError, inspect(lost));
});

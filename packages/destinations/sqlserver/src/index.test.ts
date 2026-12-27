import assert from 'node:assert/strict';
import { inspect } from 'node:util';

import { Latch, SemaphoreSlim } from '@zukhruf/async';
import { CheckpointFencedError } from '@zukhruf/checkpoint';
import { test } from '@zukhruf/parameterized-test';
import { SchemaDriftError } from '@zukhruf/schema-drift';
import { SqlServerDeclaration } from '@zukhruf/schema-drift/sqlserver';
import type { SqlServerQueryable } from '@zukhruf/sql/sqlserver';
import { waitFor } from '@zukhruf/testing/async';
import { SqlServer } from '@zukhruf/testing/sqlserver';

import {
  Catalog,
  type ChangeSignal,
  Connection,
  Copy,
  CopyConfiguration,
  Gauge,
  IterableSource,
  Pipeline,
  PipelineError,
  Source,
  type SourceMessage,
  Stream,
  TargetOwnedError,
  type Upstream,
} from '@eltjs/elt';
import { SqlServerDatabase } from '@eltjs/sdk-microsoft-sql-server';

import {
  SqlServerDestination,
  type SqlServerLogin,
  SqlServerSetupError,
  SqlServerSyncHistory,
  inWarehouse,
  warehouse as warehouseDeclaration,
  warehouseSchema,
} from './index.ts';
import { heldStep } from './testing/held-step.ts';
import { holding } from './testing/holding.ts';

// SQL Server 2025, the oldest engine that the destination loads.
const sqlServer = new SqlServer({
  environment: process.env,
});

const emulation = await SqlServer.emulation({ environment: process.env });

// A database of its own for one test, which keeps row versions for readers
// and has the warehouse, as a host sets it up for the destination, unless the
// test says it does not.
async function scratch({
  rowVersions = true,
  applied = rowVersions,
}: { rowVersions?: boolean; applied?: boolean } = {}) {
  const database = await sqlServer.database();
  const login: SqlServerLogin = {
    ...database.config,
    trustServerCertificate: true,
  };
  const admin = new SqlServerDatabase(login).dataSource();
  // @zukhruf/testing makes each database keep row versions (its ADR 0052),
  // so a test without them turns them off.
  await admin.query(
    rowVersions
      ? `ALTER DATABASE [${database.database}] SET ALLOW_SNAPSHOT_ISOLATION ON; ALTER DATABASE [${database.database}] SET READ_COMMITTED_SNAPSHOT ON WITH ROLLBACK IMMEDIATE`
      : `ALTER DATABASE [${database.database}] SET ALLOW_SNAPSHOT_ISOLATION OFF; ALTER DATABASE [${database.database}] SET READ_COMMITTED_SNAPSHOT OFF WITH ROLLBACK IMMEDIATE`,
    {},
  );
  // The warehouse, which a host applies before the first load.
  if (applied) await applyWarehouse(login);
  return {
    login,
    name: database.database,
    admin,
    async [Symbol.asyncDispose]() {
      await admin[Symbol.asyncDispose]();
      await database[Symbol.asyncDispose]();
    },
  };
}

// What a host runs before the first load and after each upgrade: it applies
// the warehouse of the destination on a session of its own.
async function applyWarehouse(login: SqlServerLogin): Promise<void> {
  await using host = new SqlServerDatabase(login).dataSource();
  await warehouseDeclaration.apply(host, { rows: 'keep' });
}

// The upstream of a test source, which the test fills before it reads.
class Filled extends Gauge<number> {
  protected async read(): Promise<number> {
    return 0;
  }
}

// An incremental source of notes: each read gives the notes after the saved
// state, then the state after the last of them.
class Notes extends Source {
  readonly identity: string = 'notes';
  readonly stream = new Stream({
    name: 'notes',
    jsonSchema: {
      type: 'object',
      description: 'A note.',
      properties: {
        n: { type: 'integer', description: 'The place of the note.' },
        text: { type: 'string', description: 'What the note says.' },
      },
      required: ['n', 'text'],
    },
    supportedSyncModes: ['incremental'],
    sourceDefinedCursor: true,
  });
  protected readonly catalog = new Catalog([this.stream]);
  held: { n: number; text: string }[] = [];
  readonly states: unknown[] = [];
  // What a read waits for after it reads its state, before its first note.
  waits = async () => {};

  override coverage() {
    return { description: 'test', selection: {} };
  }

  override async upstream(): Promise<Upstream> {
    return { kind: 'live' };
  }

  protected override async open() {
    return new AsyncDisposableStack();
  }

  override changeSignals(streams: readonly Stream[]): ChangeSignal[] {
    return [{ gauge: new Filled(), streams, interval: 1000, timeout: 1000 }];
  }

  protected override async *extract(
    configuration: CopyConfiguration,
    state: unknown,
  ): AsyncIterable<SourceMessage> {
    this.states.push(state);
    await this.waits();
    const after =
      state instanceof Object && 'after' in state ? Number(state.after) : 0;
    const read = this.held.filter(({ n }) => n > after);
    for (const note of read)
      yield { stream: configuration.stream.name, data: note };
    yield {
      type: 'STATE',
      stream: configuration.stream.name,
      state: { after: Math.max(after, ...read.map(({ n }) => n)) },
    };
  }
}

const pipeline = (login: SqlServerLogin, source: Notes) => {
  const warehouse = new SqlServerDestination({ login });
  return {
    warehouse,
    pipeline: new Pipeline({
      clock: globalThis,
      history: new SqlServerSyncHistory({ login }),
      connections: [
        new Connection({
          name: 'notes',
          source,
          destination: warehouse,
          steps: [
            new Copy(source.stream, warehouse.table('notes'), {
              id: 'notes:notes',
              syncMode: 'incremental',
              destinationSyncMode: 'append',
            }),
          ],
        }),
      ],
      admission: new SemaphoreSlim(1),
    }),
  };
};

test(
  'a pipeline appends each run of a stream to its reader view, resumes from its checkpoint, records each pass, and gives a position for each pass that committed',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const source = new Notes();
    const { warehouse, pipeline: run } = pipeline(database.login, source);

    source.held = [
      { n: 1, text: 'first' },
      { n: 2, text: 'second' },
    ];
    await run.run();
    const afterFirst = await warehouse.positions();
    source.held.push({ n: 3, text: 'third ü 😀' });
    await run.run();
    const afterSecond = await warehouse.positions();
    await run.run();
    const afterNothing = await warehouse.positions();

    assert.deepEqual(
      await database.admin.query(
        'SELECT n, text FROM marts.notes ORDER BY n',
        {},
      ),
      [
        { n: '1', text: 'first' },
        { n: '2', text: 'second' },
        { n: '3', text: 'third ü 😀' },
      ],
    );
    assert.deepEqual(
      await database.admin.query(
        'SELECT COUNT(DISTINCT loaded_at) AS loads FROM marts.notes',
        {},
      ),
      [{ loads: 2 }],
    );
    assert.deepEqual(source.states, [null, { after: 2 }, { after: 3 }]);
    assert.deepEqual(
      await database.admin.query(
        `SELECT a.status, c.target_table, c.written_count FROM marts.sync_attempts AS a JOIN marts.extraction_coverage AS c ON c.attempt_id = a.attempt_id ORDER BY a.attempt_id`,
        {},
      ),
      [
        { status: 'succeeded', target_table: 'notes', written_count: '2' },
        { status: 'succeeded', target_table: 'notes', written_count: '1' },
        { status: 'succeeded', target_table: 'notes', written_count: '0' },
      ],
    );
    if ('expired' in afterFirst) throw new Error(afterFirst.expired);
    assert.strictEqual(afterFirst.length, 1);
    if ('expired' in afterSecond) throw new Error(afterSecond.expired);
    assert.strictEqual(afterSecond.length, 2);
    assert.deepEqual(afterNothing, afterSecond);
    assert.deepEqual(await warehouse.positions(afterFirst[0]), [
      afterSecond[1],
    ]);
  },
);

test(
  'the position of a pass is the rowversion of its commit row in the epoch of the database, and the reader view shows no internal column',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const source = new Notes();
    const { warehouse, pipeline: run } = pipeline(database.login, source);
    source.held = [{ n: 1, text: 'only' }];

    await run.run();

    const [commit] = await database.admin.query(
      `SELECT CONVERT(nvarchar(20), CAST(c.number AS bigint)) AS number, e.epoch FROM _warehouse._elt_commits AS c CROSS JOIN _warehouse._elt_epoch AS e`,
      {},
    );
    assert.deepEqual(await warehouse.positions(), [
      `${String(commit?.epoch)}:${String(commit?.number)}`,
    ]);
    assert.deepEqual(
      (
        await database.admin.query(
          `SELECT name FROM sys.columns WHERE object_id = OBJECT_ID(N'marts.notes') ORDER BY column_id`,
          {},
        )
      ).map(({ name }) => name),
      ['n', 'text', 'loaded_at'],
    );
  },
);

test(
  'a transaction of the database that holds a rowversion keeps each later commit from being a position until it ends',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    await database.admin.query(
      'CREATE TABLE dbo.writes (id int IDENTITY PRIMARY KEY, version rowversion)',
      {},
    );
    const source = new Notes();
    const { warehouse, pipeline: run } = pipeline(database.login, source);
    source.held = [{ n: 1, text: 'after an open write' }];
    const write = await holding(
      database.admin,
      'INSERT INTO dbo.writes DEFAULT VALUES',
    );
    let held;
    try {
      await run.run();
      held = await warehouse.positions();
    } finally {
      await write[Symbol.asyncDispose]();
    }
    const settled = await warehouse.positions();

    assert.deepEqual(held, []);
    assert.ok(Array.isArray(settled));
    assert.strictEqual(settled.length, 1);
  },
);

test(
  'a run of more rows than one batch holds loads each row once',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const source = new Notes();
    const { pipeline: run } = pipeline(database.login, source);
    source.held = Array.from({ length: 2500 }, (_, index) => ({
      n: index + 1,
      text: `note ${index + 1}`,
    }));

    await run.run();

    assert.deepEqual(
      await database.admin.query(
        'SELECT COUNT(*) AS notes, COUNT(DISTINCT n) AS places, MIN(n) AS first, MAX(n) AS last FROM marts.notes',
        {},
      ),
      [{ notes: 2500, places: 2500, first: '1', last: '2500' }],
    );
  },
);

// A connection whose source has one note, which it copies into the table of
// its name.
function notesConnection(
  name: string,
  destination: SqlServerDestination,
  _login: SqlServerLogin,
) {
  const source = new Notes();
  source.held = [{ n: 1, text: `the note of ${name}` }];
  return {
    source,
    connection: new Connection({
      name,
      source,
      destination,
      steps: [
        new Copy(source.stream, destination.table(name), {
          id: `${name}:notes`,
          syncMode: 'incremental',
          destinationSyncMode: 'append',
        }),
      ],
    }),
  };
}

// Waits until count requests of the database wait for a lock, each in a
// batch or for a lock whose name has text, or until run ends first.
async function waitingIn(
  admin: SqlServerQueryable,
  text: string,
  run: Promise<unknown>,
  signal: AbortSignal,
  count = 1,
): Promise<void> {
  let ended = false;
  const settled = run.finally(() => {
    ended = true;
  });
  const waiting = async () => {
    if (ended) return;
    const [requests] = await admin.query(
      `SELECT COUNT(*) AS waiting FROM sys.dm_exec_requests AS r CROSS APPLY sys.dm_exec_sql_text(r.sql_handle) AS t
       WHERE r.blocking_session_id <> 0 AND r.database_id = DB_ID() AND CHARINDEX(@text, CONCAT(t.text, r.wait_resource)) > 0`,
      { text },
    );
    assert.ok(
      Number(requests?.waiting) >= count,
      `${String(requests?.waiting)} of ${count} requests wait for ${text}`,
    );
  };
  await Promise.race([waitFor(waiting, { signal, interval: 100 }), settled]);
}

test(
  'connections of one pipeline that open their loads in one database at the same time each load their notes, and none is chosen as a deadlock victim',
  { skip: emulation },
  async (t) => {
    await using database = await scratch();
    const { login } = database;
    const warehouse = new SqlServerDestination({ login });
    const history = new SqlServerSyncHistory({ login });
    const names = Array.from({ length: 4 }, (_, index) => `notes_${index}`);
    const connections = names.map(
      (name) => notesConnection(name, warehouse, login).connection,
    );
    const [first] = connections;
    assert.ok(first);
    await new Pipeline({
      clock: globalThis,
      history,
      connections: [first],
      admission: new SemaphoreSlim(1),
    }).run();
    // A session that writes the load of the first pass holds its row, so each
    // open of the next pass waits on that row after it inserts its own, until
    // all of them run at once (platform setup that no operation of the
    // destination gives).
    await using holderSource = new SqlServerDatabase(login).dataSource();
    const holder = await holding(
      holderSource,
      'UPDATE _warehouse._elt_loads SET closed_at = closed_at',
    );
    const running = new Pipeline({
      clock: globalThis,
      history,
      connections,
      admission: new SemaphoreSlim(connections.length),
    }).run();
    try {
      await waitingIn(
        database.admin,
        '_elt_loads',
        running,
        t.signal,
        names.length,
      );
    } finally {
      await holder[Symbol.asyncDispose]();
    }
    await running;

    const loaded = [];
    for (const name of names)
      loaded.push(
        ...(await database.admin.query(`SELECT text FROM marts.${name}`, {})),
      );
    assert.deepEqual(
      loaded,
      names.map((name) => ({ text: `the note of ${name}` })),
    );
  },
);

test(
  'connections whose commits apply the retention at the same time each load their notes, and none is chosen as a deadlock victim',
  { skip: emulation },
  async (t) => {
    await using database = await scratch();
    const { login, admin } = database;
    // With no retention, each commit expires each position before the end of
    // the last pass that ended.
    const warehouse = new SqlServerDestination({
      login,
      retention: Temporal.Duration.from({ seconds: 0 }),
    });
    const history = new SqlServerSyncHistory({ login });
    const copies = ['notes_0', 'notes_1'].map((name) =>
      notesConnection(name, warehouse, login),
    );
    const run = (...runs: typeof copies) =>
      new Pipeline({
        clock: globalThis,
        history,
        connections: runs.map(({ connection }) => connection),
        admission: new SemaphoreSlim(runs.length),
      }).run();
    const [first] = copies;
    assert.ok(first);
    await run(first);
    first.source.held.push({ n: 2, text: 'the second note of notes_0' });
    // Each source reads once both passes opened their loads.
    const opened = new Latch();
    const read = new Latch();
    let waiting = 0;
    for (const { source } of copies)
      source.waits = async () => {
        waiting += 1;
        if (waiting === copies.length) opened.open();
        await read.wait();
      };

    const running = run(...copies);
    await Promise.race([opened.wait(), running]);
    // A session holds the row of the numbering, so each commit waits for it at
    // its retention, until both commits wait there (platform setup that no
    // operation of the destination gives).
    await using holderSource = new SqlServerDatabase(login).dataSource();
    const holder = await holding(
      holderSource,
      'UPDATE _warehouse._elt_epoch SET min_valid = min_valid',
    );
    read.open();
    try {
      await waitingIn(admin, "N'retention'", running, t.signal, copies.length);
    } finally {
      await holder[Symbol.asyncDispose]();
    }
    await running;

    assert.deepEqual(
      [
        ...(await admin.query('SELECT text FROM marts.notes_0', {})),
        ...(await admin.query('SELECT text FROM marts.notes_1', {})),
      ],
      [
        { text: 'the note of notes_0' },
        { text: 'the second note of notes_0' },
        { text: 'the note of notes_1' },
      ],
    );
  },
);

test(
  'a commit that applies the retention while another connection opens its load commits, and neither is chosen as a deadlock victim',
  { skip: emulation },
  async (t) => {
    await using database = await scratch();
    const { login, admin } = database;
    // With no retention, each commit expires each position before the end of
    // the last pass that ended.
    const warehouse = new SqlServerDestination({
      login,
      retention: Temporal.Duration.from({ seconds: 0 }),
    });
    const history = new SqlServerSyncHistory({ login });
    const [retainer, opener] = ['notes_0', 'notes_1'].map((name) =>
      notesConnection(name, warehouse, login),
    );
    assert.ok(retainer);
    assert.ok(opener);
    const run = (copy: typeof retainer) =>
      new Pipeline({
        clock: globalThis,
        history,
        connections: [copy.connection],
        admission: new SemaphoreSlim(1),
      }).run();
    // After two passes, the first commit of a third expires each commit of the
    // first pass, so its retention deletes the load of the first pass.
    await run(retainer);
    retainer.source.held.push({ n: 2, text: 'the second note of notes_0' });
    await run(retainer);
    retainer.source.held.push({ n: 3, text: 'the third note of notes_0' });
    const opened = new Latch();
    const read = new Latch();
    retainer.source.waits = async () => {
      opened.open();
      await read.wait();
    };
    const retaining = run(retainer);
    await Promise.race([opened.wait(), retaining]);
    // One session holds the lock that each open of a load takes, and another
    // holds the load of the second pass, which the retention reads after the
    // load of the first pass, until the open has inserted its load and the
    // retention has deleted the load of the first pass (platform setup that no
    // operation of the destination gives).
    await using holders = new SqlServerDatabase(login).dataSource();
    const opens = await holding(
      holders,
      "DECLARE @result int; EXEC @result = sp_getapplock @Resource = N'elt:_warehouse._elt_loads', @LockMode = N'Exclusive', @LockOwner = N'Transaction';",
    );
    const second = await holding(
      holders,
      'UPDATE _warehouse._elt_loads SET closed_at = closed_at WHERE id = (SELECT MAX(id) FROM _warehouse._elt_loads WHERE closed_at IS NOT NULL)',
    );

    const opening = run(opener);
    try {
      await waitingIn(admin, 'elt:_warehouse._elt_loads', opening, t.signal);
      read.open();
      await waitingIn(admin, "N'retention'", retaining, t.signal);
      await opens[Symbol.asyncDispose]();
      await waitingIn(admin, 'INTO @load', opening, t.signal);
    } finally {
      await opens[Symbol.asyncDispose]();
      await second[Symbol.asyncDispose]();
    }
    await Promise.all([retaining, opening]);

    assert.deepEqual(
      [
        ...(await admin.query('SELECT text FROM marts.notes_0', {})),
        ...(await admin.query('SELECT text FROM marts.notes_1', {})),
      ],
      [
        { text: 'the note of notes_0' },
        { text: 'the second note of notes_0' },
        { text: 'the third note of notes_0' },
        { text: 'the note of notes_1' },
      ],
    );
  },
);

void test.each(
  [
    [
      'a table that exists',
      ['notes_0', 'notes_1'],
      "UPDATE _warehouse._elt_copies SET [relation] = [relation] WHERE [target] = N'raw_notes_0'",
    ],
    [
      'a new table with the name before its own',
      ['notes_1'],
      "INSERT INTO _warehouse._elt_copies ([target], [connection], [stream], [writer], [relation], [files]) VALUES (N'raw_notes_0', N'notes_0', N'notes', N'held', N'notes_0', N'[]')",
    ],
  ] as const,
  ([other, loaded, hold]) =>
    test(
      `a load into an existing table ends while the first commit of a load into ${other} is still open`,
      { skip: emulation },
      async (t) => {
        await using database = await scratch();
        const { login, admin } = database;
        const warehouse = new SqlServerDestination({ login });
        const history = new SqlServerSyncHistory({ login });
        const copies = {
          notes_0: notesConnection('notes_0', warehouse, login),
          notes_1: notesConnection('notes_1', warehouse, login),
        };
        const run = (name: keyof typeof copies) =>
          new Pipeline({
            clock: globalThis,
            history,
            connections: [copies[name].connection],
            admission: new SemaphoreSlim(1),
          }).run();
        for (const name of loaded) await run(name);
        copies.notes_1.source.held.push({ n: 2, text: 'more' });
        copies.notes_0.source.held.push({ n: 2, text: 'more' });
        // A session holds the record of the copy that the first commit of
        // notes_0 writes after the owner of its table, so that commit stays
        // open (platform setup that no operation of the destination gives).
        await using holders = new SqlServerDatabase(login).dataSource();
        const holder = await holding(holders, hold);
        const open = run('notes_0');
        let beside;
        let ended = false;
        let endedBeside;
        try {
          await waitingIn(admin, '_elt_copies', open, t.signal);
          beside = run('notes_1').then(() => {
            ended = true;
          });
          // Returns when notes_1 ends, or waits for the owner of a table.
          await waitingIn(admin, '_elt_writers', beside, t.signal);
          endedBeside = ended;
        } finally {
          await holder[Symbol.asyncDispose]();
          await Promise.all([open, beside]);
        }

        assert.strictEqual(endedBeside, true);
        assert.deepEqual(
          await admin.query('SELECT text FROM marts.notes_1 ORDER BY n', {}),
          [{ text: 'the note of notes_1' }, { text: 'more' }],
        );
      },
    ),
);

// A connection that copies its rows into the table notes with each run of a
// full refresh, which no checkpoint fences: a clear or another run of the
// copy meets its commit only at the locks of the destination.
const refreshing = (
  login: SqlServerLogin,
  { name, id = name, text }: { name: string; id?: string; text: string },
) => {
  const destination = new SqlServerDestination({ login });
  const source = new IterableSource({
    identity: name,
    streams: {
      notes: {
        description: 'Notes.',
        jsonSchema: {
          type: 'object',
          description: 'A note.',
          properties: {
            text: { type: 'string', description: 'What the note says.' },
          },
          required: ['text'],
        },
        primaryKey: ['text'],
        deletions: 'closed-world',
        snapshot: () => [{ text }],
      },
    },
  });
  return new Pipeline({
    clock: globalThis,
    history: new SqlServerSyncHistory({ login }),
    connections: [
      new Connection({
        name,
        source,
        destination,
        steps: [
          new Copy({ name: 'notes' }, destination.table('notes'), {
            id,
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite',
          }),
        ],
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
};

test(
  'a clear of a full refresh copy waits for its open first commit, and then empties what it wrote',
  { skip: emulation },
  async (t) => {
    await using database = await scratch();
    const { login, admin } = database;
    const copy = (text: string) => refreshing(login, { name: 'notes', text });
    await copy('first').run();
    // A session holds the record of the copy, which the first commit of the
    // next run takes after the owner of its table, so that commit stays open
    // (platform setup that no operation of the destination gives).
    await using holders = new SqlServerDatabase(login).dataSource();
    const holder = await holding(
      holders,
      'UPDATE _warehouse._elt_copies SET [relation] = [relation]',
    );
    const open = copy('second').run();
    let clearing;
    let ended = false;
    let endedBeside;
    try {
      await waitingIn(admin, '_elt_copies', open, t.signal);
      clearing = copy('second')
        .clear()
        .then(() => {
          ended = true;
        });
      // Returns when the clear ends, or waits for the owner of the table.
      await waitingIn(admin, '_elt_writers', clearing, t.signal);
      endedBeside = ended;
    } finally {
      await holder[Symbol.asyncDispose]();
      await Promise.all([open, clearing]);
    }

    assert.strictEqual(endedBeside, false);
    assert.deepEqual(await admin.query('SELECT text FROM marts.notes', {}), []);
    assert.deepEqual(
      await admin.query('SELECT [target] FROM _warehouse._elt_writers', {}),
      [],
    );
  },
);

test(
  'two connections that load one copy at the same time, with no record of it yet, both load it',
  { skip: emulation },
  async (t) => {
    await using database = await scratch();
    const { login, admin } = database;
    const copy = (name: string) =>
      refreshing(login, { name, id: 'notes', text: 'one note' });
    await copy('notes').run();
    // The rest is platform setup that no operation of the destination gives.
    // The record is absent, as in a database that an earlier version loaded,
    // and each commit that deletes it, before it writes its own, stops at a
    // gate until both commits are there, or one waits for the other.
    await admin.query('TRUNCATE TABLE _warehouse._elt_copies', {});
    await admin.query(
      `CREATE TRIGGER _warehouse.gate ON _warehouse._elt_copies AFTER DELETE AS
         EXEC sp_getapplock @Resource = N'_elt_copies gate', @LockMode = N'Shared', @LockOwner = N'Transaction', @LockTimeout = -1;`,
      {},
    );
    await using holders = new SqlServerDatabase(login).dataSource();
    const gate = await holding(
      holders,
      `EXEC sp_getapplock @Resource = N'_elt_copies gate', @LockMode = N'Exclusive', @LockOwner = N'Transaction';`,
    );
    const both = Promise.allSettled([copy('left').run(), copy('right').run()]);
    try {
      await waitingIn(admin, '_elt_copies', both, t.signal, 2);
    } finally {
      await gate[Symbol.asyncDispose]();
      await both;
    }

    assert.deepEqual(
      (await both).map(({ status }) => status),
      ['fulfilled', 'fulfilled'],
    );
    assert.deepEqual(await admin.query('SELECT text FROM marts.notes', {}), [
      { text: 'one note' },
    ]);
  },
);

test(
  'connections of one watch that record their checks at the same time each record every stream, and none is chosen as a deadlock victim',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const { login, admin } = database;
    const warehouse = new SqlServerDestination({ login });
    const history = new SqlServerSyncHistory({ login });
    const connections = ['notes_0', 'notes_1', 'notes_2', 'notes_3'].map(
      (name) => notesConnection(name, warehouse, login).connection,
    );
    const streams = Array.from({ length: 20 }, (_, index) => `stream_${index}`);
    await history.install(connections);
    // A watch records the checks of a connection at most once a minute.
    const minutes = Array.from(
      { length: 10 },
      (_, minute) => new Date(Date.UTC(2026, 10, 24, 9, minute)),
    );

    const failures = [];
    for (const at of minutes) {
      const recorded = await Promise.allSettled(
        connections.map((connection) =>
          history.checked(connection, at, async (at) =>
            streams.map((stream) => ({
              stream,
              at,
              upstream: { kind: 'live' as const },
            })),
          ),
        ),
      );
      for (const outcome of recorded)
        if (outcome.status === 'rejected') failures.push(outcome.reason);
    }

    assert.deepEqual(failures, []);
    assert.deepEqual(
      await admin.query(
        'SELECT [connector], COUNT(*) AS [streams], MIN([current_as_of]) AS [current_as_of] FROM _warehouse.stream_upstreams GROUP BY [connector] ORDER BY [connector]',
        {},
      ),
      connections.map(({ name }) => ({
        connector: name,
        streams: streams.length,
        current_as_of: minutes.at(-1),
      })),
    );
  },
);

test(
  'a commit after the window deletes the commits before the oldest position it keeps and the closed loads left with none, keeps an open load, and a reading before that position is expired while that position reads',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const { login, admin } = database;
    // The wall time of each pass, which the test moves, as the retention tests
    // of elt-postgresql do: a slow machine cannot make a commit older than the
    // test says (ADR 0019 of elt).
    let now = Date.UTC(2026, 0, 1);
    const clock = {
      Date: { now: () => now },
      performance,
      setTimeout,
      clearTimeout,
    };
    const warehouse = new SqlServerDestination({
      login,
      retention: Temporal.Duration.from({ seconds: 1 }),
    });
    const history = new SqlServerSyncHistory({ login });
    const [retainer, opener] = ['notes_0', 'notes_1'].map((name) =>
      notesConnection(name, warehouse, login),
    );
    assert.ok(retainer);
    assert.ok(opener);
    const run = (copy: typeof retainer) =>
      new Pipeline({
        clock,
        history,
        connections: [copy.connection],
        admission: new SemaphoreSlim(1),
      }).run();
    await run(retainer);
    const [first] = await positionsOf(warehouse);
    retainer.source.held.push({ n: 2, text: 'the second note of notes_0' });
    await run(retainer);
    const [, second] = await positionsOf(warehouse);
    if (first === undefined) throw new Error('the load made no position');
    if (second === undefined) throw new Error('the load made no position');
    const opened = new Latch();
    const read = new Latch();
    opener.source.waits = async () => {
      opened.open();
      await read.wait();
    };
    const opening = run(opener);
    try {
      await Promise.race([opened.wait(), opening]);
      now += 1500;
      retainer.source.held.push({
        n: 3,
        text: 'the third note of notes_0',
      });

      await run(retainer);

      const positions = await positionsOf(warehouse);
      const third = positions.at(-1);
      if (third === undefined) throw new Error('the load made no position');
      assert.deepEqual(positions, [second, third]);
      assert.deepEqual(
        (
          await admin.query(
            'SELECT CONVERT(nvarchar(20), CAST(number AS bigint)) AS number FROM _warehouse._elt_commits ORDER BY number',
            {},
          )
        ).map(({ number }) => number),
        [second, third].map((position) => position.split(':')[1]),
      );
      assert.deepEqual(
        await admin.query(
          'SELECT CONVERT(nvarchar(20), min_valid) AS min_valid, expired_by FROM _warehouse._elt_epoch',
          {},
        ),
        [{ min_valid: second.split(':')[1], expired_by: 'retention' }],
      );
      assert.deepEqual(
        await admin.query(
          'SELECT connector, CASE WHEN closed_at IS NULL THEN 1 ELSE 0 END AS [open] FROM _warehouse._elt_loads ORDER BY id',
          {},
        ),
        [
          { connector: 'notes_0', open: 0 },
          { connector: 'notes_1', open: 1 },
          { connector: 'notes_0', open: 0 },
        ],
      );
      const expired = await warehouse.reading(first);
      await using _unexpected = 'expired' in expired ? null : expired;
      assert.ok('expired' in expired, `${first} reads`);
      assert.match(expired.expired, /retention/);
      const reading = await warehouse.reading(second);
      if ('expired' in reading) throw new Error(reading.expired);
      await using _reading = reading;
      assert.deepEqual(
        await reading.sql.query(
          'SELECT text FROM marts.notes_0 ORDER BY n',
          {},
        ),
        [
          { text: 'the note of notes_0' },
          { text: 'the second note of notes_0' },
        ],
      );
    } finally {
      read.open();
      await opening;
    }
    assert.deepEqual(await admin.query('SELECT text FROM marts.notes_1', {}), [
      { text: 'the note of notes_1' },
    ]);
  },
);

test(
  'a database that keeps no row versions for readers fails the first load with the statements that turn them on, and nothing is made',
  { skip: emulation },
  async () => {
    await using database = await scratch({ rowVersions: false });
    const warehouse = new SqlServerDestination({ login: database.login });

    const failure = await warehouse
      .load({ clock: globalThis, connection: 'notes' })
      .then(
        () => assert.fail('the load opened'),
        (error: unknown) => error,
      );

    assert.ok(failure instanceof SqlServerSetupError, String(failure));
    assert.equal(
      failure.message,
      `Database ${database.name} keeps no row versions for readers, so they would wait for each load; run ALTER DATABASE [${database.name}] SET ALLOW_SNAPSHOT_ISOLATION ON; ALTER DATABASE [${database.name}] SET READ_COMMITTED_SNAPSHOT ON WITH ROLLBACK IMMEDIATE`,
    );
    assert.deepEqual(
      await database.admin.query(
        `SELECT IIF(SCHEMA_ID(N'_warehouse') IS NULL, 0, 1) AS made`,
        {},
      ),
      [{ made: 0 }],
    );
  },
);

test(
  'a pipeline into a database that keeps no row versions for readers records the pass as failed with the failure type config',
  { skip: emulation },
  async () => {
    await using database = await scratch({
      rowVersions: false,
      applied: true,
    });
    const source = new Notes();
    source.held = [{ n: 1, text: 'first' }];

    await assert.rejects(
      pipeline(database.login, source).pipeline.run(),
      PipelineError,
    );

    assert.deepEqual(
      await database.admin.query(
        'SELECT status, failure_type FROM marts.sync_attempts',
        {},
      ),
      [{ status: 'failed', failure_type: 'config' }],
    );
    assert.deepEqual(source.states, []);
  },
);

test(
  'a load whose login the server refuses, such as a wrong password, records the pass with the failure type config',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const source = new Notes();
    source.held = [{ n: 1, text: 'first' }];
    const warehouse = new SqlServerDestination({
      login: { ...database.login, password: 'not the password' },
    });

    await assert.rejects(
      new Pipeline({
        clock: globalThis,
        history: new SqlServerSyncHistory({ login: database.login }),
        connections: [
          new Connection({
            name: 'notes',
            source,
            destination: warehouse,
            steps: [
              new Copy(source.stream, warehouse.table('notes'), {
                id: 'notes:notes',
                syncMode: 'incremental',
                destinationSyncMode: 'append',
              }),
            ],
          }),
        ],
        admission: new SemaphoreSlim(1),
      }).run(),
      PipelineError,
    );

    assert.deepEqual(
      await database.admin.query(
        'SELECT status, failure_type FROM marts.sync_attempts',
        {},
      ),
      [{ status: 'failed', failure_type: 'config' }],
    );
  },
);

test(
  'a run of a copy that a newer run claimed commits nothing more: its commit is fenced, it ends cancelled with CheckpointFencedError, and the newer run keeps its rows and its checkpoint',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const older = new Notes();
    older.held = [{ n: 1, text: 'older' }];
    const reading = new Latch();
    const release = new Latch();
    older.waits = async () => {
      reading.open();
      await release.wait();
    };
    const first = pipeline(database.login, older)
      .pipeline.run()
      .then(
        () => assert.fail('the older run committed'),
        (error: unknown) => error,
      );
    await reading.wait();
    const newer = new Notes();
    newer.held = [{ n: 1, text: 'newer' }];
    await pipeline(database.login, newer).pipeline.run();
    release.open();
    const failure = await first;
    const after = new Notes();
    after.held = [
      { n: 1, text: 'newer' },
      { n: 2, text: 'after' },
    ];
    await pipeline(database.login, after).pipeline.run();

    assert.ok(failure instanceof PipelineError, String(failure));
    const [outcome] = failure.results;
    assert.equal(outcome?.cancelled, true);
    assert.ok(
      outcome.failures[0]?.error instanceof CheckpointFencedError,
      inspect(outcome.failures),
    );
    assert.deepEqual(
      await database.admin.query(
        'SELECT n, text FROM marts.notes ORDER BY n',
        {},
      ),
      [
        { n: '1', text: 'newer' },
        { n: '2', text: 'after' },
      ],
    );
    assert.deepEqual(after.states, [{ after: 1 }]);
  },
);

test(
  'two connections whose copies load one table at once both prepare it, and only the first to commit writes it: the other fails its copy with TargetOwnedError at its commit, leaves no row and no checkpoint, and reads from the start once the table is free',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const destination = new SqlServerDestination({ login: database.login });
    const run = (id: string, source: Notes) =>
      new Pipeline({
        clock: globalThis,
        history: new SqlServerSyncHistory({ login: database.login }),
        connections: [
          new Connection({
            name: id,
            source,
            destination,
            steps: [
              new Copy(source.stream, destination.table('notes'), {
                id,
                syncMode: 'incremental',
                destinationSyncMode: 'append',
              }),
            ],
          }),
        ],
        admission: new SemaphoreSlim(1),
      });
    const loaded = async () =>
      (
        await database.admin.query(
          'SELECT text FROM marts.notes ORDER BY n',
          {},
        )
      ).map(({ text }) => String(text));
    // A run of source waits before its first note, once its copy prepared
    // the table and before it commits, until released.
    const holding = (source: Notes) => {
      const held = new Latch();
      const release = new Latch();
      source.waits = async () => {
        held.open();
        await release.wait();
      };
      return { held: held.wait(), release: () => release.open() };
    };
    const first = new Notes();
    first.held = [{ n: 1, text: 'first' }];
    const second = new Notes();
    second.held = [{ n: 1, text: 'second' }];
    const firstHeld = holding(first);
    const secondHeld = holding(second);
    const firstRun = run('first', first).run();
    // What the second run ends with: its error, or that it committed.
    const secondRun = run('second', second)
      .run()
      .then(
        () => 'committed',
        (error: unknown) => error,
      );
    await Promise.all([firstHeld.held, secondHeld.held]);
    firstHeld.release();
    await firstRun;
    secondHeld.release();
    const error = await secondRun;
    const raced = await loaded();
    await run('first', first).clear();
    second.waits = async () => {};
    await run('second', second).run();

    assert.deepEqual(
      {
        refused:
          error instanceof PipelineError &&
          error.results.flatMap(({ failures }) =>
            failures.map(({ error }) => error instanceof TargetOwnedError),
          ),
        raced,
        resumed: second.states,
        loaded: await loaded(),
      },
      {
        refused: [true],
        raced: ['first'],
        resumed: [null, null],
        loaded: ['second'],
      },
    );
    assert.ok(error instanceof PipelineError, String(error));
    assert.match(
      String(error.errors[0]),
      /Target notes is written by \{"copy":"first"\}; \{"copy":"second"\} cannot write it/,
    );
  },
);

test(
  'a stage merge that fails inside the commit leaves neither its rows nor its checkpoint, and the next run replays from the last checkpoint with no duplicate in an append target',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const source = new Notes();
    source.held = [{ n: 1, text: 'first' }];
    const { pipeline: run } = pipeline(database.login, source);
    await run.run();
    // The target's own table refuses the merge's rows, as a constraint of
    // the database would.
    await database.admin.query(
      `ALTER TABLE _warehouse.raw_notes ADD CONSTRAINT refuse CHECK ([text] <> N'refused')`,
      {},
    );
    source.held.push({ n: 2, text: 'refused' });

    const failure = await run.run().then(
      () => assert.fail('the merge committed'),
      (error: unknown) => error,
    );
    const refused = await database.admin.query(
      'SELECT n, text FROM marts.notes ORDER BY n',
      {},
    );
    await database.admin.query(
      'ALTER TABLE _warehouse.raw_notes DROP CONSTRAINT refuse',
      {},
    );
    await run.run();

    assert.ok(failure instanceof PipelineError, String(failure));
    assert.match(String(failure.errors[0]), /refuse/);
    assert.deepEqual(refused, [{ n: '1', text: 'first' }]);
    assert.deepEqual(source.states, [null, { after: 1 }, { after: 1 }]);
    assert.deepEqual(
      await database.admin.query(
        'SELECT n, text FROM marts.notes ORDER BY n',
        {},
      ),
      [
        { n: '1', text: 'first' },
        { n: '2', text: 'refused' },
      ],
    );
  },
);

test(
  'a clear empties the reader view, forgets each position before it, and the next run loads the copy from its start',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const source = new Notes();
    source.held = [{ n: 1, text: 'kept' }];
    const { warehouse, pipeline: run } = pipeline(database.login, source);
    await run.run();
    const [before] = await positionsOf(warehouse);

    await run.clear();
    const cleared = await database.admin.query('SELECT n FROM marts.notes', {});
    const expired = await warehouse.positions(before);
    await run.run();

    assert.deepEqual(cleared, []);
    assert.ok('expired' in expired, 'the position before the clear expired');
    assert.match(expired.expired, /a clear that forgot the rows of its table/);
    assert.deepEqual(source.states, [null, null]);
    assert.deepEqual(
      await database.admin.query('SELECT n FROM marts.notes', {}),
      [{ n: '1' }],
    );
  },
);

test(
  'a clear that fails after it emptied the table keeps the rows and the checkpoint, so the next run of an append copy adds nothing',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const source = new Notes();
    source.held = [
      { n: 1, text: 'first' },
      { n: 2, text: 'second' },
    ];
    const { pipeline: run } = pipeline(database.login, source);
    const stored = async () => ({
      rows: await database.admin.query(
        'SELECT text FROM marts.notes ORDER BY n',
        {},
      ),
      checkpoints: await database.admin.query(
        'SELECT position FROM _warehouse.zukhruf_checkpoints WHERE position IS NOT NULL',
        {},
      ),
    });
    await run.run();
    const saved = await stored();
    await database.admin.query(
      `CREATE TRIGGER _warehouse.refuse ON _warehouse.raw_notes AFTER DELETE AS THROW 50001, N'disk full', 1;`,
      {},
    );

    await assert.rejects(run.clear(), /disk full/);
    const kept = await stored();
    await database.admin.query('DROP TRIGGER _warehouse.refuse', {});
    await run.run();

    assert.equal(saved.checkpoints.length, 1);
    assert.deepEqual(kept, saved);
    assert.deepEqual(source.states, [null, { after: 2 }]);
    assert.deepEqual((await stored()).rows, [
      { text: 'first' },
      { text: 'second' },
    ]);
  },
);

test(
  'a clear that is refused, as another copy owns the target, keeps the checkpoint of the copy',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const destination = new SqlServerDestination({ login: database.login });
    const copying = (id: string) => {
      const source = new Notes();
      source.held = [{ n: 1, text: id }];
      return new Pipeline({
        clock: globalThis,
        history: new SqlServerSyncHistory({ login: database.login }),
        connections: [
          new Connection({
            name: id,
            source,
            destination,
            steps: [
              new Copy(source.stream, destination.table('notes'), {
                id,
                syncMode: 'incremental',
                destinationSyncMode: 'append',
              }),
            ],
          }),
        ],
        admission: new SemaphoreSlim(1),
      });
    };
    const checkpoints = () =>
      database.admin.query(
        'SELECT consumer_group, position FROM _warehouse.zukhruf_checkpoints WHERE position IS NOT NULL ORDER BY consumer_group',
        {},
      );
    await copying('first').run();
    // A dropped table releases its owner, so another copy can take it.
    await database.admin.query(
      'DROP VIEW marts.notes; DROP TABLE _warehouse.raw_notes',
      {},
    );
    await copying('second').run();
    const saved = await checkpoints();

    await assert.rejects(copying('first').clear(), TargetOwnedError);

    assert.deepEqual(
      saved.map(({ consumer_group }) => consumer_group),
      ['first', 'second'],
    );
    assert.deepEqual(await checkpoints(), saved);
    assert.deepEqual(
      await database.admin.query('SELECT text FROM marts.notes', {}),
      [{ text: 'second' }],
    );
  },
);

test(
  'a clear by another copy of a table that a person dropped passes after a load of another table, and releases the table',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const { login, admin } = database;
    const warehouse = new SqlServerDestination({ login });
    await refreshing(login, { name: 'first', text: '1' }).run();
    await admin.query(
      'DROP VIEW marts.notes; DROP TABLE _warehouse.raw_notes',
      {},
    );
    await new Pipeline({
      clock: globalThis,
      history: new SqlServerSyncHistory({ login }),
      connections: [notesConnection('others', warehouse, login).connection],
      admission: new SemaphoreSlim(1),
    }).run();
    const second = refreshing(login, { name: 'second', text: '2' });

    await second.clear();
    const owners = await admin.query(
      'SELECT [target] FROM _warehouse._elt_writers',
      {},
    );
    await second.run();

    assert.deepEqual(owners, [{ target: 'raw_others' }]);
    assert.deepEqual(await admin.query('SELECT text FROM marts.notes', {}), [
      { text: '2' },
    ]);
  },
);

test(
  'a clear of a table with no owner leaves the owner of a copy whose first commit comes while the clear runs',
  { skip: emulation },
  async (t) => {
    await using database = await scratch();
    const { login, admin } = database;
    const destination = new SqlServerDestination({ login });
    const copying = (id: string, waits = async () => {}) => {
      const source = new Notes();
      source.held = [{ n: 1, text: id }];
      source.waits = waits;
      return new Pipeline({
        clock: globalThis,
        history: new SqlServerSyncHistory({ login }),
        connections: [
          new Connection({
            name: id,
            source,
            destination,
            steps: [
              new Copy(source.stream, destination.table('notes'), {
                id,
                syncMode: 'incremental',
                destinationSyncMode: 'append',
              }),
            ],
          }),
        ],
        admission: new SemaphoreSlim(1),
      });
    };
    const first = copying('first');
    await first.run();
    await first.clear();
    // The clear leaves the deleted row of the owner as a ghost, which a lock
    // on the row could still take until SQL Server removes it.
    await admin.query('ALTER TABLE _warehouse._elt_writers REBUILD', {});
    const { reached, release, step } = heldStep();
    const second = copying('second', step).run();
    await Promise.race([reached, second]);
    // The clear stops at a gate after it read the owner and deleted the rows,
    // which an append never does (platform setup that no operation of the
    // destination gives).
    await admin.query(
      `CREATE TRIGGER _warehouse.gate ON _warehouse.raw_notes AFTER DELETE AS
         EXEC sp_getapplock @Resource = N'clear gate', @LockMode = N'Shared', @LockOwner = N'Transaction', @LockTimeout = -1;`,
      {},
    );
    await using holders = new SqlServerDatabase(login).dataSource();
    const gate = await holding(
      holders,
      `EXEC sp_getapplock @Resource = N'clear gate', @LockMode = N'Exclusive', @LockOwner = N'Transaction';`,
    );
    const clearing = first.clear();
    try {
      await waitingIn(admin, 'clear gate', clearing, t.signal);
      release();
      // Returns when the load of second ends, or waits for the clear.
      await waitingIn(admin, '_elt_writers', second, t.signal);
    } finally {
      release();
      await gate[Symbol.asyncDispose]();
      await Promise.all([clearing, second]);
    }

    await assert.rejects(
      first.run(),
      (error) =>
        error instanceof PipelineError &&
        error.results[0]?.failures[0]?.error instanceof TargetOwnedError,
    );
    assert.deepEqual(await admin.query('SELECT text FROM marts.notes', {}), [
      { text: 'second' },
    ]);
  },
);

test(
  'a clear while a run of the copy is live fences that run, which ends cancelled: nothing it commits lands in the emptied target, and the next run loads each row once',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const source = new Notes();
    source.held = [{ n: 1, text: 'first' }];
    const { pipeline: run } = pipeline(database.login, source);
    await run.run();
    const live = new Notes();
    live.held = [...source.held, { n: 2, text: 'second' }];
    const held = new Latch();
    const release = new Latch();
    live.waits = async () => {
      held.open();
      await release.wait();
    };
    const running = pipeline(database.login, live)
      .pipeline.run()
      .then(
        () => assert.fail('the run succeeded'),
        (error: unknown) => error,
      );
    await held.wait();

    await run.clear();
    release.open();
    const error = await running;
    const cleared = await database.admin.query('SELECT n FROM marts.notes', {});
    await run.run();

    assert.ok(error instanceof PipelineError, String(error));
    assert.equal(error.results[0]?.cancelled, true);
    assert.ok(
      error.results[0].failures[0]?.error instanceof CheckpointFencedError,
      String(error.results[0].failures[0]?.error),
    );
    assert.deepEqual(cleared, []);
    assert.deepEqual(source.states, [null, null]);
    assert.deepEqual(
      await database.admin.query('SELECT text FROM marts.notes', {}),
      [{ text: 'first' }],
    );
  },
);

test(
  'a database restored from a backup gives numbers again, so its next load starts a new epoch and a position from before the restore is expired',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const source = new Notes();
    source.held = [{ n: 1, text: 'before the backup' }];
    const { warehouse, pipeline: run } = pipeline(database.login, source);
    await run.run();
    const backup = `/var/opt/mssql/data/${database.name}.bak`;
    await database.admin.query(
      `BACKUP DATABASE [${database.name}] TO DISK = @backup WITH INIT`,
      { backup },
    );
    source.held.push({ n: 2, text: 'after the backup' });
    await run.run();
    const [, lost] = await positionsOf(warehouse);
    await using master = new SqlServerDatabase({
      ...database.login,
      database: 'master',
    }).dataSource();
    await master.query(
      `ALTER DATABASE [${database.name}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE;
     RESTORE DATABASE [${database.name}] FROM DISK = N'${backup}' WITH REPLACE;
     ALTER DATABASE [${database.name}] SET MULTI_USER;
     EXEC master.dbo.xp_delete_file 0, N'${backup}';`,
      {},
    );
    const restored = new Notes();
    restored.held = [{ n: 3, text: 'after the restore' }];

    await pipeline(database.login, restored).pipeline.run();
    const expired = await warehouse.positions(lost);
    const [epoch] = await positionsOf(warehouse);

    assert.ok('expired' in expired, 'the position after the backup expired');
    assert.match(
      expired.expired,
      /is of an earlier numbering: the commits of this database were numbered again since/,
    );
    assert.notEqual(epoch?.split(':')[0], lost?.split(':')[0]);
  },
);

test(
  'each JSON Schema type loads into its SQL Server type, and reads back as it was',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const stream = new Stream({
      name: 'things',
      jsonSchema: {
        type: 'object',
        description: 'A thing of each type.',
        properties: {
          text: { type: 'string', description: 'Text.' },
          day: { type: 'string', format: 'date', description: 'A day.' },
          at: {
            type: 'string',
            format: 'date-time',
            precision: 7,
            description: 'An instant.',
          },
          local: {
            type: 'string',
            format: 'date-time-local',
            precision: 7,
            description: 'A wall-clock time.',
          },
          exact: {
            type: 'string',
            format: 'date-time-local',
            precision: 9,
            description: 'A wall-clock time finer than SQL Server keeps.',
          },
          clock: {
            type: 'string',
            format: 'time-local',
            precision: 3,
            description: 'A time of day.',
          },
          big: { type: 'string', format: 'int64', description: 'A big count.' },
          money: {
            type: 'string',
            format: 'decimal',
            precision: 10,
            scale: 2,
            description: 'An amount.',
          },
          bytes: {
            type: 'string',
            contentEncoding: 'base64',
            description: 'Some bytes.',
          },
          count: { type: 'integer', description: 'A count.' },
          ratio: { type: 'number', description: 'A ratio.' },
          flag: { type: 'boolean', description: 'A flag.' },
          tags: {
            type: 'array',
            items: { type: 'string' },
            description: 'Tags.',
          },
          none: { type: ['string', 'null'], description: 'Nothing.' },
        },
      },
      supportedSyncModes: ['full_refresh'],
    });
    const thing = {
      text: 'ü 😀',
      day: '2026-11-20',
      at: '2026-11-20T10:11:12.1234567Z',
      local: '2026-11-20T10:11:12.1234567',
      exact: '2026-11-20T10:11:12.123456789',
      clock: '10:11:12.123',
      big: '9223372036854775807',
      money: '12345678.90',
      bytes: 'AAEC/w==',
      count: 42,
      ratio: 0.1,
      flag: true,
      tags: ['a', 'b'],
      none: null,
    };
    const warehouse = new SqlServerDestination({ login: database.login });
    const source = new (class extends Notes {
      protected override readonly catalog = new Catalog([stream]);
      protected override async *extract(configuration: CopyConfiguration) {
        yield { stream: configuration.stream.name, data: thing };
      }
    })();

    await new Pipeline({
      clock: globalThis,
      history: new SqlServerSyncHistory({ login: database.login }),
      connections: [
        new Connection({
          name: 'things',
          source,
          destination: warehouse,
          steps: [
            new Copy(stream, warehouse.table('things'), {
              syncMode: 'full_refresh',
              destinationSyncMode: 'append',
            }),
          ],
        }),
      ],
      admission: new SemaphoreSlim(1),
    }).run();

    assert.deepEqual(
      await database.admin.query(
        `SELECT name, data_type FROM marts.catalog WHERE kind = N'column' AND name LIKE N'things.%' ORDER BY name`,
        {},
      ),
      [
        { name: 'things.at', data_type: 'datetimeoffset(7)' },
        { name: 'things.big', data_type: 'bigint' },
        { name: 'things.bytes', data_type: 'varbinary(max)' },
        { name: 'things.clock', data_type: 'time(3)' },
        { name: 'things.count', data_type: 'bigint' },
        { name: 'things.day', data_type: 'date' },
        { name: 'things.exact', data_type: 'nvarchar(max)' },
        { name: 'things.flag', data_type: 'bit' },
        { name: 'things.loaded_at', data_type: 'datetimeoffset(3)' },
        { name: 'things.local', data_type: 'datetime2(7)' },
        { name: 'things.money', data_type: 'decimal(10,2)' },
        { name: 'things.none', data_type: 'nvarchar(max)' },
        { name: 'things.ratio', data_type: 'float' },
        { name: 'things.tags', data_type: 'text[]' },
        { name: 'things.text', data_type: 'nvarchar(max)' },
      ],
    );
    assert.deepEqual(
      await database.admin.query(
        `SELECT text, CONVERT(nvarchar(10), day, 23) AS day, CONVERT(nvarchar(40), at, 127) AS at,
         CONVERT(nvarchar(40), local, 126) AS local, exact, CONVERT(nvarchar(20), clock, 114) AS clock,
         CONVERT(nvarchar(20), big) AS big, CONVERT(nvarchar(20), money) AS money,
         BASE64_ENCODE(bytes) AS bytes, count, ratio, flag, tags, none
       FROM marts.things`,
        {},
      ),
      [
        {
          ...thing,
          count: '42',
          tags: '["a","b"]',
        },
      ],
    );
  },
);

test('the destination refuses, with no connection, a declaration that it cannot hold', () => {
  const warehouse = new SqlServerDestination({
    login: {
      server: 'never.invalid',
      database: 'none',
      user: 'nobody',
      password: 'never-sent',
    },
  });
  const declared = (description: string) =>
    new Stream({
      name: 'notes',
      jsonSchema: {
        type: 'object',
        description,
        properties: { n: { type: 'integer', description: 'A place.' } },
      },
      supportedSyncModes: ['full_refresh'],
    });
  const append: {
    readonly syncMode: 'full_refresh';
    readonly destinationSyncMode: 'append';
  } = { syncMode: 'full_refresh', destinationSyncMode: 'append' };
  const check = (stream: Stream) => {
    const notes = warehouse.table('notes');
    warehouse.validate(
      new CopyConfiguration(stream, append, notes.fileReads),
      notes,
    );
  };

  assert.throws(() => warehouse.table('catalog'), {
    name: 'TypeError',
    message: 'Reader name catalog is a relation the destination makes',
  });
  assert.throws(
    () => check(declared('x'.repeat(3751))),
    /a SQL Server extended property holds at most 7500/,
  );
  assert.throws(
    () =>
      check(
        new Stream({
          name: 'notes',
          jsonSchema: {
            type: 'object',
            properties: { n: { type: 'integer' } },
          },
          supportedSyncModes: ['full_refresh'],
        }),
      ),
    /Reader view marts\.notes needs JSON Schema descriptions for the stream, n of stream notes/,
  );
});

test(
  'a table whose columns declare a key keeps two keys that differ only in case, and a commit that repeats a key fails and leaves the table as it was',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const stream = new Stream({
      name: 'people',
      jsonSchema: {
        type: 'object',
        description: 'A person.',
        properties: {
          id: { type: 'string', description: 'Who.' },
          name: { type: 'string', description: 'What they are called.' },
        },
      },
      supportedSyncModes: ['full_refresh'],
    });
    let people = [
      { id: 'A', name: 'upper' },
      { id: 'a', name: 'lower' },
    ];
    const source = new (class extends Notes {
      protected override readonly catalog = new Catalog([stream]);
      protected override async *extract(configuration: CopyConfiguration) {
        for (const person of people)
          yield { stream: configuration.stream.name, data: person };
      }
    })();
    const warehouse = new SqlServerDestination({ login: database.login });
    const run = new Pipeline({
      clock: globalThis,
      history: new SqlServerSyncHistory({ login: database.login }),
      connections: [
        new Connection({
          name: 'people',
          source,
          destination: warehouse,
          steps: [
            new Copy(
              stream,
              warehouse.table('people', (columns) => [
                columns.text('id').primaryKey(),
                columns.text('name'),
              ]),
              { syncMode: 'full_refresh', destinationSyncMode: 'append' },
            ),
          ],
        }),
      ],
      admission: new SemaphoreSlim(1),
    });

    await run.run();
    people = [
      { id: 'b', name: 'new' },
      { id: 'A', name: 'again' },
    ];
    const repeated = await run.run().then(
      () => assert.fail('a repeated key loaded'),
      (error: unknown) => error,
    );

    assert.match(inspect(repeated), /duplicate key/);
    assert.deepEqual(
      await database.admin.query(
        'SELECT id, name FROM marts.people ORDER BY name',
        {},
      ),
      [
        { id: 'a', name: 'lower' },
        { id: 'A', name: 'upper' },
      ],
    );
  },
);

test(
  'the next pass of a connection records as failed a pass of its connection whose session ended, and leaves a pass that still runs and a pass of another connection as they are',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const source = new Notes();
    const { pipeline: run } = pipeline(database.login, source);
    await run.run();
    const history = new SqlServerSyncHistory({ login: database.login });
    const connection = (name: string) =>
      new Connection({
        name,
        source,
        destination: new SqlServerDestination({ login: database.login }),
        steps: [],
      });
    const at = new Date(Date.UTC(2026, 0, 1));
    await using _stoppedNotes = await history.begin(
      connection('notes'),
      [],
      at,
    );
    await using _stoppedOther = await history.begin(
      connection('other'),
      [],
      at,
    );
    const holders = await database.admin.query(
      `SELECT DISTINCT request_session_id AS id FROM sys.dm_tran_locks WHERE resource_type = N'APPLICATION' AND request_owner_type = N'TRANSACTION' AND resource_database_id = DB_ID()`,
      {},
    );
    for (const { id } of holders)
      await database.admin.query(`KILL ${Number(id)}`, {});
    await using _running = await history.begin(connection('notes'), [], at);

    await run.run();

    assert.equal(holders.length, 2);
    assert.deepEqual(
      await database.admin.query(
        'SELECT connector, status, error FROM marts.sync_attempts ORDER BY attempt_id',
        {},
      ),
      [
        { connector: 'notes', status: 'succeeded', error: null },
        {
          connector: 'notes',
          status: 'failed',
          error:
            'The session running this pass ended before the pass did: its process stopped, or lost the database',
        },
        { connector: 'other', status: 'running', error: null },
        { connector: 'notes', status: 'running', error: null },
        { connector: 'notes', status: 'succeeded', error: null },
      ],
    );
  },
);

// The positions of the database, which a test expects to be a list.
async function positionsOf(warehouse: SqlServerDestination) {
  const positions = await warehouse.positions();
  if ('expired' in positions) assert.fail(positions.expired);
  return positions;
}

test(
  'a pass into a database where the host applied no warehouse fails with SchemaDriftError naming the missing tables, makes neither _warehouse nor marts, and passes once the host applies it',
  { skip: emulation },
  async () => {
    await using database = await scratch({ applied: false });
    const source = new Notes();
    source.held = [{ n: 1, text: 'first' }];
    const { pipeline: run } = pipeline(database.login, source);

    const refused = await run.run().then(
      () => assert.fail('the run succeeded'),
      (error: unknown) => error,
    );
    const schemas = await database.admin.query(
      "SELECT [name] FROM sys.schemas WHERE [name] IN (N'_warehouse', N'marts')",
      {},
    );
    await applyWarehouse(database.login);
    await run.run();

    assert.ok(refused instanceof SchemaDriftError, String(refused));
    const missing = refused.objects
      .filter(({ drift }) => drift === 'missing')
      .map(({ name }) => name);
    assert.deepEqual(
      [
        '_warehouse.sync_attempts',
        '_warehouse._elt_epoch',
        '_warehouse._elt_files',
      ].filter((name) => !missing.includes(name)),
      [],
      `the tables that ${JSON.stringify(refused.objects)} does not name`,
    );
    assert.deepEqual(schemas, []);
    assert.deepEqual(
      await database.admin.query('SELECT n, text FROM marts.notes', {}),
      [{ n: '1', text: 'first' }],
    );
  },
);

test(
  'a loaded warehouse of a version without the table of the shapes refuses each load until the host applies the declaration again, which keeps the rows and the sync history',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const { login, admin } = database;
    const source = new Notes();
    source.held = [{ n: 1, text: 'first' }];
    const { pipeline: run } = pipeline(login, source);
    await run.run();
    // What the older version left: a marts.catalog that reads no shapes, here
    // the rows of its relations alone, and the declaration without the table,
    // whose apply drops it.
    await admin.query(
      `CREATE OR ALTER VIEW marts.catalog AS SELECT IIF(o.[type] = 'V', N'view', N'table') AS [kind], o.[name] AS [name], CAST(NULL AS nvarchar(max)) AS [data_type], CAST(ep.[value] AS nvarchar(max)) AS [description]
       FROM sys.objects AS o
       LEFT JOIN sys.extended_properties AS ep ON ep.[class] = 1 AND ep.[major_id] = o.[object_id] AND ep.[minor_id] = 0 AND ep.[name] = N'MS_Description'
       WHERE o.[schema_id] = SCHEMA_ID(N'marts') AND o.[type] IN ('V', 'U')`,
      {},
    );
    await using host = new SqlServerDatabase(login).dataSource();
    await new SqlServerDeclaration(
      warehouseDeclaration.statements.filter(
        (statement) =>
          !statement.startsWith(`CREATE TABLE ${inWarehouse('_elt_shapes')}`),
      ),
      { name: '@eltjs/elt-sqlserver/warehouse', ledgerSchema: warehouseSchema },
    ).apply(host, { rows: 'keep' });
    source.held.push({ n: 2, text: 'second' });

    const refused = await run.run().then(
      () => assert.fail('the run succeeded'),
      (error: unknown) => error,
    );
    await applyWarehouse(login);
    const kept = {
      rows: await admin.query('SELECT n, text FROM marts.notes', {}),
      passes: await admin.query(
        `SELECT [status] FROM ${inWarehouse('sync_attempts')}`,
        {},
      ),
    };
    await run.run();

    assert.ok(refused instanceof SchemaDriftError, String(refused));
    assert.deepEqual(refused.objects, [
      { name: '_warehouse._elt_shapes', kind: 'table', drift: 'missing' },
    ]);
    assert.deepEqual(kept, {
      rows: [{ n: '1', text: 'first' }],
      passes: [{ status: 'succeeded' }],
    });
    assert.deepEqual(
      await admin.query(
        `SELECT data_type FROM marts.catalog WHERE kind = N'column' AND name = N'notes.text'`,
        {},
      ),
      [{ data_type: 'nvarchar(max)' }],
    );
    assert.deepEqual(
      await admin.query('SELECT n, text FROM marts.notes ORDER BY n', {}),
      [
        { n: '1', text: 'first' },
        { n: '2', text: 'second' },
      ],
    );
  },
);

test(
  'a warehouse that an older elt made at run time is stale: a load throws SchemaDriftError naming its tables, and the host apply with rows keep repairs it, keeps their rows, and the next pass loads',
  { skip: emulation },
  async () => {
    await using database = await scratch({ applied: false });
    // What an older elt left: the file storage made its table behind a guard
    // at its first call, and stored a chunk of a file in it.
    await database.admin.query('CREATE SCHEMA [_warehouse]', {});
    await database.admin.query(
      `IF OBJECT_ID(N'[_warehouse].[_elt_files]', N'U') IS NULL
         CREATE TABLE [_warehouse].[_elt_files] ([scope] char(64) COLLATE Latin1_General_BIN2 NOT NULL, [name] varchar(128) COLLATE Latin1_General_BIN2 NOT NULL, [n] bigint NOT NULL, [bytes] varbinary(max) NOT NULL, PRIMARY KEY ([scope], [name], [n]));
       INSERT INTO [_warehouse].[_elt_files] VALUES (REPLICATE('a', 64), 'notes.txt', 0, 0x6869);`,
      {},
    );
    const destination = new SqlServerDestination({ login: database.login });
    const source = new Notes();
    source.held = [{ n: 1, text: 'first' }];

    const refused = await destination
      .load({ clock: globalThis, connection: 'notes' })
      .then(
        () => assert.fail('the load opened'),
        (error: unknown) => error,
      );
    await applyWarehouse(database.login);
    await pipeline(database.login, source).pipeline.run();

    assert.ok(refused instanceof SchemaDriftError, String(refused));
    assert.deepEqual(
      refused.objects.find(({ name }) => name === '_warehouse._elt_files'),
      { name: '_warehouse._elt_files', kind: 'table', drift: 'stale' },
    );
    assert.deepEqual(
      await database.admin.query(
        'SELECT [name], [n], CONVERT(varchar(10), [bytes], 1) AS [bytes] FROM [_warehouse].[_elt_files]',
        {},
      ),
      [{ name: 'notes.txt', n: '0', bytes: '0x6869' }],
    );
    assert.deepEqual(
      await database.admin.query('SELECT n, text FROM marts.notes', {}),
      [{ n: '1', text: 'first' }],
    );
  },
);

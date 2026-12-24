import assert from 'node:assert/strict';
import { test } from 'node:test';

import { SemaphoreSlim } from '@zukhruf/async';
import { SqlServer } from '@zukhruf/testing/sqlserver';

import {
  Catalog,
  type ChangeSignal,
  Connection,
  Copy,
  type CopyConfiguration,
  Gauge,
  Pipeline,
  PipelineError,
  Source,
  type SourceMessage,
  Stream,
} from '@eltjs/elt';
import { SqlServerDatabase } from '@eltjs/sdk-microsoft-sql-server';

import {
  SqlServerDestination,
  type SqlServerLogin,
  SqlServerSyncHistory,
  type SqlServerTable,
  readPassStatus,
  warehouse,
} from './index.ts';

const sqlServer = new SqlServer({
  environment: process.env,
});

const emulation = await SqlServer.emulation({ environment: process.env });

// A database of its own for one test, which keeps row versions for readers,
// unless the test says otherwise, and has the warehouse, as a host sets it up
// before the first pass, unless the test says the host applied nothing.
async function scratch({ rowVersions = true, applied = true } = {}) {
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
  if (applied) {
    await using host = new SqlServerDatabase(login).dataSource();
    await warehouse.apply(host, { rows: 'keep' });
  }
  return {
    login,
    admin,
    async [Symbol.asyncDispose]() {
      await admin[Symbol.asyncDispose]();
      await database[Symbol.asyncDispose]();
    },
  };
}

class Filled extends Gauge<number> {
  protected async read(): Promise<number> {
    return 0;
  }
}

// A step of a read: a message, or a wait or a failure the test sets.
type Step = SourceMessage | (() => Promise<void>);

// Reads the steps a test scripts for each stream, keyed by the stream's name.
class Scripted extends Source {
  readonly identity = 'scripted';
  protected readonly catalog: Catalog;
  readonly #steps: Readonly<Record<string, readonly Step[]>>;

  constructor(
    streams: readonly Stream[],
    steps: Readonly<Record<string, readonly Step[]>>,
  ) {
    super();
    this.catalog = new Catalog(streams);
    this.#steps = steps;
  }

  override coverage() {
    return { description: 'test', selection: {} };
  }

  override async currentAsOf() {
    return null;
  }

  protected override async open() {
    return new AsyncDisposableStack();
  }

  override changeSignals(streams: readonly Stream[]): ChangeSignal[] {
    return [{ gauge: new Filled(), streams, interval: 1000, timeout: 1000 }];
  }

  protected override async *extract(configuration: CopyConfiguration) {
    for (const step of this.#steps[configuration.stream.name] ?? [])
      if (typeof step === 'function') await step();
      else yield step;
  }
}

const records = (name: string) =>
  new Stream({
    name,
    jsonSchema: {
      type: 'object',
      description: 'Records.',
      properties: { id: { type: 'string', description: 'Record id.' } },
    },
    supportedSyncModes: ['full_refresh'],
  });

const record = (stream: string, id: string) => ({ stream, data: { id } });

// One connection that copies each stream into a table of its own.
function connection(
  login: SqlServerLogin,
  name: string,
  steps: Readonly<Record<string, readonly Step[]>>,
) {
  const streams = Object.keys(steps).map(records);
  const destination = new SqlServerDestination({ login });
  return new Connection({
    name,
    source: new Scripted(streams, steps),
    destination,
    steps: streams.map(
      (stream) => new Copy(stream, destination.table(`${name}_${stream.name}`)),
    ),
  });
}

const run = (
  login: SqlServerLogin,
  ...connections: Connection<SqlServerTable>[]
) =>
  new Pipeline({
    clock: globalThis,
    connections,
    history: new SqlServerSyncHistory({ login }),
    admission: new SemaphoreSlim(connections.length),
  }).run();

// A wait the test ends, and a promise that settles once the read reached it.
function latch() {
  const reached = Promise.withResolvers<void>();
  const released = Promise.withResolvers<void>();
  return {
    reached: reached.promise,
    release: () => released.resolve(),
    step: async () => {
      reached.resolve();
      await released.promise;
    },
  };
}

const broken = (message: string) => async () => {
  throw new Error(message);
};

test(
  'readPassStatus of a database that no history recorded reads no pass and no streams',
  { skip: emulation },
  async () => {
    await using database = await scratch();

    const status = await readPassStatus(database.login);

    assert.deepEqual(status, { pass: null, streams: [] });
  },
);

test(
  'readPassStatus reads a running pass as running, and its streams as running',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const { login } = database;
    const wait = latch();
    const passing = run(
      login,
      connection(login, 'notes', { notes: [wait.step, record('notes', 'n1')] }),
    );
    await wait.reached;

    let during;
    try {
      during = await readPassStatus(login);
    } finally {
      wait.release();
      await passing;
    }

    assert.equal(during.pass?.state, 'running');
    assert.equal(during.pass?.completedAt, null);
    assert.deepEqual(
      during.streams.map(({ stream, state, error }) => [stream, state, error]),
      [['notes', 'running', null]],
    );
  },
);

test(
  'readPassStatus reads the latest passes of several connections as one pass, and each stream with the errors of its latest attempt, which a later attempt that loads it clears',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const { login, admin } = database;
    const notes = connection(login, 'notes', {
      inbox: [record('inbox', 'n0')],
      notes: [record('notes', 'n1')],
    });
    await assert.rejects(
      run(
        login,
        notes,
        connection(login, 'mail', {
          inbox: [broken('The inbox broke')],
          sent: [record('sent', 's1')],
        }),
      ),
      PipelineError,
    );

    const failed = await readPassStatus(login);
    const [times] = await admin.query(
      'SELECT MIN([started_at]) AS [started], MAX([completed_at]) AS [completed] FROM marts.sync_attempts',
      {},
    );
    await run(
      login,
      connection(login, 'mail', {
        inbox: [record('inbox', 'i1')],
        sent: [record('sent', 's1')],
      }),
    );
    const loaded = await readPassStatus(login);

    assert.ok(times?.started instanceof Date);
    assert.ok(times.completed instanceof Date);
    assert.deepEqual(
      { ...failed.pass, currentAsOf: undefined },
      {
        state: 'partial',
        startedAt: times.started.toISOString(),
        completedAt: times.completed.toISOString(),
        lastSucceededAt: null,
        currentAsOf: undefined,
        error:
          'The following copies did not load completely: inbox: The inbox broke',
        failureType: 'system',
      },
    );
    assert.deepEqual(
      failed.streams.map(({ lastSucceededAt, currentAsOf, ...outcome }) => ({
        ...outcome,
        loaded: lastSucceededAt !== null,
      })),
      [
        {
          connection: 'mail',
          stream: 'inbox',
          state: 'failed',
          error: 'The inbox broke',
          loaded: false,
        },
        {
          connection: 'notes',
          stream: 'inbox',
          state: 'succeeded',
          error: null,
          loaded: true,
        },
        {
          connection: 'notes',
          stream: 'notes',
          state: 'succeeded',
          error: null,
          loaded: true,
        },
        {
          connection: 'mail',
          stream: 'sent',
          state: 'succeeded',
          error: null,
          loaded: true,
        },
      ],
    );
    assert.equal(loaded.pass?.state, 'succeeded');
    assert.equal(loaded.pass?.error, null);
    assert.deepEqual(
      loaded.streams.map(({ stream, state, error }) => [stream, state, error]),
      [
        ['inbox', 'succeeded', null],
        ['inbox', 'succeeded', null],
        ['notes', 'succeeded', null],
        ['sent', 'succeeded', null],
      ],
    );
  },
);

test(
  'readPassStatus of a database that keeps no row versions reads the failed pass that its history recorded, with the failure type config',
  { skip: emulation },
  async () => {
    await using database = await scratch({ rowVersions: false });
    const { login } = database;
    await assert.rejects(
      run(
        login,
        connection(login, 'notes', { notes: [record('notes', 'n1')] }),
      ),
      PipelineError,
    );

    const status = await readPassStatus(login);

    assert.equal(status.pass?.state, 'failed');
    assert.equal(status.pass?.failureType, 'config');
    assert.match(String(status.pass?.error), /keeps no row versions/);
  },
);

test(
  'a load into a database where the host applied no warehouse records the pass with the failure type config, since only a person can apply it, and makes nothing there',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    await using unapplied = await scratch({ applied: false });
    const history = new SqlServerSyncHistory({ login: database.login });

    await assert.rejects(
      new Pipeline({
        clock: globalThis,
        history,
        connections: [
          connection(unapplied.login, 'notes', {
            notes: [record('notes', 'n1')],
          }),
        ],
        admission: new SemaphoreSlim(1),
      }).run(),
      PipelineError,
    );

    assert.equal(
      (await readPassStatus(database.login)).pass?.failureType,
      'config',
    );
    assert.deepEqual(
      await unapplied.admin.query(
        "SELECT [name] FROM sys.schemas WHERE [name] IN (N'_warehouse', N'marts')",
        {},
      ),
      [],
    );
  },
);

test('a copy that names a stream its source does not have fails alone as config, and the history records it by the declared name and modes, with no coverage', async () => {
  await using database = await scratch();
  const destination = new SqlServerDestination({ login: database.login });
  const pipeline = new Pipeline({
    clock: globalThis,
    connections: [
      new Connection({
        name: 'missing',
        source: new Scripted([records('notes')], { notes: [] }),
        destination,
        steps: [
          new Copy({ name: 'gone' }, destination.table('gone'), {
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite',
          }),
        ],
      }),
    ],
    history: new SqlServerSyncHistory({ login: database.login }),
    admission: new SemaphoreSlim(1),
  });

  const error = await pipeline.run().then(
    () => assert.fail('the run resolved'),
    (error: unknown) => error,
  );
  assert.ok(error instanceof PipelineError, String(error));
  assert.deepEqual(
    error.results.map(({ copy, failures }) => [
      copy.from.name,
      failures.map(({ error, failureType }) => [String(error), failureType]),
    ]),
    [['gone', [['TypeError: Unknown stream: gone', 'config']]]],
  );

  assert.deepEqual(
    await database.admin.query(
      `SELECT a.status, a.error, c.stream, c.sync_mode, c.destination_sync_mode, c.description, CAST(c.selection AS nvarchar(max)) AS selection, c.status AS copy_status FROM marts.sync_attempts AS a JOIN marts.extraction_coverage AS c ON c.attempt_id = a.attempt_id`,
      {},
    ),
    [
      {
        status: 'failed',
        error:
          'The following copies did not load completely: gone: Unknown stream: gone',
        stream: 'gone',
        sync_mode: 'full_refresh',
        destination_sync_mode: 'overwrite',
        description: null,
        selection: null,
        copy_status: 'failed',
      },
    ],
  );
});

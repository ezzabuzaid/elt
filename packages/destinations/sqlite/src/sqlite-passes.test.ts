import assert from 'node:assert/strict';
import { chmodSync, statSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { test } from 'node:test';
import { pathToFileURL } from 'node:url';

import { createClock } from '@sinonjs/fake-timers';
import { Latch, SemaphoreSlim, untilAborted } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { TcpEndpoint } from '@zukhruf/net';
import { HttpServer } from '@zukhruf/net/http';
import { Command } from '@zukhruf/process';

import {
  Catalog,
  type ChangeSignal,
  Connection,
  Copy,
  type CopyConfiguration,
  type CopyOutcome,
  type FailureType,
  Gauge,
  PassFailed,
  PassFinished,
  Pipeline,
  PipelineError,
  type RecordedPass,
  Source,
  Stream,
  SyncHistory,
  type Upstream,
  passChannels,
} from '@eltjs/elt';

import {
  SQLiteDestination,
  SQLiteSyncHistory,
  type SQLiteTable,
  readPassStatus,
} from './index.ts';
import { jsonRows } from './testing/json-rows.ts';
import { storedRows } from './testing/stored-rows.ts';
import { withWarehouse } from './testing/warehouse.ts';

// The upstream of a test source, which the test fills before it reads: a
// watch finds it changed at its first check and unchanged after.
class Filled extends Gauge<number> {
  protected async read(): Promise<number> {
    return 0;
  }
}

// The change signal of streams whose upstream the test filled.
const filled = (streams: readonly Stream[]): ChangeSignal[] => [
  { gauge: new Filled(), streams, interval: 1000, timeout: 1000 },
];

// A source whose upstream is current whenever it is read.
abstract class LiveSource<
  Context extends AsyncDisposable = AsyncDisposable,
> extends Source<Context> {
  override async upstream(): Promise<Upstream> {
    return { kind: 'live' };
  }
}

// A reader such as the sqlite3 shell agents read with, in another process:
// read-only, and with an untrusted schema, as the shell keeps it. It reads
// through node:sqlite, as macOS /usr/bin/sqlite3 3.54.0 cannot open read-only
// a write-ahead log file whose -shm is gone (#8222).
async function shell(database: string, sql: string, signal: AbortSignal) {
  const { stdout, stderr } = await new Command(
    process.execPath,
    [
      '--input-type=module',
      '-e',
      `import { DatabaseSync } from 'node:sqlite';
      const [, path, sql] = process.argv;
      const database = new DatabaseSync(path, { readOnly: true });
      database.exec('PRAGMA trusted_schema = OFF');
      process.stdout.write(JSON.stringify(database.prepare(sql).all()));`,
      database,
      sql,
    ],
    { env: process.env, clock: globalThis },
  ).run({ signal });
  return { rows: jsonRows(stdout), stderr };
}

test('a pass and each of its streams read running while it runs and cancelled once it is stopped', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-passes-');
  const reading = new Latch();
  // Emits one record, then waits for its run to stop.
  class Waiting extends LiveSource {
    override coverage() {
      return { description: 'test', selection: {} };
    }

    readonly identity = 'waiting';
    readonly records = new Stream({
      name: 'records',
      jsonSchema: {
        description: 'One records record.',
        type: 'object',
        properties: {
          id: { description: 'Id of the record.', type: 'string' },
        },
      },
      supportedSyncModes: ['full_refresh'],
    });
    protected readonly catalog = new Catalog([this.records]);

    protected override async open() {
      return new AsyncDisposableStack();
    }

    override changeSignals(streams: readonly Stream[]) {
      return filled(streams);
    }

    protected override async *extract(
      configuration: CopyConfiguration,
      _state: unknown,
      _partition: null,
      _context: AsyncDisposable,
      signal?: AbortSignal,
    ) {
      yield { stream: configuration.stream.name, data: { id: 'staged' } };
      reading.open();
      await new Promise((resolve) =>
        signal?.addEventListener('abort', resolve, { once: true }),
      );
    }
  }
  const source = new Waiting();
  const destination = withWarehouse(
    new SQLiteDestination({
      path: join(scratch.path, 'data.sqlite'),
    }),
  );
  const history = new SQLiteSyncHistory();
  const connection = new Connection({
    name: 'waiting',
    source,
    destination,
    steps: [new Copy(source.records, destination.table('records'))],
  });
  const controller = new AbortController();
  const reason = new Error('stopped by the test');

  const running = new Pipeline({
    clock: globalThis,
    connections: [connection],
    history,
    admission: new SemaphoreSlim(1),
  }).run({
    signal: controller.signal,
  });
  await reading.wait();
  const during = readPassStatus(destination.path);
  controller.abort(reason);
  const stopped = await running.then(
    () => assert.fail('a stopped pass must reject'),
    (error: unknown) => error,
  );
  const after = readPassStatus(destination.path);

  assert.equal(during.pass?.state, 'running');
  assert.deepEqual(
    during.streams.map(({ stream, state }) => [stream, state]),
    [['records', 'running']],
  );
  assert.equal(stopped, reason);
  assert.equal(after.pass?.state, 'cancelled');
  assert.match(after.pass.error, /stopped by the test/);
  assert.deepEqual(
    after.streams.map(({ stream, state, error }) => [stream, state, error]),
    [['records', 'cancelled', null]],
  );
});

test('a pass killed in the middle of a commit leaves a file that a reader in another process and readPassStatus read at once, with only the committed rows', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-passes-');
  class Notes extends LiveSource {
    override coverage() {
      return { description: 'test', selection: {} };
    }

    readonly identity = 'notes';
    readonly notes = stream('notes');
    protected readonly catalog = new Catalog([this.notes]);

    protected override async open() {
      return new AsyncDisposableStack();
    }

    override changeSignals(streams: readonly Stream[]) {
      return filled(streams);
    }

    protected override async *extract() {
      yield { stream: 'notes', data: { id: 'kept' } };
    }
  }
  const source = new Notes();
  const destination = withWarehouse(
    new SQLiteDestination({
      path: join(scratch.path, 'data.sqlite'),
    }),
  );
  await new Pipeline({
    clock: globalThis,
    connections: [
      new Connection({
        name: 'notes',
        source,
        destination,
        steps: [new Copy(source.notes, destination.table('notes'))],
      }),
    ],
    history: new SQLiteSyncHistory(),
    admission: new SemaphoreSlim(1),
  }).run();
  // The connection of a load dies inside its commit, after SQLite spilled
  // the change to the write-ahead log.
  const killed = await new Command(
    process.execPath,
    [
      '--input-type=module',
      '-e',
      `import { open } from '@zukhruf/sqlite-open';
       const data = open(process.env.DATABASE);
       data.exec('PRAGMA cache_size = 1; BEGIN IMMEDIATE');
       data.exec("WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 20000) INSERT INTO raw_notes (id, loaded_at, committed_in, _elt_row_hash) SELECT 'lost-' || i, loaded_at, committed_in, _elt_row_hash FROM n, raw_notes");
       process.kill(process.pid, 'SIGKILL');`,
    ],
    {
      cwd: import.meta.dirname,
      env: { ...process.env, DATABASE: destination.path },
      clock: globalThis,
    },
  ).run({ signal: t.signal });
  assert.equal(killed.signal, 'SIGKILL', killed.stderr);

  assert.deepEqual(
    await shell(destination.path, 'SELECT id FROM notes', t.signal),
    {
      rows: [{ id: 'kept' }],
      stderr: '',
    },
  );
  assert.equal(readPassStatus(destination.path).pass?.state, 'succeeded');
  // The killed connection had spilled its change, which the reads skipped.
  assert.ok(statSync(`${destination.path}-wal`).size > 0);
});

test('readPassStatus of a path with no file reads no pass and no streams', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-passes-');

  assert.deepEqual(readPassStatus(join(scratch.path, 'data.sqlite')), {
    pass: null,
    streams: [],
  });
});

test("a pass that did not load says whether its failures are the user's to fix, as the source classifies them", async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-passes-');
  // What an SDK throws when macOS denies its store.
  class StoreDeniedError extends Error {}
  class Guarded extends LiveSource {
    override coverage() {
      return { description: 'test', selection: {} };
    }

    readonly identity = 'guarded';
    readonly guarded = stream('guarded');
    readonly broken = stream('broken');
    protected readonly catalog = new Catalog([this.guarded, this.broken]);
    failures: Record<string, Error> = {};
    opening: Error | null = null;

    override failureType(error: unknown) {
      return error instanceof StoreDeniedError ? 'config' : 'system';
    }

    protected override async open() {
      if (this.opening !== null) throw this.opening;
      return new AsyncDisposableStack();
    }

    override changeSignals(streams: readonly Stream[]) {
      return filled(streams);
    }

    protected override async *extract(configuration: CopyConfiguration) {
      const failure = this.failures[configuration.stream.name];
      if (failure !== undefined) throw failure;
      yield { stream: configuration.stream.name, data: { id: 'kept' } };
    }
  }
  const source = new Guarded();
  const destination = withWarehouse(
    new SQLiteDestination({
      path: join(scratch.path, 'data.sqlite'),
    }),
  );
  const history = new SQLiteSyncHistory();
  const pipeline = new Pipeline({
    clock: globalThis,
    connections: [
      new Connection({
        name: 'guarded',
        source,
        destination,
        steps: [
          new Copy(source.guarded, destination.table('guarded')),
          new Copy(source.broken, destination.table('broken')),
        ],
      }),
    ],
    history,
    admission: new SemaphoreSlim(1),
  });
  const pass = async () => {
    await pipeline.run().catch((error: unknown) => {
      if (!(error instanceof PipelineError)) throw error;
    });
    return readPassStatus(destination.path).pass;
  };

  source.failures = {
    guarded: new StoreDeniedError('The store is behind Full Disk Access.'),
    broken: new Error('The store is corrupt.'),
  };
  const both = await pass();
  const coverage = (
    await shell(
      destination.path,
      "SELECT stream, json_extract(value, '$.failure_type') AS failure_type FROM extraction_coverage, json_each(failures) WHERE attempt_id = (SELECT latest_attempt_id FROM sync_status) ORDER BY stream",
      t.signal,
    )
  ).rows;
  source.failures = { broken: new Error('The store is corrupt.') };
  const systemOnly = await pass();
  source.failures = {};
  source.opening = new StoreDeniedError(
    'The store is behind Full Disk Access.',
  );
  const unopened = await pass();
  source.opening = null;
  const loaded = await pass();

  assert.deepEqual([both?.state, both?.failureType], ['failed', 'config']);
  assert.deepEqual(coverage, [
    { stream: 'broken', failure_type: 'system' },
    { stream: 'guarded', failure_type: 'config' },
  ]);
  assert.deepEqual(
    [systemOnly?.state, systemOnly?.failureType],
    ['partial', 'system'],
  );
  assert.deepEqual(
    [unopened?.state, unopened?.failureType],
    ['failed', 'config'],
  );
  assert.deepEqual([loaded?.state, loaded?.failureType], ['succeeded', null]);
  assert.deepEqual(
    (
      await shell(
        destination.path,
        'SELECT status, failure_type FROM sync_attempts ORDER BY attempt_id',
        t.signal,
      )
    ).rows,
    [
      { status: 'failed', failure_type: 'config' },
      { status: 'partial', failure_type: 'system' },
      { status: 'failed', failure_type: 'config' },
      { status: 'succeeded', failure_type: null },
    ],
  );
});

test('each stream reads with the error of its latest attempt, which a later attempt that loads it clears', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-passes-');
  class Failing extends LiveSource {
    override coverage() {
      return { description: 'test', selection: {} };
    }

    readonly identity = 'failing';
    readonly kept = stream('kept');
    readonly broken = stream('broken');
    protected readonly catalog = new Catalog([this.kept, this.broken]);
    failure: Error | null = null;

    protected override async open() {
      return new AsyncDisposableStack();
    }

    override changeSignals(streams: readonly Stream[]) {
      return filled(streams);
    }

    protected override async *extract(configuration: CopyConfiguration) {
      if (configuration.stream.name === 'broken' && this.failure !== null)
        throw this.failure;
      yield { stream: configuration.stream.name, data: { id: 'kept' } };
    }
  }
  const source = new Failing();
  const destination = withWarehouse(
    new SQLiteDestination({
      path: join(scratch.path, 'data.sqlite'),
    }),
  );
  const pipeline = new Pipeline({
    clock: globalThis,
    connections: [
      new Connection({
        name: 'failing',
        source,
        destination,
        steps: [
          new Copy(source.kept, destination.table('kept')),
          new Copy(source.broken, destination.table('broken')),
        ],
      }),
    ],
    history: new SQLiteSyncHistory(),
    admission: new SemaphoreSlim(1),
  });
  const streams = async () => {
    await pipeline.run().catch((error: unknown) => {
      if (!(error instanceof PipelineError)) throw error;
    });
    return readPassStatus(destination.path).streams.map(
      ({ stream, state, error }) => [stream, state, error],
    );
  };

  source.failure = new Error('The store is corrupt.');
  const failed = await streams();
  source.failure = null;
  const loaded = await streams();

  assert.deepEqual(failed, [
    ['broken', 'failed', 'The store is corrupt.'],
    ['kept', 'succeeded', null],
  ]);
  assert.deepEqual(loaded, [
    ['broken', 'succeeded', null],
    ['kept', 'succeeded', null],
  ]);
});

test('each recorded failure keeps the causes its error chains, such as why a connection failed', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-passes-');
  // A real fetch to a port nobody listens on: undici's "fetch failed",
  // whose cause says the connection was refused.
  await using server = await new HttpServer(() => {}).serve(new TcpEndpoint());
  await server.close();
  const refused = await fetch(`${server.origin}/`).then(
    () => assert.fail('a closed port answered'),
    (error: unknown) => error,
  );
  assert.ok(Error.isError(refused), String(refused));
  class Fetching extends LiveSource {
    override coverage() {
      return { description: 'test', selection: {} };
    }

    readonly identity = 'fetching';
    readonly files = stream('files');
    protected readonly catalog = new Catalog([this.files]);
    failing: Error | null = null;
    opening: Error | null = null;

    protected override async open() {
      if (this.opening !== null) throw this.opening;
      return new AsyncDisposableStack();
    }

    override changeSignals(streams: readonly Stream[]) {
      return filled(streams);
    }

    protected override async *extract(configuration: CopyConfiguration) {
      if (this.failing !== null) throw this.failing;
      yield { stream: configuration.stream.name, data: { id: 'kept' } };
    }
  }
  const source = new Fetching();
  const destination = withWarehouse(
    new SQLiteDestination({
      path: join(scratch.path, 'data.sqlite'),
    }),
  );
  const history = new SQLiteSyncHistory();
  const pipeline = new Pipeline({
    clock: globalThis,
    connections: [
      new Connection({
        name: 'fetching',
        source,
        destination,
        steps: [new Copy(source.files, destination.table('files'))],
      }),
    ],
    history,
    admission: new SemaphoreSlim(1),
  });
  const failures = async () => {
    await assert.rejects(pipeline.run(), PipelineError);
    return (
      await shell(
        destination.path,
        "SELECT json_extract(value, '$.error') AS error, json_extract(value, '$.stacktrace') AS stacktrace FROM extraction_coverage, json_each(failures) WHERE attempt_id = (SELECT latest_attempt_id FROM sync_status)",
        t.signal,
      )
    ).rows;
  };

  source.failing = refused;
  const streamFailed = await failures();
  source.failing = null;
  source.opening = refused;
  const openFailed = await failures();

  // Each recorded one failure, whose stack trace holds the cause and its code.
  const failure = {
    error: 'fetch failed',
    held: [
      '[cause]: Error: connect ECONNREFUSED 127.0.0.1:',
      "code: 'ECONNREFUSED'",
    ],
  };
  assert.deepEqual(
    [streamFailed, openFailed].map((recorded) =>
      recorded.map(({ error, stacktrace }) => ({
        error,
        held: String(stacktrace).match(
          /\[cause\]: Error: connect ECONNREFUSED 127\.0\.0\.1:(?=\d)|code: 'ECONNREFUSED'/g,
        ),
      })),
    ),
    [[failure], [failure]],
  );
});

function stream(name: string) {
  return new Stream({
    name,
    jsonSchema: {
      description: 'One test record.',
      type: 'object',
      properties: { id: { description: 'Id of the record.', type: 'string' } },
      required: ['id'],
    },
    primaryKey: ['id'],
    supportedSyncModes: ['full_refresh'],
  });
}

test('a pass a killed process left running stays running, until a history that is the sole writer of its connection starts the next run', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-passes-');
  const path = join(scratch.path, 'data.sqlite');
  // A process that begins a pass of notes, then is killed while it reads.
  const pass = `
    const { SemaphoreSlim } = await import('@zukhruf/async');
    import { Catalog, Connection, Copy, Gauge, Pipeline, Source, Stream } from '@eltjs/elt';
    import { open } from '@zukhruf/sqlite-open';
    import { SQLiteDestination, SQLiteSyncHistory, warehouse } from ${JSON.stringify(pathToFileURL(join(import.meta.dirname, 'index.ts')).href)};
    class Hanging extends Source {
      identity = 'hanging';
      notes = new Stream({
        name: 'notes',
        jsonSchema: { type: 'object', description: 'A note.', properties: { id: { type: 'string', description: 'Note id.' } } },
        supportedSyncModes: ['full_refresh'],
      });
      catalog = new Catalog([this.notes]);
      coverage() { return { description: 'test', selection: {} }; }
      async upstream() { return { kind: 'live' }; }
      async open() { return new AsyncDisposableStack(); }
      changeSignals(streams) { return [{ gauge: new (class extends Gauge { async read() { return 0; } })(), streams, interval: 1000, timeout: 1000 }]; }
      async *extract() {
        yield { stream: 'notes', data: { id: 'n1' } };
        process.stdout.write('reading\\n');
        await new Promise(() => setInterval(() => {}, 1 << 30));
      }
    }
    const source = new Hanging();
    const destination = new SQLiteDestination({ path: process.env.DATABASE });
    { using database = open(destination.path); warehouse.apply(database, { rows: 'keep' }); }
    await new Pipeline({ admission: new SemaphoreSlim(1), clock: globalThis,
      connections: [new Connection({ name: 'notes', source, destination, steps: [new Copy(source.notes, destination.table('notes'))] })],
      history: new SQLiteSyncHistory(),
    }).run();
  `;
  const killed = await new Command(
    process.execPath,
    ['--input-type=module', '-e', pass],
    {
      cwd: import.meta.dirname,
      env: { ...process.env, DATABASE: path },
      clock: globalThis,
    },
  ).start({ stdin: 'ignore', stderr: 'inherit', ready: { line: 'reading' } });
  killed.signal('SIGKILL');
  await killed.ended;
  const source = new Finishing();
  const destination = withWarehouse(new SQLiteDestination({ path }));
  const connection = new Connection({
    name: 'notes',
    source,
    destination,
    steps: [new Copy(source.notes, destination.table('notes'))],
  });
  const attempts = () =>
    storedRows(
      path,
      'SELECT status, error, failure_type FROM sync_attempts ORDER BY attempt_id',
    );

  await new Pipeline({
    clock: globalThis,
    connections: [connection],
    history: new SQLiteSyncHistory(),
    admission: new SemaphoreSlim(1),
  }).run();
  const shared = attempts();
  await new Pipeline({
    clock: globalThis,
    connections: [connection],
    history: new SQLiteSyncHistory({ soleWriter: true }),
    admission: new SemaphoreSlim(1),
  }).run();
  const sole = attempts();

  const succeeded = { status: 'succeeded', error: null, failure_type: null };
  assert.deepEqual(shared, [
    { status: 'running', error: null, failure_type: null },
    succeeded,
  ]);
  assert.deepEqual(sole, [
    {
      status: 'failed',
      error: 'The process running this pass ended before the pass did',
      failure_type: 'system',
    },
    succeeded,
    succeeded,
  ]);
});

// A source of notes that loads one note and ends.
class Finishing extends LiveSource {
  override coverage() {
    return { description: 'test', selection: {} };
  }

  readonly identity = 'finishing';
  readonly notes = new Stream({
    name: 'notes',
    jsonSchema: {
      description: 'One notes record.',
      type: 'object',
      properties: { id: { description: 'Id of the record.', type: 'string' } },
    },
    supportedSyncModes: ['full_refresh'],
  });
  protected readonly catalog = new Catalog([this.notes]);

  protected override async open() {
    return new AsyncDisposableStack();
  }

  override changeSignals(streams: readonly Stream[]) {
    return filled(streams);
  }

  protected override async *extract(configuration: CopyConfiguration) {
    yield { stream: configuration.stream.name, data: { id: 'n1' } };
  }
}

test('a sync history dates each pass on the clock of its pipeline, not on the clock of the database', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-passes-');
  const clock = createClock(Date.parse('2001-02-03T04:05:06.000Z'));
  // Each read takes two seconds of the pipeline's clock.
  class Slow extends Finishing {
    protected override async *extract(configuration: CopyConfiguration) {
      clock.tick(2_000);
      yield* super.extract(configuration);
    }
  }
  const source = new Slow();
  const destination = withWarehouse(
    new SQLiteDestination({
      path: join(scratch.path, 'data.sqlite'),
    }),
  );
  const connection = new Connection({
    name: 'notes',
    source,
    destination,
    steps: [new Copy(source.notes, destination.table('notes'))],
  });
  const attempts = async () =>
    (
      await shell(
        destination.path,
        'SELECT connector, started_at, completed_at, status FROM sync_attempts ORDER BY attempt_id',
        t.signal,
      )
    ).rows;

  await new Pipeline({
    clock,
    connections: [connection],
    history: new SQLiteSyncHistory(),
    admission: new SemaphoreSlim(1),
  }).run();
  // A process begins a pass and is killed before the pass ends.
  clock.tick(1_000);
  await new SQLiteSyncHistory().begin(
    connection,
    connection.steps.map((copy) => ({ copy, coverage: source.coverage() })),
    new Date(clock.Date.now()),
  );
  clock.tick(1_000);
  await new Pipeline({
    clock,
    connections: [connection],
    history: new SQLiteSyncHistory({ soleWriter: true }),
    admission: new SemaphoreSlim(1),
  }).run();
  // A connection that copies one stream twice fails before it reads.
  clock.tick(1_000);
  await assert.rejects(
    new Pipeline({
      clock,
      connections: [
        new Connection({
          name: 'twice',
          source,
          destination,
          steps: [
            new Copy(source.notes, destination.table('notes'), {
              id: 'twice:notes',
              syncMode: 'full_refresh',
              destinationSyncMode: 'overwrite',
            }),
            new Copy(source.notes, destination.table('notes_again'), {
              id: 'twice:notes-again',
              syncMode: 'full_refresh',
              destinationSyncMode: 'overwrite',
            }),
          ],
        }),
      ],
      history: new SQLiteSyncHistory(),
      admission: new SemaphoreSlim(1),
    }).run(),
    TypeError,
  );

  assert.deepEqual(await attempts(), [
    {
      connector: 'notes',
      started_at: '2001-02-03T04:05:06.000Z',
      completed_at: '2001-02-03T04:05:08.000Z',
      status: 'succeeded',
    },
    {
      connector: 'notes',
      started_at: '2001-02-03T04:05:09.000Z',
      completed_at: '2001-02-03T04:05:10.000Z',
      status: 'failed',
    },
    {
      connector: 'notes',
      started_at: '2001-02-03T04:05:10.000Z',
      completed_at: '2001-02-03T04:05:12.000Z',
      status: 'succeeded',
    },
    {
      connector: 'twice',
      started_at: '2001-02-03T04:05:13.000Z',
      completed_at: '2001-02-03T04:05:13.000Z',
      status: 'failed',
    },
  ]);
});

test('a file that several connections load reads as one pass, which is only as good as its worst connection', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-passes-');
  // A source that loads one record, as current as its upstream says, and
  // fails or waits as the test tells it to.
  class Told extends Source {
    override coverage() {
      return { description: 'test', selection: {} };
    }

    readonly identity: string;
    readonly records = stream('records');
    protected readonly catalog = new Catalog([this.records]);
    upstreamAsOf: Date | null = null;
    failing: Error | null = null;
    // What a read does once it emitted its record.
    afterRead: () => Promise<void> = async () => {};

    constructor(identity: string) {
      super();
      this.identity = identity;
    }

    override async upstream(): Promise<Upstream> {
      return this.upstreamAsOf === null
        ? { kind: 'live' }
        : { kind: 'periodic', at: this.upstreamAsOf };
    }

    override failureType(error: unknown) {
      return error instanceof StoreDeniedError ? 'config' : 'system';
    }

    protected override async open() {
      if (this.failing !== null) throw this.failing;
      return new AsyncDisposableStack();
    }

    override changeSignals(streams: readonly Stream[]) {
      return filled(streams);
    }

    protected override async *extract(configuration: CopyConfiguration) {
      yield { stream: configuration.stream.name, data: { id: 'kept' } };
      await this.afterRead();
    }
  }
  // What an SDK throws when macOS denies its store.
  class StoreDeniedError extends Error {}
  // Named so that the sync_status row of notes comes first.
  const notes = new Told('notes');
  const tasks = new Told('tasks');
  const destination = withWarehouse(
    new SQLiteDestination({
      path: join(scratch.path, 'data.sqlite'),
    }),
  );
  const pipeline = new Pipeline({
    clock: globalThis,
    connections: [notes, tasks].map(
      (source) =>
        new Connection({
          name: source.identity,
          source,
          destination,
          steps: [
            new Copy(
              source.records,
              destination.table(`${source.identity}_records`),
            ),
          ],
        }),
    ),
    history: new SQLiteSyncHistory(),
    admission: new SemaphoreSlim(2),
  });
  const pass = async () => {
    await pipeline.run().catch((error: unknown) => {
      if (!(error instanceof PipelineError)) throw error;
    });
    return readPassStatus(destination.path).pass;
  };
  const attempts = async () =>
    (
      await shell(
        destination.path,
        'SELECT connector, started_at, completed_at, last_successful_sync_at FROM sync_status ORDER BY connector',
        t.signal,
      )
    ).rows;

  tasks.failing = new StoreDeniedError('Tasks are behind Full Disk Access.');
  const denied = await pass();
  const deniedStreams = readPassStatus(destination.path).streams;
  const deniedRows = await attempts();
  tasks.failing = new Error('The tasks store is corrupt.');
  notes.failing = new Error('The notes store is corrupt.');
  const broken = await pass();
  notes.failing = null;
  tasks.failing = new StoreDeniedError('Tasks are behind Full Disk Access.');
  await pass();
  notes.failing = new Error('The notes store is corrupt.');
  const mixed = await pass();
  tasks.failing = null;
  notes.failing = null;
  notes.upstreamAsOf = new Date('2026-10-02T00:00:00.000Z');
  tasks.upstreamAsOf = new Date('2026-10-01T00:00:00.000Z');
  const loaded = await pass();
  const loadedRows = await attempts();
  const reading = new Latch();
  const waiting = new Latch();
  tasks.afterRead = () => {
    reading.open();
    return waiting.wait();
  };
  // The pass of notes ends while tasks still reads.
  const notesEnded = new Latch();
  const hear = (message: unknown) => {
    if (message instanceof PassFinished && message.connection.source === notes)
      notesEnded.open();
  };
  passChannels.finish.subscribe(hear);
  const stop = new AbortController();
  const reason = new Error('stopped by the test');
  // A run that its signal stops rejects with the signal's reason.
  const running = assert.rejects(
    pipeline.run({ signal: stop.signal }),
    (error) => Object.is(error, reason),
  );
  let during;
  try {
    await Promise.all([reading.wait(), notesEnded.wait()]);
    during = readPassStatus(destination.path).pass;
  } finally {
    passChannels.finish.unsubscribe(hear);
    stop.abort(reason);
    waiting.open();
    await running;
  }
  const stopped = readPassStatus(destination.path).pass;

  assert.deepEqual(
    [denied?.state, denied?.failureType, denied?.error],
    [
      'partial',
      'config',
      'The following copies did not load completely: records: Tasks are behind Full Disk Access.',
    ],
  );
  assert.deepEqual(
    deniedStreams.map(
      ({ lastCompletedAt, lastSucceededAt, currency, ...outcome }) => ({
        ...outcome,
        loaded: lastSucceededAt !== null,
      }),
    ),
    [
      {
        connection: 'notes',
        stream: 'records',
        state: 'succeeded',
        error: null,
        loaded: true,
      },
      {
        connection: 'tasks',
        stream: 'records',
        state: 'failed',
        error: 'Tasks are behind Full Disk Access.',
        loaded: false,
      },
    ],
  );
  // Tasks never loaded, so it is current as of no time.
  assert.deepEqual(
    [denied?.lastSucceededAt, denied?.currentAsOf],
    [null, null],
  );
  assert.equal(
    denied?.startedAt,
    deniedRows.map((row) => String(row.started_at)).sort()[0],
  );
  assert.equal(
    denied?.completedAt,
    deniedRows
      .map((row) => String(row.completed_at))
      .sort()
      .at(-1),
  );
  assert.deepEqual(
    [broken?.state, broken?.failureType, broken?.error],
    [
      'failed',
      'system',
      'The following copies did not load completely: records: The notes store is corrupt.\nThe following copies did not load completely: records: The tasks store is corrupt.',
    ],
  );
  assert.deepEqual([mixed?.state, mixed?.failureType], ['failed', 'config']);
  assert.deepEqual(
    [loaded?.state, loaded?.failureType, loaded?.error],
    ['succeeded', null, null],
  );
  assert.equal(
    loaded?.lastSucceededAt,
    loadedRows.map((row) => String(row.last_successful_sync_at)).sort()[0],
  );
  assert.equal(loaded?.currentAsOf, '2026-10-01T00:00:00.000Z');
  assert.equal(during?.state, 'running');
  assert.deepEqual([stopped?.state, stopped?.failureType], ['cancelled', null]);
  assert.match(stopped?.error ?? '', /stopped by the test/);
});

test('a connection that copies one stream twice is recorded as a failed pass and published as one, with the reason that its validation gave', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-passes-');
  class Notes extends LiveSource {
    override coverage() {
      return { description: 'test', selection: {} };
    }

    readonly identity = 'notes';
    readonly notes = new Stream({
      name: 'notes',
      jsonSchema: {
        description: 'One notes record.',
        type: 'object',
        properties: {
          id: { description: 'Id of the record.', type: 'string' },
        },
      },
      supportedSyncModes: ['full_refresh'],
    });
    protected readonly catalog = new Catalog([this.notes]);

    protected override async open() {
      return new AsyncDisposableStack();
    }

    override changeSignals(streams: readonly Stream[]) {
      return filled(streams);
    }

    protected override async *extract() {
      yield { stream: 'notes', data: { id: 'never read' } };
    }
  }
  const source = new Notes();
  const destination = withWarehouse(
    new SQLiteDestination({
      path: join(scratch.path, 'data.sqlite'),
    }),
  );
  // A wiring mistake: one stream copied into two tables, which one read
  // cannot do, so the connection never reads.
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name: 'twice',
        source,
        destination,
        steps: [
          new Copy(source.notes, destination.table('notes'), {
            id: 'twice:notes',
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite',
          }),
          new Copy(source.notes, destination.table('notes_again'), {
            id: 'twice:notes-again',
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite',
          }),
        ],
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
  const why = 'Connection twice copies each stream once';
  const failed: unknown[] = [];
  const hear = (message: unknown) => {
    if (message instanceof PassFailed && message.connection.name === 'twice')
      failed.push(message.error);
  };
  passChannels.failure.subscribe(hear);

  try {
    await assert.rejects(pipeline.run(), new TypeError(why));
  } finally {
    passChannels.failure.unsubscribe(hear);
  }

  const { pass } = readPassStatus(destination.path);
  assert.deepEqual([pass?.state, pass?.error], ['failed', why]);
  // The failed attempt covers its stream once, through the first copy of it.
  assert.deepEqual(
    (
      await shell(
        destination.path,
        'SELECT stream, target_table, status FROM extraction_coverage WHERE attempt_id = (SELECT latest_attempt_id FROM sync_status)',
        t.signal,
      )
    ).rows,
    [{ stream: 'notes', target_table: 'notes', status: 'failed' }],
  );
  assert.deepEqual(failed, [new TypeError(why)]);
});

test('a copy that selects a key for a stream with its own key is declared, and the run refuses it before it reads and records why', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-passes-');
  class Notes extends LiveSource {
    override coverage() {
      return { description: 'test', selection: {} };
    }

    readonly identity = 'notes';
    readonly notes = stream('notes');
    protected readonly catalog = new Catalog([this.notes]);

    protected override async open() {
      return new AsyncDisposableStack();
    }

    override changeSignals(streams: readonly Stream[]) {
      return filled(streams);
    }

    protected override async *extract() {
      yield { stream: 'notes', data: { id: 'never read' } };
    }
  }
  const source = new Notes();
  const destination = withWarehouse(
    new SQLiteDestination({
      path: join(scratch.path, 'data.sqlite'),
    }),
  );
  // The declaration reads nothing of the stream's schema, so it builds; the
  // key of notes is ['id'], so a key that the copy selects is refused when
  // the run configures the copy.
  const keyed = new Copy(source.notes, destination.table('notes'), {
    syncMode: 'full_refresh',
    destinationSyncMode: 'overwrite_dedup',
    dedupPolicy: 'replace',
    primaryKey: ['id'],
  });
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name: 'keyed',
        source,
        destination,
        steps: [keyed],
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
  const why = 'Stream notes defines its own primary key; omit primaryKey';

  await assert.rejects(pipeline.run(), new TypeError(why));

  const { pass } = readPassStatus(destination.path);
  assert.deepEqual([pass?.state, pass?.error], ['failed', why]);
});

test('a source that does not describe its streams within ten minutes of the pipeline clock fails its connection for a transient reason, which the run asks again on the back-off of its retries, and the history records each attempt with its copy declared by name and modes', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-passes-');
  const clock = createClock(Date.parse('2001-02-03T04:05:06.000Z'));
  const asked = new Latch();
  // Whether the signal of each discovery had aborted when it began.
  const abortedAtStart: boolean[] = [];
  // A server that stops answering while the source describes its tables: the
  // discovery ends only when its signal aborts.
  class Stalled extends LiveSource {
    override coverage() {
      return { description: 'test', selection: {} };
    }

    readonly identity = 'stalled';
    protected readonly catalog = new Catalog([stream('notes')]);

    override async discover({
      signal,
    }: {
      readonly signal: AbortSignal;
    }): Promise<Catalog> {
      abortedAtStart.push(signal.aborted);
      asked.open();
      return untilAborted(Promise.withResolvers<never>().promise, signal);
    }

    protected override async open() {
      return new AsyncDisposableStack();
    }

    override changeSignals(streams: readonly Stream[]) {
      return filled(streams);
    }

    protected override async *extract() {
      yield { stream: 'notes', data: { id: 'never read' } };
    }
  }
  const destination = withWarehouse(
    new SQLiteDestination({
      path: join(scratch.path, 'data.sqlite'),
    }),
  );
  const running = new Pipeline({
    clock,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name: 'stalled',
        source: new Stalled(),
        destination,
        steps: [
          new Copy({ name: 'notes' }, destination.table('notes'), {
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite',
          }),
        ],
      }),
    ],
    admission: new SemaphoreSlim(1),
  }).run();
  const run: { settled: boolean } = { settled: false };
  const settle = () => {
    run.settled = true;
  };
  running.then(settle, settle);

  await asked.wait();
  await clock.tickAsync(10 * 60_000 - 1);
  assert.deepEqual([run.settled, abortedAtStart], [false, [false]]);
  while (!run.settled) await clock.tickAsync(60_000);

  const error = await running.then(
    () => assert.fail('the run resolved'),
    (error: unknown) => error,
  );
  assert.ok(error instanceof PipelineError, String(error));
  assert.deepEqual(
    error.results.map(({ copy, failures }) => [
      copy.from.name,
      failures.map(
        (failure) =>
          failure.error instanceof DOMException &&
          failure.error.name === 'TimeoutError' &&
          failure.error.message ===
            'Source stalled did not describe its streams within 10 minutes' &&
          failure.failureType,
      ),
    ]),
    [['notes', ['transient']]],
  );
  // Each attempt has a limit of its own.
  assert.deepEqual(abortedAtStart, [false, false, false, false, false]);
  assert.deepEqual(
    (
      await shell(
        destination.path,
        'SELECT a.status, a.failure_type, c.stream, c.sync_mode, c.destination_sync_mode, c.description, c.selection FROM sync_attempts AS a JOIN extraction_coverage AS c ON c.attempt_id = a.attempt_id',
        t.signal,
      )
    ).rows,
    Array.from({ length: 5 }, () => ({
      status: 'failed',
      failure_type: 'transient',
      stream: 'notes',
      sync_mode: 'full_refresh',
      destination_sync_mode: 'overwrite',
      description: null,
      selection: null,
    })),
  );
});

test('a source that cannot describe its streams fails only its own connection: the other connections of the run load, and the run rejects with a PipelineError', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-passes-');
  class Unreachable extends Error {}
  // A server that refuses its connection, a system failure, which a run does
  // not try again.
  class Down extends Finishing {
    override async discover(): Promise<Catalog> {
      throw new Unreachable('the server is down');
    }
  }
  const up = new Finishing();
  const down = new Down();
  const destination = withWarehouse(
    new SQLiteDestination({
      path: join(scratch.path, 'data.sqlite'),
    }),
  );
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name: 'down',
        source: down,
        destination,
        steps: [new Copy(down.notes, destination.table('down_notes'))],
      }),
      new Connection({
        name: 'up',
        source: up,
        destination,
        steps: [new Copy(up.notes, destination.table('up_notes'))],
      }),
    ],
    admission: new SemaphoreSlim(1),
  });

  const error = await pipeline.run().then(
    () => assert.fail('the run resolved'),
    (error: unknown) => error,
  );

  assert.ok(error instanceof PipelineError, String(error));
  assert.deepEqual(
    error.results.map(({ copy, count, failures }: CopyOutcome<SQLiteTable>) => [
      copy.to.name,
      count,
      failures.map(({ error, failureType }) => [String(error), failureType]),
    ]),
    [
      ['down_notes', 0, [['Error: the server is down', 'system']]],
      ['up_notes', 1, []],
    ],
  );
});

test('a copy whose stream does not support its sync mode, as a stream whose upstream lost its key, fails alone as config, and the other connections load', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-passes-');
  const destination = withWarehouse(
    new SQLiteDestination({
      path: join(scratch.path, 'data.sqlite'),
    }),
  );
  const lost = new Finishing();
  const kept = new Finishing();
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name: 'lost',
        source: lost,
        destination,
        steps: [
          new Copy({ name: 'notes' }, destination.table('lost_notes'), {
            id: 'lost/notes',
            syncMode: 'incremental',
            destinationSyncMode: 'append_dedup',
          }),
        ],
      }),
      new Connection({
        name: 'kept',
        source: kept,
        destination,
        steps: [new Copy(kept.notes, destination.table('kept_notes'))],
      }),
    ],
    admission: new SemaphoreSlim(1),
  });

  const error = await pipeline.run().then(
    () => assert.fail('the run resolved'),
    (error: unknown) => error,
  );

  assert.ok(error instanceof PipelineError, String(error));
  assert.deepEqual(
    error.results.map(({ copy, count, failures }: CopyOutcome<SQLiteTable>) => [
      copy.to.name,
      count,
      failures.map(({ error, failureType }) => [String(error), failureType]),
    ]),
    [
      [
        'lost_notes',
        0,
        [['TypeError: Stream notes does not support incremental', 'config']],
      ],
      ['kept_notes', 1, []],
    ],
  );
});

test('a copy that names a stream its source does not have fails alone as config, and the history records it by the declared name and modes, with no coverage, while the copies the source describes load', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-passes-');
  const source = new Finishing();
  const destination = withWarehouse(
    new SQLiteDestination({
      path: join(scratch.path, 'data.sqlite'),
    }),
  );
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name: 'notes',
        source,
        destination,
        steps: [
          new Copy(source.notes, destination.table('notes')),
          new Copy({ name: 'gone' }, destination.table('gone'), {
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite',
          }),
        ],
      }),
    ],
    admission: new SemaphoreSlim(1),
  });

  const error = await pipeline.run().then(
    () => assert.fail('the run resolved'),
    (error: unknown) => error,
  );

  assert.ok(error instanceof PipelineError, String(error));
  assert.deepEqual(
    error.results.map(({ copy, count, failures }) => [
      copy.from.name,
      count,
      failures.map(({ error, failureType }) => [String(error), failureType]),
    ]),
    [
      ['notes', 1, []],
      ['gone', 0, [['TypeError: Unknown stream: gone', 'config']]],
    ],
  );
  assert.deepEqual(
    (
      await shell(
        destination.path,
        'SELECT stream, target_table, sync_mode, destination_sync_mode, description, selection, status FROM extraction_coverage ORDER BY stream',
        t.signal,
      )
    ).rows,
    [
      {
        stream: 'gone',
        target_table: 'gone',
        sync_mode: 'full_refresh',
        destination_sync_mode: 'overwrite',
        description: null,
        selection: null,
        status: 'failed',
      },
      {
        stream: 'notes',
        target_table: 'notes',
        sync_mode: 'full_refresh',
        destination_sync_mode: 'overwrite',
        description: 'test',
        selection: '{}',
        status: 'succeeded',
      },
    ],
  );
});

test('a watch whose source failed to describe its streams for a transient reason yields that failed pass, asks the source again on the back-off of its retries, and then watches', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-passes-');
  const clock = createClock(Date.parse('2001-02-03T04:05:06.000Z'));
  class Unreachable extends Error {}
  let discoveries = 0;
  // A server that refuses the first connection of the watch.
  class Flaky extends Finishing {
    override async discover(): Promise<Catalog> {
      discoveries += 1;
      if (discoveries === 1) throw new Unreachable('the server is down');
      return this.catalog;
    }

    override failureType(error: unknown) {
      return error instanceof Unreachable
        ? ('transient' as const)
        : super.failureType(error);
    }
  }
  const source = new Flaky();
  const destination = withWarehouse(
    new SQLiteDestination({
      path: join(scratch.path, 'data.sqlite'),
    }),
  );
  const controller = new AbortController();
  const watch = new Pipeline({
    clock,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name: 'notes',
        source,
        destination,
        steps: [new Copy(source.notes, destination.table('notes'))],
      }),
    ],
    admission: new SemaphoreSlim(1),
  }).watch({ signal: controller.signal });
  try {
    // Each pass of the watch until one loads; a rejection ends the wait.
    const passes: (readonly string[])[] = [];
    const next = async () => {
      for (;;) {
        const event = await watch.next();
        if (event.done === true) return;
        if (event.value.kind !== 'pass') continue;
        const failures = event.value.outcomes.flatMap(({ failures }) =>
          failures.map(({ failureType }) => failureType),
        );
        passes.push(failures);
        if (failures.length === 0) return;
      }
    };
    const wait: {
      ended: 'loaded' | { readonly error: unknown } | undefined;
    } = { ended: undefined };
    next().then(
      () => {
        wait.ended = 'loaded';
      },
      (error: unknown) => {
        wait.ended = { error };
      },
    );
    while (wait.ended === undefined) await clock.tickAsync(1_000);

    assert.equal(wait.ended, 'loaded');
    assert.deepEqual([discoveries, passes], [2, [['transient'], []]]);
    assert.deepEqual(
      (
        await shell(
          destination.path,
          'SELECT a.status, a.failure_type, c.description FROM sync_attempts AS a JOIN extraction_coverage AS c ON c.attempt_id = a.attempt_id ORDER BY a.attempt_id',
          t.signal,
        )
      ).rows,
      [
        { status: 'failed', failure_type: 'transient', description: null },
        { status: 'succeeded', failure_type: null, description: 'test' },
      ],
    );
  } finally {
    controller.abort();
    await watch.return(undefined);
  }
});

// One record of the stream records, from a source of its own identity.
class Recording extends LiveSource {
  override coverage() {
    return { description: 'test', selection: {} };
  }

  readonly identity: string;
  readonly records = stream('records');
  protected readonly catalog = new Catalog([this.records]);

  constructor(identity: string) {
    super();
    this.identity = identity;
  }

  protected override async open() {
    return new AsyncDisposableStack();
  }

  override changeSignals(streams: readonly Stream[]) {
    return filled(streams);
  }

  protected override async *extract() {
    yield { stream: 'records', data: { id: this.identity } };
  }
}

// The failure type of each copy of a run that loads records into the SQLite
// file at path, with a history kept in a different store. The SQLite history
// writes the file of the destination, so a file that the destination cannot
// open or write is one that the history cannot record in either.
async function loadFailures(path: string) {
  const source = new Recording('records');
  // No host can apply the warehouse declaration to such a file either.
  const destination = new SQLiteDestination({ path });
  const failure = await new Pipeline({
    clock: globalThis,
    connections: [
      new Connection({
        name: 'records',
        source,
        destination,
        steps: [new Copy(source.records, destination.table('records'))],
      }),
    ],
    history: new ElsewhereHistory(),
    admission: new SemaphoreSlim(1),
  })
    .run()
    .then(
      () => assert.fail(`the load into ${path} succeeded`),
      (error: unknown) => error,
    );
  assert.ok(failure instanceof PipelineError, String(failure));
  return failure.results.flatMap(({ failures }) =>
    failures.map(({ failureType }) => failureType),
  );
}

class ElsewhereHistory extends SyncHistory<SQLiteTable> {
  protected override async recordChecks(): Promise<void> {}

  override async install(): Promise<void> {}

  // It records nothing, so it raises no error.
  override failureType(): FailureType {
    return 'config';
  }

  override async begin(): Promise<RecordedPass<SQLiteTable>> {
    return {
      finish: async () => {},
      fail: async () => {},
      [Symbol.asyncDispose]: async () => {},
    };
  }
}

test(
  'a load into a file that a person must set up, in a folder that is not there, a file that this process may not write or a file that is not a database, has the failure type config',
  {
    skip:
      process.platform === 'win32' || process.getuid?.() === 0
        ? 'the file mode must deny writes to this process'
        : false,
  },
  async () => {
    await using scratch = await new TemporaryFiles().directory('elt-passes-');
    // An empty file is an empty database to SQLite.
    const readOnly = join(scratch.path, 'read-only.sqlite');
    writeFileSync(readOnly, '');
    chmodSync(readOnly, 0o444);
    const text = join(scratch.path, 'text.sqlite');
    writeFileSync(text, 'not a database');

    assert.deepEqual(
      [
        await loadFailures(join(scratch.path, 'missing', 'data.sqlite')),
        await loadFailures(readOnly),
        await loadFailures(text),
      ],
      [['config'], ['config'], ['config']],
    );
  },
);

test('a load that a SQLite file refuses for another reason, such as a table that another source writes, has the failure type system in the sync history of the file', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-passes-');
  const destination = withWarehouse(
    new SQLiteDestination({
      path: join(scratch.path, 'data.sqlite'),
    }),
  );
  const run = (source: Recording) =>
    new Pipeline({
      clock: globalThis,
      connections: [
        new Connection({
          name: source.identity,
          source,
          destination,
          steps: [new Copy(source.records, destination.table('records'))],
        }),
      ],
      history: new SQLiteSyncHistory(),
      admission: new SemaphoreSlim(1),
    }).run();
  await run(new Recording('first'));

  await assert.rejects(run(new Recording('second')), PipelineError);

  assert.deepEqual(
    (
      await shell(
        destination.path,
        'SELECT connector, status, failure_type FROM sync_attempts ORDER BY attempt_id',
        t.signal,
      )
    ).rows,
    [
      { connector: 'first', status: 'succeeded', failure_type: null },
      { connector: 'second', status: 'failed', failure_type: 'system' },
    ],
  );
});

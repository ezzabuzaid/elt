import assert from 'node:assert/strict';
import { glob, readFile, rename } from 'node:fs/promises';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';

import { Latch, SemaphoreSlim, poll } from '@zukhruf/async';
import { Presence, TemporaryFiles } from '@zukhruf/fs';
import { test } from '@zukhruf/parameterized-test';
import { Command } from '@zukhruf/process';
import { open } from '@zukhruf/sqlite-open';

import {
  Catalog,
  type ChangeSignal,
  Connection,
  Copy,
  type CopyConfiguration,
  type CopyModes,
  Destination,
  type FailureType,
  Gauge,
  Pipeline,
  PipelineError,
  Source,
  type SourceMessage,
  Stream,
  type Upstream,
  WatchError,
  syncHistoryRelations,
} from '@eltjs/elt';

import {
  ParquetDestination,
  ParquetSyncHistory,
  type ParquetTable,
} from './index.ts';

const append: CopyModes = {
  syncMode: 'incremental',
  destinationSyncMode: 'append',
};
const overwrite: CopyModes = {
  syncMode: 'full_refresh',
  destinationSyncMode: 'overwrite',
};

const stream = (name: string) =>
  new Stream({
    name,
    jsonSchema: {
      type: 'object',
      properties: { id: { type: 'integer' } },
      required: ['id'],
    },
    supportedSyncModes: ['full_refresh', 'incremental'],
    sourceDefinedCursor: true,
  });

class DeniedError extends Error {}

// Tells a watch that the streams changed when the test raises it.
class Version extends Gauge<number> {
  #version = 0;

  raise() {
    this.#version += 1;
  }

  protected async read(): Promise<number> {
    return this.#version;
  }
}

type Read = () => AsyncGenerator<number>;

const ids = (...values: number[]): Read =>
  async function* () {
    yield* values;
  };

// A stream whose read fails after the ids.
const failing = (error: Error, ...values: number[]): Read =>
  async function* () {
    yield* values;
    throw error;
  };

// Reads the ids that the test gives for each stream now. An incremental read
// ends each id with a STATE.
class Shop extends Source {
  readonly identity = 'the shop';
  readonly products = stream('products');
  readonly events = stream('events');
  protected readonly catalog = new Catalog([this.products, this.events]);
  readonly version = new Version();
  reads: Readonly<Record<string, Read>> = {};
  // When the upstream of a stream was last current, for each that can tell.
  upstreamAsOf: Readonly<Record<string, Date>> = {};

  constructor(reads: Readonly<Record<string, Read>> = {}) {
    super();
    this.reads = reads;
  }

  override coverage({ name }: Stream) {
    return { description: `All ${name}.`, selection: { stream: name } };
  }

  override async upstream({ name }: Stream): Promise<Upstream> {
    const at = this.upstreamAsOf[name];
    return at === undefined ? { kind: 'live' } : { kind: 'periodic', at };
  }

  override failureType(error: unknown): FailureType {
    return error instanceof DeniedError ? 'config' : 'system';
  }

  override changeSignals(streams: readonly Stream[]): ChangeSignal[] {
    return [{ gauge: this.version, streams, interval: 5, timeout: 60_000 }];
  }

  protected override async open() {
    return new AsyncDisposableStack();
  }

  protected override async *extract({
    stream: { name },
    syncMode,
  }: CopyConfiguration): AsyncGenerator<SourceMessage> {
    for await (const id of this.reads[name]?.() ?? []) {
      yield { stream: name, data: { id } };
      if (syncMode === 'incremental')
        yield { type: 'STATE', stream: name, state: { read: id } };
    }
  }
}

// A lake folder that pipelines with the sync history load, and what a person
// reads in its state file.
class Lake {
  readonly path: string;

  constructor(path: string) {
    this.path = path;
  }

  pipeline(
    source: Source,
    copies: readonly { from: Stream; to: string; modes: CopyModes }[],
    connection = 'shop',
  ) {
    const destination = new ParquetDestination({ url: this.path });
    return new Pipeline({
      clock: globalThis,
      history: new ParquetSyncHistory(),
      connections: [
        new Connection({
          name: connection,
          source,
          destination,
          steps: copies.map(
            ({ from, to, modes }) =>
              new Copy(from, destination.table(to), { id: to, ...modes }),
          ),
        }),
      ],
      admission: new SemaphoreSlim(1),
    });
  }

  // One copy of the products, which each run replaces.
  products(source: Shop, connection?: string) {
    return this.pipeline(
      source,
      [{ from: source.products, to: 'products', modes: overwrite }],
      connection,
    );
  }

  // The products, and the events in a table of their own.
  both(source: Shop) {
    return this.pipeline(source, [
      { from: source.products, to: 'products', modes: overwrite },
      { from: source.events, to: 'events', modes: append },
    ]);
  }

  // Changes the state file behind the back of the package.
  damage(sql: string) {
    using database = open(join(this.path, '_elt/state.sqlite'));
    database.exec(sql);
  }

  read(sql: string) {
    using database = open(join(this.path, '_elt/state.sqlite'), {
      readOnly: true,
    });
    return database
      .prepare(sql)
      .all()
      .map((row) => ({ ...row }));
  }

  // How each pass of the folder ended, in order.
  passes() {
    return this.read(
      'SELECT connector, status, error, failure_type FROM sync_attempts ORDER BY attempt_id',
    );
  }

  // What the history keeps for the passes that run.
  presences() {
    return Array.fromAsync(glob('_elt/passes/*', { cwd: this.path }));
  }
}

const running = (connector: string) => ({
  connector,
  status: 'running',
  error: null,
  failure_type: null,
});
const succeeded = (connector: string) => ({
  connector,
  status: 'succeeded',
  error: null,
  failure_type: null,
});
const ended = (connector: string) => ({
  connector,
  status: 'failed',
  error: 'The process running this pass ended before the pass did',
  failure_type: 'system',
});

// A process that loads a table of its own in a pass of a connection. It tells
// 'ready' before it runs its pipeline, 'asked' once the history is installed
// and before the pass begins, and 'reading' once the pass reads, and waits for
// a line of stdin after each.
const passing = `
  import { createInterface } from 'node:readline';
  import { SemaphoreSlim } from '@zukhruf/async';
  import { Catalog, Connection, Copy, Pipeline, Source, Stream } from '@eltjs/elt';
  const { ParquetDestination, ParquetSyncHistory } = await import(process.env.DESTINATION);
  const { lake, connection, table } = JSON.parse(process.env.JOB);
  const lines = createInterface({ input: process.stdin })[Symbol.asyncIterator]();
  const tell = async (line) => { console.log(line); await lines.next(); };
  class Waiting extends Source {
    identity = 'waiting';
    stream = new Stream({
      name: 'waiting',
      jsonSchema: { type: 'object', properties: { id: { type: 'integer' } }, required: ['id'] },
      supportedSyncModes: ['full_refresh'],
    });
    catalog = new Catalog([this.stream]);
    coverage() { return { description: 'test', selection: {} }; }
    async upstream() { await tell('asked'); return { kind: 'live' }; }
    async open() { return new AsyncDisposableStack(); }
    changeSignals() { return []; }
    async *extract() {
      yield { stream: 'waiting', data: { id: 1 } };
      await tell('reading');
    }
  }
  const source = new Waiting();
  const destination = new ParquetDestination({ url: lake });
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new ParquetSyncHistory(),
    admission: new SemaphoreSlim(1),
    connections: [new Connection({ name: connection, source, destination, steps: [
      new Copy(source.stream, destination.table(table), { syncMode: 'full_refresh', destinationSyncMode: 'overwrite' }),
    ] })],
  });
  await tell('ready');
  await pipeline.run();
  process.exit(0);
`;

const start = (job: { lake: string; connection: string; table: string }) =>
  new Command(process.execPath, ['--input-type=module', '-e', passing], {
    cwd: import.meta.dirname,
    env: {
      ...process.env,
      DESTINATION: pathToFileURL(join(import.meta.dirname, 'index.ts')).href,
      JOB: JSON.stringify(job),
    },
    clock: globalThis,
  }).start({ stderr: 'inherit', ready: { line: 'ready' } });

type Passing = Awaited<ReturnType<typeof start>>;

const told = async (process: Passing, expected: string) => {
  for await (const line of process.lines()) if (line === expected) return;
  assert.fail(`the process ended before it told ${expected}`);
};

// Lets a process that is ready run its pipeline, until its pass reads.
const reading = async (process: Passing) => {
  process.stdin.write('go\ngo\n');
  await told(process, 'reading');
};

// How long a test waits for what it polls, in milliseconds, before it fails.
const waitLimit = 20_000;

const kill = async (process: Passing) => {
  process.signal('SIGKILL');
  await process.ended;
};

test('a complete pass shows what it declared and loaded, for each stream, under the names of elt', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(join(scratch.path, 'lake'));
  const source = new Shop({ products: ids(1, 2), events: ids(1, 2, 3) });

  await lake
    .pipeline(source, [
      { from: source.products, to: 'products', modes: overwrite },
      { from: source.events, to: 'shop_events', modes: append },
    ])
    .run();

  const [attempt] = lake.read('SELECT * FROM sync_attempts');
  assert.equal(attempt?.source, 'the shop');
  assert.ok(String(attempt.started_at) <= String(attempt.completed_at));
  assert.deepEqual(lake.passes(), [succeeded('shop')]);
  assert.deepEqual(
    lake.read(
      'SELECT stream, target_table, target_exists, sync_mode, destination_sync_mode, description, selection, status, written_count, deleted_count, failures FROM extraction_coverage ORDER BY stream',
    ),
    [
      {
        stream: 'events',
        target_table: 'shop_events',
        target_exists: 1,
        sync_mode: 'incremental',
        destination_sync_mode: 'append',
        description: 'All events.',
        selection: '{"stream":"events"}',
        status: 'succeeded',
        written_count: 3,
        deleted_count: 0,
        failures: '[]',
      },
      {
        stream: 'products',
        target_table: 'products',
        target_exists: 1,
        sync_mode: 'full_refresh',
        destination_sync_mode: 'overwrite',
        description: 'All products.',
        selection: '{"stream":"products"}',
        status: 'succeeded',
        written_count: 2,
        deleted_count: 0,
        failures: '[]',
      },
    ],
  );
  const { derived_status: _, ...relations } = syncHistoryRelations;
  assert.deepEqual(
    Object.fromEntries(
      lake
        .read("SELECT name FROM sqlite_schema WHERE type = 'view'")
        .map(({ name }) => [
          name,
          Object.keys(lake.read(`SELECT * FROM ${String(name)}`)[0] ?? {}),
        ]),
    ),
    Object.fromEntries(
      Object.values(relations).map(({ name, columns }) => [
        name,
        Object.keys(columns),
      ]),
    ),
  );
  assert.deepEqual(await lake.presences(), []);
});

test('a failed pass shows why each stream failed, whose failure it is, and what it committed before', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  const source = new Shop({
    products: failing(new DeniedError('no access to the products'), 1),
    events: failing(new Error('the events broke off'), 1, 2),
  });

  await assert.rejects(
    lake
      .pipeline(source, [
        { from: source.products, to: 'products', modes: overwrite },
        { from: source.events, to: 'events', modes: append },
      ])
      .run(),
    PipelineError,
  );

  const [pass] = lake.passes();
  assert.equal(pass?.status, 'partial');
  assert.equal(pass.failure_type, 'config');
  assert.match(String(pass.error), /no access to the products/);
  assert.match(String(pass.error), /the events broke off/);
  const streams = lake.read(
    `SELECT c.stream, c.status, c.written_count, c.target_exists, f.value ->> 'error' AS error, f.value ->> 'failure_type' AS failure_type
     FROM extraction_coverage c, json_each(c.failures) f ORDER BY c.stream`,
  );
  assert.deepEqual(streams, [
    {
      stream: 'events',
      status: 'partial',
      written_count: 2,
      target_exists: 1,
      error: 'the events broke off',
      failure_type: 'system',
    },
    {
      stream: 'products',
      status: 'failed',
      written_count: 0,
      target_exists: 0,
      error: 'no access to the products',
      failure_type: 'config',
    },
  ]);
});

test('a copy whose stream the source does not have fails with no coverage', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);

  await assert.rejects(
    lake
      .pipeline(new Shop(), [
        { from: stream('refunds'), to: 'refunds', modes: overwrite },
      ])
      .run(),
    PipelineError,
  );

  assert.deepEqual(
    lake.read(
      'SELECT stream, status, description, selection FROM extraction_coverage',
    ),
    [
      {
        stream: 'refunds',
        status: 'failed',
        description: null,
        selection: null,
      },
    ],
  );
  assert.equal(lake.passes()[0]?.failure_type, 'config');
});

test('the last success of a connection and of its stream stays when the next pass fails', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  const source = new Shop({ products: ids(1) });
  const status = () => ({
    connection: lake.read('SELECT * FROM sync_status')[0],
    stream: lake.read('SELECT * FROM stream_status')[0],
  });
  await lake.products(source).run();
  const before = status();
  source.reads = { products: failing(new Error('broken')) };

  await assert.rejects(lake.products(source).run(), PipelineError);

  const after = status();
  for (const [earlier, later] of [
    [before.connection, after.connection],
    [before.stream, after.stream],
  ]) {
    assert.equal(earlier?.status, 'succeeded');
    assert.equal(later?.status, 'failed');
    assert.notEqual(earlier.last_successful_sync_at, null);
    assert.equal(
      later.last_successful_sync_at,
      earlier.last_successful_sync_at,
    );
    assert.equal(later.last_successful_attempt_id, earlier.latest_attempt_id);
    assert.notEqual(later.latest_attempt_id, earlier.latest_attempt_id);
    assert.equal(later.current_as_of, earlier.current_as_of);
  }
});

const olderTime = new Date('2026-01-02T03:04:05.678Z');
const newerTime = new Date('2026-01-03T03:04:05.678Z');

test('a stream is current as of when its source says that its upstream was, and a connection as of its oldest stream', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  const source = new Shop({ products: ids(1), events: ids(1) });
  source.upstreamAsOf = { products: olderTime, events: newerTime };

  await lake.both(source).run();

  assert.deepEqual(
    lake.read('SELECT stream, current_as_of FROM stream_status'),
    [
      { stream: 'events', current_as_of: newerTime.toISOString() },
      { stream: 'products', current_as_of: olderTime.toISOString() },
    ],
  );
  assert.deepEqual(lake.read('SELECT current_as_of FROM sync_status'), [
    { current_as_of: olderTime.toISOString() },
  ]);
});

test('a connection is current as of no time while one of its streams never succeeded', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  const source = new Shop({
    products: ids(1),
    events: failing(new Error('broken')),
  });
  source.upstreamAsOf = { products: olderTime };

  await assert.rejects(lake.both(source).run(), PipelineError);

  assert.deepEqual(
    lake.read('SELECT stream, current_as_of FROM stream_status'),
    [
      { stream: 'events', current_as_of: null },
      { stream: 'products', current_as_of: olderTime.toISOString() },
    ],
  );
  assert.deepEqual(lake.read('SELECT current_as_of FROM sync_status'), [
    { current_as_of: null },
  ]);
});

test('a stream is current as of the start of its pass when its source tells a later time', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  const source = new Shop({ products: ids(1) });
  source.upstreamAsOf = { products: new Date('2999-01-01T00:00:00.000Z') };

  await lake.products(source).run();

  const [status] = lake.read('SELECT * FROM stream_status');
  assert.equal(status?.current_as_of, status?.started_at);
  assert.equal(status?.status, 'succeeded');
});

// A shop whose upstream was last current long ago when a pass asks, and is
// current from the end of the read. So only a check makes the products current
// as of the end of their pass or later, however short the pass is.
const currentOnceRead = () => {
  const source = new Shop({
    async *products() {
      yield 1;
      source.upstreamAsOf = {};
    },
  });
  source.upstreamAsOf = { products: olderTime };
  return source;
};

// Watches the products until their first pass ended and a check after it is
// recorded.
const watchUntilChecked = async (lake: Lake) => {
  const controller = new AbortController();
  const watching = lake
    .products(currentOnceRead())
    .watch({ signal: controller.signal });
  try {
    await watching.next();
    const checked = await poll(
      async () =>
        lake.read(
          'SELECT 1 FROM stream_status WHERE current_as_of >= completed_at',
        ).length === 1 || undefined,
      {
        interval: 5,
        clock: globalThis,
        signal: undefined,
        deadline: performance.now() + waitLimit,
      },
    );
    assert.ok(checked, 'no check of the products was recorded after the pass');
  } finally {
    controller.abort();
    await watching.return(undefined);
  }
};

test('under a watch, a check that finds a stream unchanged moves the time that it is current as of', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);

  await watchUntilChecked(lake);

  assert.deepEqual(lake.passes(), [succeeded('shop')]);
});

test('a later check of a stream replaces the one before', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  await watchUntilChecked(lake);

  // One watch records a check at most once a minute, and a new one at once.
  await watchUntilChecked(lake);

  assert.deepEqual(lake.passes(), [succeeded('shop'), succeeded('shop')]);
});

test('a change signal that cannot be made is recorded as a failed pass of the streams that it stopped', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  const source = new Shop();
  source.changeSignals = () => {
    throw new DeniedError('no access to the changes');
  };

  await assert.rejects(
    lake
      .products(source)
      .watch({ signal: new AbortController().signal })
      .next(),
    WatchError,
  );

  assert.deepEqual(lake.passes(), [
    {
      connector: 'shop',
      status: 'failed',
      error: 'no access to the changes',
      failure_type: 'config',
    },
  ]);
  assert.deepEqual(
    lake.read(
      `SELECT c.stream, c.status, f.value ->> 'error' AS error, f.value ->> 'failure_type' AS failure_type
       FROM extraction_coverage c, json_each(c.failures) f`,
    ),
    [
      {
        stream: 'products',
        status: 'failed',
        error: 'no access to the changes',
        failure_type: 'config',
      },
    ],
  );
  assert.deepEqual(await lake.presences(), []);
});

test('a pass whose process was killed is recorded as failed when the next run of its connection starts, before it reads', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  await using process = await start({
    lake: lake.path,
    connection: 'shop',
    table: 'waiting',
  });
  await reading(process);
  await kill(process);
  const killed = lake.passes();
  const left = await lake.presences();
  const source = new Shop({ products: ids(1) });
  // The pipeline asks this after it installed the history and before it begins
  // the pass.
  let started: unknown;
  source.upstream = async () => {
    started = lake.passes();
    return { kind: 'live' };
  };

  await lake.products(source).run();

  assert.deepEqual(killed, [running('shop')]);
  assert.equal(left.length, 1);
  assert.deepEqual(started, [ended('shop')]);
  assert.deepEqual(lake.passes(), [ended('shop'), succeeded('shop')]);
  assert.deepEqual(
    lake.read(
      `SELECT c.status, c.failures ->> '$[0].error' AS error FROM extraction_coverage c WHERE c.stream = 'waiting'`,
    ),
    [{ status: 'failed', error: ended('shop').error }],
  );
  assert.deepEqual(await lake.presences(), []);
});

test('a pass whose process was killed stays running through a run of another connection, and the next run of its own records it as failed', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  await using process = await start({
    lake: lake.path,
    connection: 'shop',
    table: 'waiting',
  });
  await reading(process);
  await kill(process);

  await lake.products(new Shop({ products: ids(1) }), 'another').run();
  const others = lake.passes();
  const source = new Shop({ events: ids(1) });
  await lake
    .pipeline(source, [{ from: source.events, to: 'events', modes: overwrite }])
    .run();

  assert.deepEqual(others, [running('shop'), succeeded('another')]);
  assert.deepEqual(lake.passes(), [
    ended('shop'),
    succeeded('another'),
    succeeded('shop'),
  ]);
});

test('under a watch, a pass whose outcome could not be recorded is recorded as failed when the next pass begins', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  // Damage on purpose: the state file refuses the outcome of the first pass.
  const source = new Shop({
    async *products() {
      yield 1;
      lake.damage(
        `CREATE TRIGGER "refuse" BEFORE UPDATE ON "_elt_sync_attempts" BEGIN SELECT RAISE(ABORT, 'refused by the test'); END`,
      );
    },
  });
  const controller = new AbortController();
  const watching = lake.products(source).watch({ signal: controller.signal });
  try {
    await watching.next();
    const unrecorded = lake.passes();
    lake.damage('DROP TRIGGER "refuse"');
    source.reads = { products: ids(1) };
    source.version.raise();

    await watching.next();

    assert.deepEqual(unrecorded, [running('shop')]);
    assert.deepEqual(lake.passes(), [ended('shop'), succeeded('shop')]);
  } finally {
    controller.abort();
    await watching.return(undefined);
  }
});

test('a pass that could not begin leaves no presence', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  const source = new Shop({ products: ids(1) });
  // Damage on purpose, once the history is installed: the state file refuses
  // the attempt.
  source.upstream = async () => {
    lake.damage(
      `CREATE TRIGGER "refuse" BEFORE INSERT ON "_elt_sync_attempts" BEGIN SELECT RAISE(ABORT, 'refused by the test'); END`,
    );
    return { kind: 'live' };
  };

  await assert.rejects(lake.products(source).run(), /refused by the test/);

  assert.deepEqual(lake.passes(), []);
  assert.deepEqual(await lake.presences(), []);
});

test('a pass holds its presence before its attempt is recorded', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  await using process = await start({
    lake: lake.path,
    connection: 'shop',
    table: 'waiting',
  });
  process.stdin.write('go\n');
  await told(process, 'asked');
  using state = open(join(lake.path, '_elt/state.sqlite'));
  state.exec('BEGIN IMMEDIATE');

  // The pass now begins, and cannot record its attempt while the test has the
  // lock of the state file.
  process.stdin.write('go\n');
  const held = await poll(
    async () =>
      (await lake.presences()).some(
        (file) => Presence.check(join(lake.path, file)) === 'present',
      ) || undefined,
    {
      interval: 5,
      clock: globalThis,
      signal: undefined,
      deadline: performance.now() + waitLimit,
    },
  );
  const before = lake.passes();
  state.exec('ROLLBACK');
  await told(process, 'reading');
  const during = lake.passes();
  process.stdin.write('go\n');
  await process.ended;

  assert.ok(held, 'the pass held no presence while it waited for the lock');
  assert.deepEqual(before, []);
  assert.deepEqual(during, [running('shop')]);
  assert.deepEqual(lake.passes(), [succeeded('shop')]);
});

test('a state file that another connection keeps locked is a transient failure of the history', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const path = join(scratch.path, 'state.sqlite');
  using holder = open(path);
  holder.exec('BEGIN IMMEDIATE');
  using waiting = open(path, { timeout: 0 });

  assert.throws(
    () => waiting.exec('BEGIN IMMEDIATE'),
    (error) => new ParquetSyncHistory().failureType(error) === 'transient',
  );
});

test('a pass that another process runs stays running while a run of the same connection starts and ends, and then records its own outcome', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  await using process = await start({
    lake: lake.path,
    connection: 'shop',
    table: 'waiting',
  });
  await reading(process);

  await lake.products(new Shop({ products: ids(1) })).run();
  const during = lake.passes();
  process.stdin.write('go\n');
  await process.ended;

  assert.deepEqual(during, [running('shop'), succeeded('shop')]);
  assert.deepEqual(lake.passes(), [succeeded('shop'), succeeded('shop')]);
  assert.deepEqual(await lake.presences(), []);
});

test('a pass that this process runs stays running while another run of its connection starts', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  const started = new Latch();
  const released = new Latch();
  const slow = new Shop({
    async *events() {
      yield 1;
      started.open();
      await released.wait();
    },
  });
  const first = lake
    .pipeline(slow, [{ from: slow.events, to: 'events', modes: overwrite }])
    .run();
  await started.wait();

  await lake.products(new Shop({ products: ids(1) })).run();
  const during = lake.passes();
  released.open();
  await first;

  assert.deepEqual(during, [running('shop'), succeeded('shop')]);
  assert.deepEqual(lake.passes(), [succeeded('shop'), succeeded('shop')]);
});

test('processes that start at once on a lake folder with no history all make it and record their passes', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  // Makes the state file and no history, so the processes meet at its install.
  await lake.products(new Shop()).clear();
  const names = ['a', 'b', 'c', 'd', 'e', 'f'];
  await using stack = new AsyncDisposableStack();
  const processes = await Promise.all(
    names.map(async (name) =>
      stack.use(
        await start({ lake: lake.path, connection: name, table: name }),
      ),
    ),
  );

  // One line for each thing that a process tells, so none of them waits.
  for (const { stdin } of processes) stdin.write('go\ngo\ngo\n');
  await Promise.all(processes.map((process) => process.ended));

  assert.deepEqual(
    lake
      .passes()
      .toSorted((left, right) =>
        String(left.connector).localeCompare(String(right.connector)),
      ),
    names.map(succeeded),
  );
});

test('target_exists says whether the commits gave the table files, for each pass that declared it', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  const source = new Shop({ products: failing(new Error('broken')) });
  const pipeline = lake.pipeline(source, [
    { from: source.products, to: 'Products', modes: overwrite },
  ]);
  const exists = () =>
    lake
      .read('SELECT target_exists FROM extraction_coverage ORDER BY attempt_id')
      .map(({ target_exists }) => target_exists);
  await assert.rejects(pipeline.run(), PipelineError);
  const before = exists();
  source.reads = { products: ids(1) };

  await pipeline.run();
  const loaded = exists();
  await pipeline.clear();

  assert.deepEqual(before, [0]);
  assert.deepEqual(loaded, [1, 1]);
  assert.deepEqual(exists(), [0, 0]);
});

test('target_exists is 0 for a table that a copy committed to with no rows, beside a table with files', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);

  await lake.both(new Shop({ products: ids(1), events: ids() })).run();

  assert.deepEqual(
    lake.read(
      'SELECT stream, status, target_exists FROM extraction_coverage ORDER BY stream',
    ),
    [
      { stream: 'events', status: 'succeeded', target_exists: 0 },
      { stream: 'products', status: 'succeeded', target_exists: 1 },
    ],
  );
});

test('a lake folder that moved keeps its history, which names no absolute path', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const old = new Lake(join(scratch.path, 'old'));
  await old.products(new Shop({ products: ids(1) })).run();
  const state = await readFile(join(old.path, '_elt/state.sqlite'));
  const moved = new Lake(join(scratch.path, 'moved'));

  await rename(old.path, moved.path);
  await moved.products(new Shop({ products: ids(2) })).run();

  assert.deepEqual(moved.passes(), [succeeded('shop'), succeeded('shop')]);
  assert.equal(state.includes(scratch.path), false);
});

test('a history whose tables are gone stops a watch, since only its next install brings them back', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  const source = new Shop({
    async *products() {
      yield 1;
      using state = open(join(lake.path, '_elt/state.sqlite'));
      state.exec('DROP TABLE "_elt_extraction_coverage"');
    },
  });

  const controller = new AbortController();
  const watching = lake.products(source).watch({ signal: controller.signal });

  try {
    await assert.rejects(watching.next(), {
      code: 'ERR_SQLITE_ERROR',
      message: /_elt_extraction_coverage/,
    });
  } finally {
    controller.abort();
    await watching.return(undefined);
  }
});

// A destination of another package, which the pipeline must not reach.
class Elsewhere extends Destination<ParquetTable, 'sqlite'> {
  readonly supportedDestinationSyncModes = ['overwrite'] as const;

  override location(): string {
    return 'elsewhere';
  }

  override createWriter(): never {
    throw new Error('not reached');
  }

  override load(): never {
    throw new Error('not reached');
  }

  override checkpoints(): never {
    throw new Error('not reached');
  }

  override failureType(): FailureType {
    return 'system';
  }
}

test('a connection with another destination is refused, before the lake folder of the other connection is made', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const source = new Shop();
  const { products } = source;
  const destination = new ParquetDestination({
    url: join(scratch.path, 'lake'),
  });
  const table = destination.table('products');
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new ParquetSyncHistory(),
    connections: [
      new Connection({
        name: 'valid',
        source,
        destination,
        steps: [new Copy(products, table, overwrite)],
      }),
      new Connection({
        name: 'shop',
        source,
        destination: new Elsewhere(),
        steps: [new Copy(products, table, overwrite)],
      }),
    ],
    admission: new SemaphoreSlim(1),
  });

  await assert.rejects(pipeline.run(), {
    name: 'TypeError',
    message:
      'Connection shop: Parquet sync history records Parquet destinations only',
  });

  assert.deepEqual(await Array.fromAsync(glob('*', { cwd: scratch.path })), []);
});

test('a stream that its connection no longer copies leaves the status, whose current_as_of moves on without it, while the history keeps its attempts', async () => {
  await using folder = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(folder.path);
  const shop = new Shop({ products: ids(1), events: ids(1) });
  const streams = 'SELECT stream FROM stream_status ORDER BY stream';

  await lake.both(shop).run();
  const both = lake.read(streams);
  await lake.products(shop).run();

  assert.deepEqual(both, [{ stream: 'events' }, { stream: 'products' }]);
  assert.deepEqual(lake.read(streams), [{ stream: 'products' }]);
  assert.deepEqual(
    lake.read(
      'SELECT current_as_of = started_at AS as_of_the_last_pass FROM sync_status',
    ),
    [{ as_of_the_last_pass: 1 }],
  );
  assert.deepEqual(
    lake.read(
      'SELECT stream FROM extraction_coverage ORDER BY attempt_id, stream',
    ),
    [{ stream: 'events' }, { stream: 'products' }, { stream: 'products' }],
  );
});

test('stream_status has when the newest ended attempt of a stream ended, so a first try that runs differs from a try after a failure', async () => {
  await using folder = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(folder.path);
  const seen: unknown[] = [];
  const look = (then: Read): Read =>
    async function* () {
      seen.push(
        ...lake.read(
          'SELECT status, last_completed_at IS NULL AS first_try FROM stream_status',
        ),
      );
      yield* then();
    };

  await assert.rejects(
    lake
      .products(
        new Shop({ products: look(failing(new Error('The shop broke'))) }),
      )
      .run(),
    PipelineError,
  );
  await lake.products(new Shop({ products: look(ids(1)) })).run();

  assert.deepEqual(seen, [
    { status: 'running', first_try: 1 },
    { status: 'running', first_try: 0 },
  ]);
  assert.deepEqual(
    lake.read(
      'SELECT status, last_completed_at = completed_at AS of_this_try FROM stream_status',
    ),
    [{ status: 'succeeded', of_this_try: 1 }],
  );
});

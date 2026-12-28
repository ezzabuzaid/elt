import assert from 'node:assert/strict';
import { join } from 'node:path';
import { test } from 'node:test';

import { Latch, SemaphoreSlim } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { Command } from '@zukhruf/process';
import { open } from '@zukhruf/sqlite-open';
import { waitFor } from '@zukhruf/testing/async';

import {
  Catalog,
  Connection,
  Copy,
  type CopyConfiguration,
  DerivedDataset,
  type FailureType,
  Gauge,
  type LoadedRow,
  Pipeline,
  type Reads,
  Source,
  Stream,
  UniformRule,
  type Upstream,
} from '@eltjs/elt';

import {
  ComputedDataset,
  SQLiteDestination,
  SQLiteSyncHistory,
  type SQLiteTable,
  View,
} from './index.ts';
import { jsonRows } from './testing/json-rows.ts';
import { withWarehouse } from './testing/warehouse.ts';

// The upstream of a test source, which the test fills before it reads: a
// watch finds it changed at its first check and unchanged after.
class Filled extends Gauge<number> {
  protected async read(): Promise<number> {
    return 0;
  }
}

// A long pass: the notes of first and a checkpoint, then those of second
// and a checkpoint once rest opens, as a crawl that commits its first pages
// long before its last. Each run waits on the latch rest is then.
class Notes extends Source {
  readonly identity = 'notes';
  rest = new Latch();
  first: readonly string[] = ['n1'];
  second: readonly string[] = ['n2'];
  readonly notes = new Stream({
    name: 'notes',
    jsonSchema: {
      type: 'object',
      description: 'A note.',
      properties: { id: { type: 'string', description: 'Note id.' } },
      required: ['id'],
    },
    primaryKey: ['id'],
    supportedSyncModes: ['incremental'],
    sourceDefinedCursor: true,
  });
  protected readonly catalog = new Catalog([this.notes]);

  override coverage() {
    return { description: 'test', selection: {} };
  }

  override async upstream(): Promise<Upstream> {
    return { kind: 'live' };
  }

  protected override async open() {
    return new AsyncDisposableStack();
  }

  override changeSignals(streams: readonly Stream[]) {
    return [{ gauge: new Filled(), streams, interval: 1000, timeout: 1000 }];
  }

  protected override async *extract(configuration: CopyConfiguration) {
    const stream = configuration.stream.name;
    const { rest, first, second } = this;
    for (const id of first) yield { stream, data: { id } };
    yield { type: 'STATE' as const, stream, state: { read: 1 } };
    await rest.wait();
    for (const id of second) yield { stream, data: { id } };
    yield { type: 'STATE' as const, stream, state: { read: 2 } };
  }
}

const loud = {
  loud: { description: 'The id in capitals.', type: 'text' },
} as const;

// Each note's id in capitals; it fails on the ids in failing, as a model
// that refuses, holds an id until its latch in holding opens, and records
// each id it is called with; a call whose signal aborted while it held
// throws, as a model call that the stop ended.
class Shout extends UniformRule<string, typeof loud, readonly ['id']> {
  readonly failing = new Set<string>();
  readonly holding = new Map<string, Latch>();
  readonly calls: string[] = [];
  readonly key = { name: 'id', description: 'Note id.' };
  readonly output = loud;
  readonly batch = 1;
  readonly concurrency = 1;
  readonly reads = ['id'] as const;

  read(row: LoadedRow<'id'>) {
    return { key: String(row.id), input: String(row.id) };
  }

  async madeBy() {
    return 'shout-v1';
  }

  async compute(inputs: readonly string[], signal?: AbortSignal) {
    this.calls.push(...inputs);
    for (const input of inputs) await this.holding.get(input)?.wait();
    signal?.throwIfAborted();
    return inputs.map((input) =>
      this.failing.has(input)
        ? { error: 'the model refused' }
        : { value: { loud: input.toUpperCase() } },
    );
  }
}

function notesPipeline(directory: string) {
  const source = new Notes();
  const shout = new Shout();
  const destination = withWarehouse(
    new SQLiteDestination({
      path: join(directory, 'data.sqlite'),
    }),
  );
  const target = destination.table('notes');
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name: 'notes',
        source,
        destination,
        steps: [
          new Copy(source.notes, target, {
            id: 'notes',
            syncMode: 'incremental',
            destinationSyncMode: 'append_dedup',
          }),
        ],
      }),
    ],
    derived: [
      new ComputedDataset({
        into: destination,
        name: 'shouts',
        description: 'Each note id in capitals.',
        from: [target],
        compute: shout,
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
  // What a reader such as the sqlite3 shell that agents read with finds in
  // shouts.
  const shouts = (signal: AbortSignal) =>
    shell(
      destination.path,
      'SELECT id, status, loud FROM shouts ORDER BY id',
      signal,
    );
  // How the history recorded each pass.
  const passes = (signal: AbortSignal) =>
    shell(destination.path, 'SELECT status FROM sync_attempts', signal);
  return { source, shout, pipeline, shouts, passes };
}

// A reader such as the sqlite3 shell agents read with, in another process:
// read-only, and with an untrusted schema, as the shell keeps it. It reads
// through node:sqlite, as macOS /usr/bin/sqlite3 3.54.0 cannot open read-only
// a write-ahead log file whose -shm is gone (#8222). A read that fails, such
// as of a table no pass made yet, prints nothing and reads as no rows, as it
// did with the shell.
async function shell(database: string, sql: string, signal: AbortSignal) {
  const { stdout } = await new Command(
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
  return stdout === '' ? [] : jsonRows(stdout);
}

test('during a long run, a computed dataset holds the outputs of the rows the first checkpoint committed before the pass ends', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-derived-');
  const { source, pipeline, shouts } = notesPipeline(scratch.path);

  const run = pipeline.run();
  try {
    await waitFor(
      async () => {
        assert.deepEqual(await shouts(t.signal), [
          { id: 'n1', status: 'computed', loud: 'N1' },
        ]);
      },
      { signal: t.signal, interval: 10 },
    );
  } finally {
    source.rest.open();
    await run;
  }

  assert.deepEqual(await shouts(t.signal), [
    { id: 'n1', status: 'computed', loud: 'N1' },
    { id: 'n2', status: 'computed', loud: 'N2' },
  ]);
});

test('under a watch, a consumer reads the outputs of the rows the first checkpoint committed before the watch yields the pass', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-derived-');
  const { source, pipeline, shouts } = notesPipeline(scratch.path);
  const controller = new AbortController();
  const watching = pipeline.watch({ signal: controller.signal });

  const first = watching.next();
  try {
    await waitFor(
      async () => {
        assert.deepEqual(await shouts(t.signal), [
          { id: 'n1', status: 'computed', loud: 'N1' },
        ]);
      },
      { signal: t.signal, interval: 10 },
    );
  } finally {
    source.rest.open();
    await first;
    controller.abort();
    await watching.return(undefined);
  }

  assert.deepEqual(await shouts(t.signal), [
    { id: 'n1', status: 'computed', loud: 'N1' },
    { id: 'n2', status: 'computed', loud: 'N2' },
  ]);
});

test('a row that fails during a pass is tried again only by the refresh after the next pass, as each pass tries it once', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-derived-');
  const { source, shout, pipeline, shouts } = notesPipeline(scratch.path);
  shout.failing.add('n1');
  const first = pipeline.run();
  try {
    await waitFor(
      async () => {
        assert.deepEqual(await shouts(t.signal), [
          { id: 'n1', status: 'failed', loud: null },
        ]);
      },
      { signal: t.signal, interval: 10 },
    );
  } finally {
    source.rest.open();
    await first;
  }
  const triedInFirst = shout.calls.filter((id) => id === 'n1').length;
  const failedAfterFirst = (await shouts(t.signal))[0];
  shout.failing.clear();
  source.rest = new Latch();
  source.first = ['n1', 'n3'];

  const second = pipeline.run();
  try {
    // n3 is new, so a refresh during the pass makes it; n1 waits.
    await waitFor(
      async () => {
        assert.deepEqual(
          (await shouts(t.signal)).map(({ id, status }) => [id, status]),
          [
            ['n1', 'failed'],
            ['n2', 'computed'],
            ['n3', 'computed'],
          ],
        );
      },
      { signal: t.signal, interval: 10 },
    );
  } finally {
    source.rest.open();
    await second;
  }

  assert.equal(triedInFirst, 1);
  assert.deepEqual(failedAfterFirst, {
    id: 'n1',
    status: 'failed',
    loud: null,
  });
  assert.deepEqual(await shouts(t.signal), [
    { id: 'n1', status: 'computed', loud: 'N1' },
    { id: 'n2', status: 'computed', loud: 'N2' },
    { id: 'n3', status: 'computed', loud: 'N3' },
  ]);
  assert.deepEqual(
    shout.calls.filter((id) => id === 'n1'),
    ['n1', 'n1'],
  );
});

test('a run that its signal stops after its pass, while a refresh reads, resolves as its pass did and keeps what it committed', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-derived-');
  const { source, shout, pipeline, shouts, passes } = notesPipeline(
    scratch.path,
  );
  const held = new Latch();
  shout.holding.set('n1', held);
  source.rest.open();
  const stop = new AbortController();

  const run = pipeline.run({ signal: stop.signal });
  try {
    await waitFor(
      async () => {
        assert.deepEqual(await passes(t.signal), [{ status: 'succeeded' }]);
        assert.deepEqual(shout.calls, ['n1']);
      },
      { signal: t.signal, interval: 10 },
    );
  } finally {
    stop.abort();
    held.open();
  }
  const results = await run;

  assert.deepEqual(
    results.map(({ count }) => count),
    [2],
  );
  // The read that the stop ended kept nothing; the next run reads it.
  assert.deepEqual(await shouts(t.signal), []);
});

test('a row that a refresh during a stopped pass failed is tried again by the refresh after the pass of a restarted pipeline, once', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-derived-');
  const before = notesPipeline(scratch.path);
  before.shout.failing.add('n1');
  const stop = new AbortController();
  const stopped = before.pipeline.run({ signal: stop.signal }).then(
    () => 'resolved',
    (error: unknown) => error,
  );
  try {
    await waitFor(
      async () => {
        assert.deepEqual(await before.shouts(t.signal), [
          { id: 'n1', status: 'failed', loud: null },
        ]);
      },
      { signal: t.signal, interval: 10 },
    );
  } finally {
    stop.abort();
    before.source.rest.open();
  }
  const outcome = await stopped;
  // A new process: a new pipeline over the same files.
  const after = notesPipeline(scratch.path);
  after.source.rest.open();

  await after.pipeline.run();

  assert.equal(outcome, stop.signal.reason);
  assert.deepEqual(before.shout.calls, ['n1']);
  assert.deepEqual(
    after.shout.calls.filter((id) => id === 'n1'),
    ['n1'],
  );
  assert.deepEqual(await after.shouts(t.signal), [
    { id: 'n1', status: 'computed', loud: 'N1' },
    { id: 'n2', status: 'computed', loud: 'N2' },
  ]);
});

// A gauge that a test moves, as an upstream that changed.
class Dial extends Gauge<number> {
  turns = 0;
  protected async read(): Promise<number> {
    return this.turns;
  }
}

// One table of rows, read whole, which a test changes.
class Rows extends Source {
  readonly identity: string;
  readonly dial = new Dial();
  rows: readonly string[];
  readonly table: Stream;
  protected readonly catalog: Catalog;

  constructor(name: string, rows: readonly string[]) {
    super();
    this.identity = name;
    this.rows = rows;
    this.table = new Stream({
      name,
      jsonSchema: {
        type: 'object',
        description: 'A row.',
        properties: { id: { type: 'string', description: 'Row id.' } },
        required: ['id'],
      },
      primaryKey: ['id'],
      supportedSyncModes: ['full_refresh'],
    });
    this.catalog = new Catalog([this.table]);
  }

  override coverage() {
    return { description: 'test', selection: {} };
  }

  override async upstream(): Promise<Upstream> {
    return { kind: 'live' };
  }

  protected override async open() {
    return new AsyncDisposableStack();
  }

  override changeSignals(streams: readonly Stream[]) {
    return [{ gauge: this.dial, streams, interval: 100, timeout: 1000 }];
  }

  protected override async *extract(configuration: CopyConfiguration) {
    for (const id of this.rows)
      yield { stream: configuration.stream.name, data: { id } };
  }
}

test('a target dropped by hand does not stop a watch: its dataset waits with its rows, and once the copy loads the target again it asks the rule for nothing', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-derived-');
  const path = join(scratch.path, 'data.sqlite');
  const destination = withWarehouse(new SQLiteDestination({ path }));
  const dropped = new Rows('dropped', ['a1']);
  const other = new Rows('other', ['b1']);
  const shout = new Shout();
  // Runs after the computed dataset, and only when it did not fail, so a test
  // can wait for the refresh that it means.
  class Refreshes extends DerivedDataset<ReturnType<typeof destination.table>> {
    readonly name = 'refreshes';
    readonly into = destination;
    readonly relations: readonly string[] = [];
    override async definition(): Promise<string> {
      return this.name;
    }
    override async reads(): Promise<Reads<SQLiteTable>> {
      return { kind: 'known', names: [], datasets: [] };
    }
    override async skip(): Promise<void> {}
    override failureType(): FailureType {
      return 'system';
    }
    count = 0;
    override async refresh(): Promise<void> {
      this.count += 1;
    }
  }
  const refreshes = new Refreshes();
  const target = destination.table('dropped_rows');
  const connection = (source: Rows, to: ReturnType<typeof destination.table>) =>
    new Connection({
      name: source.identity,
      source,
      destination,
      steps: [new Copy(source.table, to)],
    });
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      connection(dropped, target),
      connection(other, destination.table('other')),
    ],
    derived: [
      new ComputedDataset({
        into: destination,
        name: 'shouts',
        description: 'Each id in capitals.',
        from: [target],
        compute: shout,
      }),
      refreshes,
    ],
    admission: new SemaphoreSlim(2),
  });
  // What a reader finds; a table the pipeline has not made yet holds nothing.
  const read = (sql: string) => {
    using database = open(path, { readOnly: true });
    try {
      return database.prepare(sql).all();
    } catch {
      return [];
    }
  };
  const controller = new AbortController();
  const watch = pipeline.watch({ signal: controller.signal });
  const passes = (async () => {
    for await (const _ of watch);
  })();
  try {
    await waitFor(
      () => {
        assert.deepEqual(
          read('SELECT id, status FROM shouts').map(({ id, status }) => [
            id,
            status,
          ]),
          [['a1', 'computed']],
        );
      },
      { signal: t.signal, interval: 10 },
    );

    {
      // A person's hand: no operation of a pipeline drops a target.
      using database = open(path);
      database.exec('DROP TABLE raw_dropped_rows');
    }
    const beforeOther = refreshes.count;
    // A commit of the other connection asks for a refresh over the view of the
    // table that is gone.
    other.rows = ['b1', 'b2'];
    other.dial.turns += 1;
    await waitFor(
      () => {
        assert.ok(refreshes.count > beforeOther);
        assert.equal(read('SELECT id FROM other').length, 2);
      },
      { signal: t.signal, interval: 10 },
    );
    const during = read('SELECT id FROM shouts').map(({ id }) => id);
    const beforeReload = refreshes.count;
    dropped.dial.turns += 1;
    await waitFor(
      () => {
        assert.ok(refreshes.count > beforeReload);
        assert.equal(read('SELECT id FROM raw_dropped_rows').length, 1);
      },
      { signal: t.signal, interval: 10 },
    );
    await waitFor(
      () => {
        assert.deepEqual(
          read('SELECT id, status FROM shouts').map(({ id, status }) => [
            id,
            status,
          ]),
          [['a1', 'computed']],
        );
      },
      { signal: t.signal, interval: 10 },
    );

    assert.deepEqual(during, ['a1']);
    assert.deepEqual(shout.calls, ['a1']);
  } finally {
    controller.abort();
    await passes.catch(() => {});
  }
});

test('under a watch, a view that SQLite refuses is yielded once and fails only itself: the views before and after it refresh, the passes go on, and once its table exists the refresh after the next pass makes it current', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-derived-');
  const path = join(scratch.path, 'data.sqlite');
  const destination = withWarehouse(new SQLiteDestination({ path }));
  const records = new Rows('records', ['r1']);
  const view = (name: string, sql: string) =>
    new View({
      into: destination,
      name,
      description: `The view ${name}.`,
      columns: { n: 'A number.' },
      sql,
    });
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name: 'records',
        source: records,
        destination,
        steps: [new Copy(records.table, destination.table('records'))],
      }),
    ],
    derived: [
      view('before_count', 'SELECT count(*) AS n FROM records'),
      // No copy makes extras: SQLite refuses the view until a person does.
      view('broken', 'SELECT count(*) AS n FROM extras'),
      view('reads_broken', 'SELECT n FROM broken'),
      view('after_count', 'SELECT count(*) AS n FROM records'),
    ],
    admission: new SemaphoreSlim(1),
  });
  const read = (sql: string) => {
    using database = open(path, { readOnly: true });
    return database.prepare(sql).all();
  };
  const statuses = () =>
    read(
      'SELECT dataset, state, error FROM derived_status ORDER BY dataset',
    ).map(({ dataset, state, error }) => [dataset, state, error]);
  const counts = () =>
    read(
      'SELECT (SELECT n FROM before_count) AS before, (SELECT n FROM after_count) AS after',
    ).map(({ before, after }) => [before, after]);
  const controller = new AbortController();
  const events: unknown[] = [];
  const watching = (async () => {
    for await (const event of pipeline.watch({ signal: controller.signal }))
      events.push(
        event.kind === 'pass'
          ? 'pass'
          : {
              dataset: event.dataset,
              error: Error.isError(event.error)
                ? event.error.message
                : event.error,
            },
      );
  })();
  try {
    const refused = { dataset: 'broken', error: 'no such table: extras' };
    const byText = (a: unknown, b: unknown) =>
      JSON.stringify(a).localeCompare(JSON.stringify(b));
    await waitFor(
      () => {
        assert.deepEqual(statuses(), [
          ['after_count', 'current', null],
          ['before_count', 'current', null],
          ['broken', 'failed', 'no such table: extras'],
          ['reads_broken', 'skipped', null],
        ]);
        assert.deepEqual(
          events.toSorted(byText),
          ['pass', refused].toSorted(byText),
        );
      },
      { signal: t.signal, interval: 10 },
    );
    // Two more passes, each with a refresh that tries broken again.
    const passOver = async (rows: string[]) => {
      const passes = events.filter((event) => event === 'pass').length;
      records.rows = rows;
      records.dial.turns += 1;
      await waitFor(
        () => {
          assert.equal(
            events.filter((event) => event === 'pass').length,
            passes + 1,
          );
          assert.deepEqual(counts(), [[rows.length, rows.length]]);
        },
        { signal: t.signal, interval: 10 },
      );
    };
    await passOver(['r1', 'r2']);
    await passOver(['r1', 'r2', 'r3']);
    const failing = statuses();
    {
      // A person's hand: the fix of what SQLite refused.
      using database = open(path);
      database.exec('CREATE TABLE extras (id TEXT)');
    }
    records.dial.turns += 1;
    // The refresh of the pass before can still run and find the table too.
    await waitFor(
      () => {
        assert.deepEqual(statuses(), [
          ['after_count', 'current', null],
          ['before_count', 'current', null],
          ['broken', 'current', null],
          ['reads_broken', 'current', null],
        ]);
        assert.equal(events.filter((event) => event === 'pass').length, 4);
      },
      { signal: t.signal, interval: 10 },
    );

    assert.deepEqual(failing, [
      ['after_count', 'current', null],
      ['before_count', 'current', null],
      ['broken', 'failed', 'no such table: extras'],
      ['reads_broken', 'skipped', null],
    ]);
    assert.deepEqual(
      read('SELECT n FROM reads_broken').map(({ n }) => n),
      [0],
    );
    assert.deepEqual(
      events.filter((event) => event !== 'pass'),
      [refused],
    );
    // No sync history records a dataset failure, so no pass is blamed.
    assert.deepEqual(
      read('SELECT DISTINCT status, error FROM sync_attempts').map(
        ({ status, error }) => [status, error],
      ),
      [['succeeded', null]],
    );
  } finally {
    controller.abort();
    await watching;
  }
});

// A process of a host: it reloads one table of 1000 rows into a file, each row
// marked with its load. With DIE set it says so in the middle of the rows and
// waits for the test to kill it. It is a real process because only the death of
// a process proves what its unfinished writes leave behind.
const loadingProcess = `
  const { SemaphoreSlim } = await import('@zukhruf/async');
  const { Catalog, Connection, Copy, Pipeline, Source, Stream } = await import('@eltjs/elt');
  const { SQLiteDestination, SQLiteSyncHistory, warehouse } = await import(process.env.ELT_SQLITE);
  const { open } = await import('@zukhruf/sqlite-open');
  const { LOAD, DIE, DATA } = process.env;
  class Bookings extends Source {
    identity = 'bookings';
    bookings = new Stream({
      name: 'bookings',
      jsonSchema: {
        type: 'object',
        description: 'A booking.',
        properties: {
          id: { type: 'string', description: 'Booking id.' },
          load: { type: 'string', description: 'The load that wrote it.' },
        },
        required: ['id', 'load'],
      },
      primaryKey: ['id'],
      supportedSyncModes: ['full_refresh'],
    });
    catalog = new Catalog([this.bookings]);
    coverage() { return { description: 'test', selection: {} }; }
    async upstream() { return { kind: 'live' }; }
    async open() { return new AsyncDisposableStack(); }
    async *extract({ stream }) {
      for (let id = 0; id < 1000; id += 1) {
        if (id === 500 && DIE !== undefined) {
          process.stdout.write('loading\\n');
          await new Promise(() => setInterval(() => {}, 1000));
        }
        yield { stream: stream.name, data: { id: String(id), load: LOAD } };
      }
    }
  }
  const source = new Bookings();
  const destination = new SQLiteDestination({ path: DATA });
  { using database = open(destination.path); warehouse.apply(database, { rows: 'keep' }); }
  await new Pipeline({ admission: new SemaphoreSlim(1),
    clock: globalThis,
    history: new SQLiteSyncHistory({ soleWriter: true }),
    connections: [new Connection({
      name: 'bookings',
      source,
      destination,
      steps: [new Copy(source.bookings, destination.table('bookings'))],
    })],
  }).run();
`;

test('a process killed in the middle of a reload leaves readers the whole table of the load before, and the next process on the same file replaces it and records the dead pass as failed', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-killed-');
  const data = join(scratch.path, 'data.sqlite');
  const load = (extra: Record<string, string>) =>
    new Command(
      process.execPath,
      ['--input-type=module', '-e', loadingProcess],
      {
        env: {
          ...process.env,
          ELT_SQLITE: import.meta.resolve('./index.ts'),
          DATA: data,
          ...extra,
        },
        clock: globalThis,
      },
    );
  const seen = () => {
    using database = open(data, { readOnly: true });
    return {
      integrity: database.prepare('PRAGMA integrity_check').get()
        ?.integrity_check,
      loads: database
        .prepare(
          'SELECT load, COUNT(*) AS bookings, COUNT(DISTINCT id) AS ids FROM bookings GROUP BY load',
        )
        .all()
        .map((row) => ({ ...row })),
      errors: database
        .prepare('SELECT error FROM sync_attempts ORDER BY attempt_id')
        .all()
        .map(({ error }) => error),
    };
  };
  assert.equal((await load({ LOAD: 'first' }).run()).exitCode, 0);

  const killed = await load({ LOAD: 'killed', DIE: '1' }).start({
    stdin: 'ignore',
    stderr: 'inherit',
    ready: { line: 'loading' },
  });
  killed.signal('SIGKILL');
  await killed.ended;
  const afterKill = seen();
  assert.equal((await load({ LOAD: 'next' }).run()).exitCode, 0);
  const afterNext = seen();

  assert.equal(afterKill.integrity, 'ok');
  assert.deepEqual(afterKill.loads, [
    { load: 'first', bookings: 1000, ids: 1000 },
  ]);
  assert.equal(afterNext.integrity, 'ok');
  assert.deepEqual(afterNext.loads, [
    { load: 'next', bookings: 1000, ids: 1000 },
  ]);
  assert.deepEqual(afterNext.errors, [
    null,
    'The process running this pass ended before the pass did',
    null,
  ]);
});

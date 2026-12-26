import assert from 'node:assert/strict';
import {
  chmod,
  cp,
  glob,
  mkdir,
  readFile,
  rename,
  rm,
  writeFile,
} from 'node:fs/promises';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';

import { Latch, SemaphoreSlim, poll } from '@zukhruf/async';
import { CheckpointFencedError } from '@zukhruf/checkpoint';
import { TemporaryFiles } from '@zukhruf/fs';
import { test } from '@zukhruf/parameterized-test';
import { Command } from '@zukhruf/process';
import { open } from '@zukhruf/sqlite-open';
import { DuckDB } from '@zukhruf/testing/duckdb';

import {
  Catalog,
  Connection,
  Copy,
  type CopyConfiguration,
  type CopyModes,
  type FailureType,
  type FieldSchema,
  type Partition,
  Pipeline,
  PipelineError,
  type Properties,
  Source,
  type SourceMessage,
  StoredRowsRefusedError,
  Stream,
  SyncHistory,
  TargetOwnedError,
  type Upstream,
} from '@eltjs/elt';

import { ParquetDestination, type ParquetTable } from './index.ts';

const id: Properties = { id: { type: 'integer' } };

// Reads batches of records in order. An incremental read ends each batch with
// a STATE that counts the batches, and resumes after the count of its state.
class Events extends Source {
  readonly identity = 'events';
  readonly stream: Stream;
  protected readonly catalog: Catalog;
  readonly #batches: readonly (readonly unknown[])[];
  readonly #beforeState: (batch: number) => Promise<void>;
  readonly #afterState: (batch: number) => Promise<void>;
  // The state that each read resumed from.
  readonly resumed: unknown[] = [];

  constructor(
    batches: readonly (readonly unknown[])[],
    {
      properties = id,
      required = Object.keys(properties),
      beforeState = async () => {},
      afterState = async () => {},
    }: {
      properties?: Properties;
      required?: string[];
      beforeState?: (batch: number) => Promise<void>;
      afterState?: (batch: number) => Promise<void>;
    } = {},
  ) {
    super();
    this.stream = new Stream({
      name: 'events',
      jsonSchema: { type: 'object', properties, required },
      supportedSyncModes: ['full_refresh', 'incremental'],
      sourceDefinedCursor: true,
    });
    this.catalog = new Catalog([this.stream]);
    this.#batches = batches;
    this.#beforeState = beforeState;
    this.#afterState = afterState;
  }

  override coverage() {
    return { description: 'test', selection: {} };
  }

  override async upstream(): Promise<Upstream> {
    return { kind: 'live' };
  }

  // No test watches: each runs the pipeline itself.
  override changeSignals() {
    return [];
  }

  protected override async open() {
    return new AsyncDisposableStack();
  }

  protected override async *extract(
    { syncMode }: CopyConfiguration,
    state: unknown,
    ..._read: unknown[]
  ): AsyncGenerator<SourceMessage> {
    this.resumed.push(state);
    const from =
      typeof state === 'object' &&
      state !== null &&
      'read' in state &&
      typeof state.read === 'number'
        ? state.read
        : 0;
    for (const [index, batch] of this.#batches.entries()) {
      if (index < from) continue;
      for (const data of batch) yield { stream: 'events', data };
      await this.#beforeState(index);
      if (syncMode === 'incremental')
        yield { type: 'STATE', stream: 'events', state: { read: index + 1 } };
      await this.#afterState(index);
    }
  }
}

class Unrecorded extends SyncHistory<ParquetTable> {
  protected override async recordChecks(): Promise<void> {}

  override async install(): Promise<void> {}

  override failureType(): FailureType {
    return 'config';
  }

  override async begin() {
    return {
      finish: async () => {},
      fail: async () => {},
      [Symbol.asyncDispose]: async () => {},
    };
  }
}

const append: CopyModes = {
  syncMode: 'incremental',
  destinationSyncMode: 'append',
};
const appendAll: CopyModes = {
  syncMode: 'full_refresh',
  destinationSyncMode: 'append',
};
const overwrite: CopyModes = {
  syncMode: 'full_refresh',
  destinationSyncMode: 'overwrite',
};

// A lake folder that one copy of each call loads and DuckDB reads.
class Lake {
  readonly path: string;

  constructor(path: string) {
    this.path = path;
  }

  // The pipeline of one copy, named by id, of source into a table.
  pipeline(
    source: Source & { readonly stream: Stream },
    {
      id = 'events',
      table = 'events',
      modes = append,
    }: { id?: string; table?: string; modes?: CopyModes } = {},
  ) {
    const destination = new ParquetDestination({ url: this.path });
    return new Pipeline({
      clock: globalThis,
      history: new Unrecorded(),
      connections: [
        new Connection({
          name: id,
          source,
          destination,
          steps: [
            new Copy(source.stream, destination.table(table), { id, ...modes }),
          ],
        }),
      ],
      admission: new SemaphoreSlim(1),
    });
  }

  // What DuckDB gives for a query over events, the files of the table.
  async query(sql: string, files = 'events/*.parquet') {
    await using database = await new DuckDB().database();
    await database.connection.run(
      `CREATE VIEW events AS SELECT * FROM read_parquet('${this.path}/${files}', union_by_name = true)`,
    );
    const result = await database.connection.runAndReadAll(sql);
    return result.getRowObjectsJson();
  }

  // The ids of a table, in order.
  async ids(table = 'events') {
    const rows = await this.query(
      'SELECT id::INTEGER AS id FROM events ORDER BY id',
      `${table}/*.parquet`,
    );
    return rows.map(({ id }) => id);
  }

  // The files that a glob finds in the folder.
  async files(pattern: string) {
    const found = await Array.fromAsync(glob(pattern, { cwd: this.path }));
    return found.toSorted();
  }

  // Everything that loads keep for their drafts.
  drafts() {
    return this.files('_elt/drafts/*');
  }
}

// The failures of the copies of a run that must fail.
const copyFailures = async (running: Promise<unknown>) => {
  const error = await running.then(
    () => assert.fail('the run succeeded'),
    (error: unknown) => error,
  );
  assert.ok(error instanceof PipelineError, String(error));
  return error.results.flatMap(({ failures }) => failures);
};

const rejection = async (running: Promise<unknown>) =>
  (await copyFailures(running)).map(({ error }) => error);

// Loads one after the other, in a process of their own. Each loads its batches
// as Events does, tells 'committing' after the records of each batch, and
// waits there for a line of stdin, or for its end. An incremental one tells
// 'held' after its last commit, and waits there too. A watched one has a
// thread that tells 'blocked' when a commit keeps its event loop from turning
// for a second, as SQLite does while it waits for a lock. Each step of async
// code waits a millisecond, so a test has time between two steps of a commit.
// After the line 'stop', the load stops itself with SIGSTOP inside the exec that
// commits the next change of the state file, and tells 'stopping' just before.
const loading = `
  import { createHook } from 'node:async_hooks';
  import { writeSync } from 'node:fs';
  import { join } from 'node:path';
  import { createInterface } from 'node:readline';
  import { DatabaseSync } from 'node:sqlite';
  import { Worker } from 'node:worker_threads';
  import { SemaphoreSlim } from '@zukhruf/async';
  import { open } from '@zukhruf/sqlite-open';
  import { Catalog, Connection, Copy, Pipeline, Source, Stream, SyncHistory } from '@eltjs/elt';
  const { ParquetDestination } = await import(process.env.DESTINATION);
  const { lake, loads, watched } = JSON.parse(process.env.JOB);
  const lines = createInterface({ input: process.stdin })[Symbol.asyncIterator]();
  let changed = () => false;
  const tell = async (line) => {
    console.log(line);
    if ((await lines.next()).value !== 'stop') return;
    const version = open(join(lake, '_elt/state.sqlite')).prepare('PRAGMA data_version');
    const before = version.get().data_version;
    changed = () => version.get().data_version !== before;
  };
  const pause = new Int32Array(new SharedArrayBuffer(4));
  createHook({ before() { Atomics.wait(pause, 0, 0, 1); } }).enable();
  const { exec } = DatabaseSync.prototype;
  DatabaseSync.prototype.exec = function (sql) {
    exec.call(this, sql);
    if (!changed()) return;
    changed = () => false;
    writeSync(1, 'stopping\\n');
    process.kill(process.pid, 'SIGSTOP');
    // The signal can take a moment to stop every thread.
    Atomics.wait(pause, 0, 0, 1000);
  };
  const watch = () => {
    const turns = new Int32Array(new SharedArrayBuffer(4));
    setInterval(() => { Atomics.add(turns, 0, 1); Atomics.notify(turns, 0); }, 10);
    new Worker(\`
      import { writeSync } from 'node:fs';
      import { workerData as turns } from 'node:worker_threads';
      while (Atomics.wait(turns, 0, Atomics.load(turns, 0), 1000) !== 'timed-out');
      writeSync(1, 'blocked\\\\n');
    \`, { eval: true, workerData: turns });
  };
  class Events extends Source {
    constructor(batches) { super(); this.batches = batches; }
    identity = 'events';
    stream = new Stream({
      name: 'events',
      jsonSchema: { type: 'object', properties: { id: { type: 'integer' } }, required: ['id'] },
      supportedSyncModes: ['full_refresh', 'incremental'],
      sourceDefinedCursor: true,
    });
    catalog = new Catalog([this.stream]);
    coverage() { return { description: 'test', selection: {} }; }
    async upstream() { return { kind: 'live' }; }
    async open() { return new AsyncDisposableStack(); }
    changeSignals() { return []; }
    async *extract({ syncMode }, state) {
      for (const [index, batch] of this.batches.entries()) {
        if (index < (state?.read ?? 0)) continue;
        for (const id of batch) yield { stream: 'events', data: { id } };
        await tell('committing');
        if (watched) watch();
        if (syncMode === 'incremental') yield { type: 'STATE', stream: 'events', state: { read: index + 1 } };
      }
      if (syncMode === 'incremental') await tell('held');
    }
  }
  class Unrecorded extends SyncHistory {
    async recordChecks() {}
    async install() {}
    failureType() { return 'config'; }
    async begin() { return { finish: async () => {}, fail: async () => {}, [Symbol.asyncDispose]: async () => {} }; }
  }
  const destination = new ParquetDestination({ url: lake });
  for (const { modes, batches } of loads) {
    const source = new Events(batches);
    await new Pipeline({
      clock: globalThis,
      history: new Unrecorded(),
      admission: new SemaphoreSlim(1),
      connections: [new Connection({ name: 'events', source, destination, steps: [
        new Copy(source.stream, destination.table('events'), { id: 'events', ...modes }),
      ] })],
    }).run();
  }
  process.exit(0);
`;

type Loading = {
  readonly batches: readonly (readonly number[])[];
  readonly modes: CopyModes;
};

const startAll = (
  lake: string,
  loads: readonly Loading[],
  { watched }: { watched: boolean } = { watched: false },
) =>
  new Command(process.execPath, ['--input-type=module', '-e', loading], {
    cwd: import.meta.dirname,
    env: {
      ...process.env,
      DESTINATION: pathToFileURL(join(import.meta.dirname, 'index.ts')).href,
      JOB: JSON.stringify({ lake, loads, watched }),
    },
    clock: globalThis,
  }).start({ stderr: 'inherit', ready: { line: 'committing' } });

const start = ({ lake, batches }: { lake: string; batches: number[][] }) =>
  startAll(lake, [{ batches, modes: append }]);

type Load = Awaited<ReturnType<typeof startAll>>;

// Waits for the first line that a load tells besides 'committing', which must
// be line. A pipeline runs a copy that failed for a transient reason again, so
// a load whose commit failed tells 'held' and does not end.
const told = async (load: Load, line: string) => {
  for await (const next of load.lines())
    if (next !== 'committing') {
      assert.equal(next, line);
      return;
    }
  return assert.fail(`the load ended before it told ${line}`);
};

const killed = async (load: Load) => {
  load.signal('SIGKILL');
  await load.ended;
};

// A draft that a load finished: a whole Parquet file ends with PAR1.
const finishedDraft = async (lake: Lake) => {
  for (const draft of await lake.files('_elt/drafts/*/*.tmp')) {
    const bytes = await readFile(join(lake.path, draft));
    if (bytes.length > 4 && bytes.subarray(-4).toString() === 'PAR1')
      return draft;
  }
  return undefined;
};

// Stops a load between the transaction of a commit and its rename. The commits
// are counted from 0. A load that tells 'committing' waits, so the next change
// of the state file is the transaction of that commit. The load looks for the
// change itself, before the exec that commits it returns, so it stops there
// however slow the machine is, also when more synchronous code follows.
const stopBeforeRename = async (lake: Lake, load: Load, commit = 0) => {
  const lines = load.lines()[Symbol.asyncIterator]();
  const tells = async (line: string) => {
    const next = await lines.next();
    const told: unknown = next.value;
    assert.equal(told, line, `the load was not stopped in commit ${commit}`);
  };
  for (let earlier = 0; earlier < commit; earlier += 1) {
    await tells('committing');
    load.stdin.write('go\n');
  }
  await tells('committing');
  const files = await lake.files('events/*');
  load.stdin.write('stop\n');
  await tells('stopping');
  await poll(
    async () => {
      const { stdout } = await new Command(
        'ps',
        ['-o', 'state=', '-p', String(load.pid)],
        { env: process.env, clock: globalThis },
      ).run();
      return stdout.trim().startsWith('T') || undefined;
    },
    { interval: 5, clock: globalThis, signal: undefined },
  );
  assert.deepEqual(
    await lake.files('events/*'),
    files,
    `the load was stopped after the rename of commit ${commit}`,
  );
};

// What a run finds that has as many batches as the count, all of them empty:
// the states that it resumed from, and the number of files that it leaves.
const nothingNew = async (lake: Lake, count: number) => {
  const source = new Events(Array.from({ length: count }, () => []));
  await lake.pipeline(source).run();
  return {
    resumed: source.resumed,
    files: (await lake.files('events/*')).length,
  };
};

// Proves from outside that a stopped load of single rows saved the checkpoint
// of a commit and did not rename its draft: on a copy of the lake folder, which
// is what a kill at this moment leaves, the next run resumes after the commit
// and adds its file.
const assertBetween = async (lake: Lake, copy: string) => {
  const files = (await lake.files('events/*')).length;
  await cp(lake.path, copy, { recursive: true });
  assert.deepEqual(await nothingNew(new Lake(copy), files + 1), {
    resumed: [{ read: files + 1 }],
    files: files + 1,
  });
};

// Stops a process between the commit and the rename of an overwrite of a table
// that has an appended file. Gives the process, the ids that the table holds,
// and the number that the overwrite loads.
const stopOverwrite = async (lake: Lake) => {
  await using started = new AsyncDisposableStack();
  const load = started.use(
    await startAll(lake.path, [
      { batches: [[0]], modes: appendAll },
      { batches: [[1]], modes: overwrite },
    ]),
  );
  await stopBeforeRename(lake, load, 1);
  const ids = await lake.ids();
  started.move();
  return { load, ids, next: 1 };
};

const singles = (count: number) =>
  Array.from({ length: count }, (_, index) => [index]);

// Puts a folder that is not empty at the name of a file, so no rename can
// take the name.
const block = async (path: string) => {
  await mkdir(path, { recursive: true });
  await writeFile(join(path, 'in the way'), '');
};

test('each commit of an incremental append adds one file, and the next run adds only what is new', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(join(scratch.path, 'lake'));

  await lake.pipeline(new Events([[{ id: 1 }, { id: 2 }], [{ id: 3 }]])).run();
  const next = new Events([[], [], [{ id: 4 }]]);
  await lake.pipeline(next).run();

  assert.deepEqual(await lake.ids(), [1, 2, 3, 4]);
  assert.deepEqual(next.resumed, [{ read: 2 }]);
  assert.deepEqual(await lake.files('**/*.parquet'), [
    'events/000000000001.parquet',
    'events/000000000002.parquet',
    'events/000000000003.parquet',
  ]);
  assert.deepEqual(await lake.drafts(), []);
});

test('a load that is killed before its checkpoint is saved adds nothing, no glob matches its draft, and the next run loads the rows once and removes the draft', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  await lake.pipeline(new Events([[{ id: 0 }]])).run();
  await using load = await start({ lake: lake.path, batches: [[0], [1]] });
  using state = open(join(lake.path, '_elt/state.sqlite'));
  state.exec('BEGIN IMMEDIATE');

  load.stdin.write('go\n');
  await poll(() => finishedDraft(lake), {
    interval: 5,
    clock: globalThis,
    signal: undefined,
  });
  const during = await lake.files('**/*.parquet');
  await killed(load);
  state.exec('ROLLBACK');
  const after = await lake.files('**/*.parquet');
  const left = await lake.drafts();
  const next = new Events([[{ id: 0 }], [{ id: 1 }]]);
  await lake.pipeline(next).run();

  assert.deepEqual(during, ['events/000000000001.parquet']);
  assert.deepEqual(after, during);
  assert.notDeepEqual(left, []);
  assert.deepEqual(next.resumed, [{ read: 1 }]);
  assert.deepEqual(await lake.ids(), [0, 1]);
  assert.deepEqual(await lake.drafts(), []);
});

test('loads that are killed after a checkpoint is saved and before its rename lose nothing: the next run adds the file and reads on', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  const batches = singles(30);

  for (let kill = 0; kill < 6; kill += 1) {
    await using load = await start({ lake: lake.path, batches });
    await stopBeforeRename(lake, load);
    const files = (await lake.files('events/*')).length;
    await killed(load);
    assert.deepEqual(await nothingNew(lake, files + 1), {
      resumed: [{ read: files + 1 }],
      files: files + 1,
    });
  }
  await lake
    .pipeline(new Events(batches.map((ids) => ids.map((id) => ({ id })))))
    .run();

  assert.deepEqual(await lake.ids(), batches.flat());
  assert.deepEqual(await lake.drafts(), []);
});

test('a load that is killed after its rename leaves the rows once', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  await using load = await start({ lake: lake.path, batches: [[1], [2]] });
  load.stdin.write('go\ngo\n');
  await told(load, 'held');
  const placed = await lake.ids();

  await killed(load);
  const next = new Events([[], [], [{ id: 3 }]]);
  await lake.pipeline(next).run();

  assert.deepEqual(placed, [1, 2]);
  assert.deepEqual(next.resumed, [{ read: 2 }]);
  assert.deepEqual(await lake.ids(), [1, 2, 3]);
  assert.deepEqual(await lake.drafts(), []);
});

test('a rename that fails after its checkpoint is saved fails the copy, and the next run of the same process adds the file', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  const second = join(lake.path, 'events/000000000002.parquet');
  await block(second);
  const errors = await rejection(
    lake.pipeline(new Events([[{ id: 1 }], [{ id: 2 }], [{ id: 3 }]])).run(),
  );
  await rm(second, { recursive: true });
  const before = await lake.ids();

  const next = new Events([[], [], [{ id: 3 }]]);
  await lake.pipeline(next).run();

  assert.match(String(errors), /000000000002\.parquet/);
  assert.deepEqual(before, [1]);
  assert.deepEqual(next.resumed, [{ read: 2 }]);
  assert.deepEqual(await lake.ids(), [1, 2, 3]);
  assert.deepEqual(await lake.drafts(), []);
});

test('a load of another table, which starts and ends while a load is between its checkpoint and its rename, leaves the draft to that load, which succeeds', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(join(scratch.path, 'lake'));
  const batches = singles(10);
  await using load = await start({ lake: lake.path, batches });
  await stopBeforeRename(lake, load);
  await assertBetween(lake, join(scratch.path, 'copy'));
  const before = await lake.files('events/*.parquet');

  await lake
    .pipeline(new Events([[{ id: 1 }]]), { id: 'other', table: 'other' })
    .run();
  const after = await lake.files('events/*.parquet');
  load.signal('SIGCONT');
  load.stdin.end();
  const { exitCode } = await load.ended;

  assert.deepEqual(after, before);
  assert.equal(exitCode, 0);
  assert.deepEqual(await lake.ids(), batches.flat());
  assert.deepEqual(await lake.ids('other'), [1]);
  assert.deepEqual(await lake.drafts(), []);
});

test('a load leaves the open draft of a load that still reads', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  const reading = new Latch();
  const ended = new Latch();
  const first = lake
    .pipeline(
      new Events([[{ id: 1 }]], {
        beforeState: () => {
          reading.open();
          return ended.wait();
        },
      }),
    )
    .run();
  await Promise.race([reading.wait(), first]);

  await lake
    .pipeline(new Events([[{ id: 2 }]]), { id: 'other', table: 'other' })
    .run();
  ended.open();
  await first;

  assert.deepEqual(await lake.ids(), [1]);
  assert.deepEqual(await lake.ids('other'), [2]);
  assert.deepEqual(await lake.drafts(), []);
});

test('a newer run of a copy, while the older one is between its checkpoint and its rename, adds what follows, and each row is there once', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  const batches = singles(10);
  await using load = await start({ lake: lake.path, batches });
  await stopBeforeRename(lake, load);
  const files = (await lake.files('events/*')).length;

  const newer = new Events(batches.map((ids) => ids.map((id) => ({ id }))));
  await lake.pipeline(newer).run();
  load.signal('SIGCONT');
  load.stdin.end();
  await load.ended;

  assert.deepEqual(newer.resumed, [{ read: files + 1 }]);
  assert.deepEqual(await lake.ids(), batches.flat());
});

test('a clear while a load is between its checkpoint and its rename also drops the rows of that commit', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(join(scratch.path, 'lake'));
  const batches = singles(10);
  const source = () =>
    new Events(batches.map((ids) => ids.map((id) => ({ id }))));
  await using load = await start({ lake: lake.path, batches });
  await stopBeforeRename(lake, load);
  await assertBetween(lake, join(scratch.path, 'copy'));

  await lake.pipeline(source()).clear();
  load.signal('SIGCONT');
  load.stdin.end();
  await load.ended;
  const cleared = await lake.files('events/*');
  await lake.pipeline(source()).run();

  assert.deepEqual(cleared, []);
  assert.deepEqual(await lake.ids(), batches.flat());
  assert.deepEqual(await lake.drafts(), []);
});

test('a table whose only file still waits for its rename belongs to the copy that wrote it', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  const first = join(lake.path, 'events/000000000001.parquet');
  await block(first);
  const failed = new Latch();
  const ended = new Latch();
  const running = rejection(
    lake
      .pipeline(
        new Events([[{ id: 1 }]], {
          afterState: () => {
            failed.open();
            return ended.wait();
          },
        }),
      )
      .run(),
  );
  await Promise.race([failed.wait(), running]);

  const second = new Events([[{ id: 2 }]]);
  const [refused] = await rejection(
    lake.pipeline(second, { id: 'second' }).run(),
  );
  ended.open();
  await running;
  await rm(first, { recursive: true });
  await lake.pipeline(new Events([[]])).run();

  assert.ok(refused instanceof TargetOwnedError, String(refused));
  assert.deepEqual(second.resumed, []);
  assert.deepEqual(await lake.ids(), [1]);
});

test('a load waits for the state file while another process holds its lock', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  await using load = await startAll(
    lake.path,
    [{ batches: [[1]], modes: append }],
    { watched: true },
  );
  using state = open(join(lake.path, '_elt/state.sqlite'));
  state.exec('BEGIN IMMEDIATE');
  load.stdin.end('go\n');
  await told(load, 'blocked');
  const during = await lake.files('**/*.parquet');

  state.exec('ROLLBACK');
  const { exitCode } = await load.ended;

  assert.deepEqual(during, []);
  assert.equal(exitCode, 0);
  assert.deepEqual(await lake.ids(), [1]);
});

test('a reader in another process counts whole commits only while appends add files', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  // Text that does not compress, so each file has about 3 MB and takes a while
  // to write.
  const notes = Array.from({ length: 3000 }, () =>
    Array.from({ length: 40 }, () => crypto.randomUUID()).join(''),
  );
  const properties: Properties = { ...id, note: { type: 'string' } };
  const batch = (index: number) => notes.map((note) => ({ id: index, note }));
  const commits = 21;
  await lake.pipeline(new Events([batch(0)], { properties })).run();
  // Counts until its stdin ends and once more, then tells what it saw. A
  // thread of its own waits without a pause for each next file, since a file
  // is half written for a shorter time than a query takes, and looks at its
  // end: a whole Parquet file ends with PAR1.
  const counting = `
    import { once } from 'node:events';
    import { Worker } from 'node:worker_threads';
    import { DuckDBInstance } from '@duckdb/node-api';
    const looking = new Worker(\`
      import { closeSync, openSync, readSync, statSync } from 'node:fs';
      import { parentPort, workerData } from 'node:worker_threads';
      const { folder, commits } = workerData;
      let whole = 0;
      let partial = 0;
      parentPort.postMessage('looking');
      for (let number = 2; number <= commits;) {
        const path = folder + String(number).padStart(12, '0') + '.parquet';
        const size = statSync(path, { throwIfNoEntry: false })?.size;
        if (size === undefined) continue;
        const end = Buffer.alloc(4);
        const file = openSync(path);
        if (size >= 4) readSync(file, end, 0, 4, size - 4);
        closeSync(file);
        if (end.toString() === 'PAR1') { whole += 1; number += 1; }
        else partial += 1;
      }
      parentPort.postMessage({ whole, partial });
    \`, { eval: true, workerData: { folder: process.env.LAKE + '/events/', commits: Number(process.env.COMMITS) } });
    await once(looking, 'message');
    const looked = once(looking, 'message');
    const connection = await (await DuckDBInstance.create(':memory:')).connect();
    let stopped = false;
    process.stdin.on('end', () => { stopped = true; }).resume();
    const query = "SELECT count(*)::INTEGER, count(DISTINCT id)::INTEGER, max(id)::INTEGER FROM read_parquet('" + process.env.LAKE + "/**/*.parquet')";
    let right = 0;
    const wrong = [];
    for (let last = false; !last;) {
      last = stopped;
      try {
        const [[rows, commits, newest]] = (await connection.runAndReadAll(query)).getRows();
        if (rows === commits * 3000 && newest === commits - 1) right += 1;
        else wrong.push([rows, commits, newest]);
      } catch (error) { wrong.push(String(error)); }
      if (right === 1) console.log('reading');
      await new Promise((resolve) => setImmediate(resolve));
    }
    const [{ whole, partial }] = await looked;
    console.log(JSON.stringify({ right, wrong: wrong.slice(0, 20), whole, partial }));
  `;
  await using reader = await new Command(
    process.execPath,
    ['--input-type=module', '-e', counting],
    {
      cwd: import.meta.dirname,
      env: { ...process.env, LAKE: lake.path, COMMITS: String(commits) },
      clock: globalThis,
    },
  ).start({ stdin: 'pipe', stderr: 'inherit', ready: { line: 'reading' } });

  await lake
    .pipeline(
      new Events(
        Array.from({ length: commits }, (_, index) => batch(index)),
        { properties },
      ),
    )
    .run();
  reader.stdin.end();
  const lines = await Array.fromAsync(reader.lines());
  const told: unknown = JSON.parse(lines.at(-1) ?? '');
  assert.ok(told instanceof Object);
  const { right, wrong, whole, partial } = Object.fromEntries<unknown>(
    Object.entries(told),
  );

  assert.equal(
    partial,
    0,
    `${Number(partial)} looks found a file that is not whole`,
  );
  assert.equal(whole, commits - 1);
  assert.deepEqual(wrong, []);
  assert.ok(Number(right) >= 2, `${Number(right)} right reads`);
  assert.equal((await lake.ids()).length, commits * 3000);
});

test('an append after an overwrite of the same copy keeps the rows, and an overwrite after an append leaves only the new rows', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  const load = (id: number, modes: CopyModes) =>
    lake.pipeline(new Events([[{ id }]]), { modes }).run();

  await load(1, overwrite);
  await load(2, appendAll);
  await load(3, appendAll);
  const appended = await lake.ids();
  await load(4, overwrite);
  const replaced = await lake.ids();
  const files = await lake.files('events/*');
  await load(5, appendAll);

  assert.deepEqual(appended, [1, 2, 3]);
  assert.deepEqual(replaced, [4]);
  assert.deepEqual(files, ['events/data.parquet']);
  assert.deepEqual(await lake.files('events/*'), [
    'events/000000000003.parquet',
    'events/data.parquet',
  ]);
});

test('an overwrite of an appended table that is killed between its commit and its rename keeps the old rows, and the next load leaves only the new ones', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  const { load: stopped, ids, next } = await stopOverwrite(lake);
  await using load = stopped;
  await killed(load);
  const before = await lake.ids();

  await lake.pipeline(new Events([]), { modes: appendAll }).run();

  assert.deepEqual(before, ids);
  assert.deepEqual(await lake.ids(), [next]);
  assert.deepEqual(await lake.files('events/*'), ['events/data.parquet']);
  assert.deepEqual(await lake.drafts(), []);
});

test('a run that prepares and appends while an overwrite is between its commit and its rename leaves the old rows until the new ones are in place', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  const { load: stopped, ids, next } = await stopOverwrite(lake);
  await using load = stopped;
  const prepared: unknown[] = [];

  await lake
    .pipeline(
      new Events([[{ id: 1000 }]], {
        beforeState: async () => {
          prepared.push(...(await lake.ids()));
        },
      }),
      { modes: appendAll },
    )
    .run();
  const appended = await lake.ids();
  await killed(load);
  await lake.pipeline(new Events([]), { modes: appendAll }).run();

  assert.deepEqual(prepared, ids);
  assert.deepEqual(appended, [...ids, 1000]);
  assert.deepEqual(await lake.ids(), [next, 1000]);
  assert.deepEqual(await lake.drafts(), []);
});

void test.each(
  [
    [append, [1, 2, 3]],
    [appendAll, [1, 1, 1, 2, 2, 3]],
    [overwrite, [1, 2, 3]],
  ] as const satisfies readonly (readonly [CopyModes, readonly number[]])[],
  ([modes, expected]) =>
    test(`a table of ${modes.syncMode} with ${modes.destinationSyncMode} whose file cannot be placed fails alone, before its source is read, and shows each row once when it can be placed again`, async () => {
      await using scratch = await new TemporaryFiles().directory(
        'elt-parquet-',
      );
      const lake = new Lake(scratch.path);
      const folder = join(lake.path, 'events');
      const batches = [[{ id: 1 }], [{ id: 2 }], [{ id: 3 }]];
      const read = (count: number) => new Events(batches.slice(0, count));
      const refused = read(3);
      await lake.pipeline(read(1), { modes }).run();
      await chmod(folder, 0o555);
      try {
        await rejection(lake.pipeline(read(2), { modes }).run());

        await lake
          .pipeline(new Events([[{ id: 9 }]]), { id: 'other', table: 'other' })
          .run();
        const failures = await copyFailures(
          lake.pipeline(refused, { modes }).run(),
        );

        assert.deepEqual(await lake.ids('other'), [9]);
        assert.deepEqual(
          failures.map(({ failureType }) => failureType),
          ['config'],
        );
        assert.ok(String(failures[0]?.error).includes(folder));
        assert.deepEqual(refused.resumed, []);
      } finally {
        await chmod(folder, 0o755);
      }
      await lake.pipeline(read(3), { modes }).run();

      assert.deepEqual(await lake.ids(), expected);
      assert.deepEqual(await lake.drafts(), []);
    }),
);

test('an overwrite of an appended table whose rename failed keeps the old rows, and the next load of the table leaves only the new ones', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  await lake.pipeline(new Events([[{ id: 1 }]]), { modes: appendAll }).run();
  await block(join(lake.path, 'events/data.parquet'));
  const errors = await rejection(
    lake.pipeline(new Events([[{ id: 2 }]]), { modes: overwrite }).run(),
  );
  const before = await lake.files('events/0*.parquet');
  await rm(join(lake.path, 'events/data.parquet'), { recursive: true });

  await lake.pipeline(new Events([]), { modes: appendAll }).run();

  assert.match(String(errors), /data\.parquet/);
  assert.deepEqual(before, ['events/000000000001.parquet']);
  assert.deepEqual(await lake.files('events/*'), ['events/data.parquet']);
  assert.deepEqual(await lake.ids(), [2]);
});

test('each full refresh with append adds one file, in the order of the runs', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);

  for (const id of [3, 1, 2])
    await lake
      .pipeline(new Events([[{ id }], [{ id }]]), { modes: appendAll })
      .run();

  assert.deepEqual(
    await lake.query(
      `SELECT parse_filename(filename) AS file, list(id::INTEGER) AS ids FROM read_parquet('${lake.path}/events/*.parquet', filename = true) GROUP BY ALL ORDER BY file`,
    ),
    [
      { file: '000000000001.parquet', ids: [3, 3] },
      { file: '000000000002.parquet', ids: [1, 1] },
      { file: '000000000003.parquet', ids: [2, 2] },
    ],
  );
});

test('a commit with no rows adds no file and saves its checkpoint', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  await lake.pipeline(new Events([[{ id: 1 }], [], []])).run();
  const files = await lake.files('**/*.parquet');

  const next = new Events([[], [], [], [{ id: 2 }]]);
  await lake.pipeline(next).run();

  assert.deepEqual(files, ['events/000000000001.parquet']);
  assert.deepEqual(next.resumed, [{ read: 3 }]);
  assert.deepEqual(await lake.ids(), [1, 2]);
});

test('a partition that fails after its rows leaves them out, and the commits of the other partitions stay', async () => {
  // Reads one row and a STATE for each partition; the one of id 2 fails
  // between them.
  class Shops extends Events {
    override readonly stream = new Stream({
      name: 'events',
      jsonSchema: { type: 'object', properties: id, required: ['id'] },
      primaryKey: ['id'],
      partitionKey: ['id'],
      supportedSyncModes: ['incremental'],
      sourceDefinedCursor: true,
    });
    protected override readonly catalog = new Catalog([this.stream]);

    protected override partitions(): readonly Partition[] {
      return [{ id: 1 }, { id: 2 }, { id: 3 }];
    }

    protected override async *extract(
      ...[, , partition]: Parameters<Source['extract']>
    ): AsyncGenerator<SourceMessage> {
      yield { stream: 'events', data: { ...partition } };
      if (partition?.id === 2) throw new Error('shop 2 closed');
      yield { type: 'STATE', stream: 'events', state: {} };
    }
  }
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);

  const errors = await rejection(lake.pipeline(new Shops([])).run());

  assert.match(String(errors), /shop 2 closed/);
  assert.deepEqual(await lake.ids(), [1, 3]);
  assert.deepEqual(await lake.drafts(), []);
});

void test.each([appendAll, overwrite], (modes) =>
  test(`a full refresh with ${modes.destinationSyncMode} of a stream that sends a DELETE fails, and leaves the table as it was`, async () => {
    class Deleting extends Events {
      override readonly stream = new Stream({
        name: 'events',
        jsonSchema: { type: 'object', properties: id, required: ['id'] },
        primaryKey: ['id'],
        supportedSyncModes: ['full_refresh', 'incremental'],
        sourceDefinedCursor: true,
        emitsDeletes: true,
      });
      protected override readonly catalog = new Catalog([this.stream]);

      protected override async *extract(): AsyncGenerator<SourceMessage> {
        yield { stream: 'events', data: { id: 2 } };
        yield { type: 'DELETE', stream: 'events', key: { id: 1 } };
      }
    }
    await using scratch = await new TemporaryFiles().directory('elt-parquet-');
    const lake = new Lake(scratch.path);
    await lake.pipeline(new Events([[{ id: 1 }]]), { modes }).run();

    const errors = await rejection(
      lake.pipeline(new Deleting([]), { modes }).run(),
    );

    assert.match(String(errors), /takes records only, not a DELETE/);
    assert.deepEqual(await lake.ids(), [1]);
  }),
);

const decimal = (precision: number, scale: number): FieldSchema => ({
  type: 'string',
  format: 'decimal',
  precision,
  scale,
});
const at = (precision: number): FieldSchema => ({
  type: 'string',
  format: 'date-time',
  precision,
});
const lines = (sku: { type: 'integer' | 'string' }): FieldSchema => ({
  type: 'array',
  items: { type: 'object', properties: { sku }, required: ['sku'] },
});

const address = (properties: Properties): FieldSchema => ({
  type: 'object',
  properties,
  required: Object.keys(properties),
});

const list = (items: FieldSchema): FieldSchema => ({ type: 'array', items });
const city = { type: 'string' } as const;

// The type of a column, a value, the type that it changes to, a value, and how
// the refusal spells the two types.
void test.each(
  [
    [{ type: 'number' }, 1.5, { type: 'string' }, 'a', 'real', 'text'],
    [{ type: 'integer' }, 1, { type: 'number' }, 1.5, 'integer', 'real'],
    [
      decimal(9, 2),
      '1.50',
      decimal(9, 3),
      '1.500',
      'decimal(9,2)',
      'decimal(9,3)',
    ],
    [
      decimal(9, 2),
      '1.50',
      decimal(8, 2),
      '1.50',
      'decimal(9,2)',
      'decimal(8,2)',
    ],
    [
      at(6),
      '2026-12-22T00:00:00.000000Z',
      { type: 'string', format: 'date-time-local', precision: 6 },
      '2026-12-22T00:00:00.000000',
      'date-time(6)',
      'date-time-local(6)',
    ],
    [
      at(6),
      '2026-12-22T00:00:00.000000Z',
      at(9),
      '2026-12-22T00:00:00.000000000Z',
      'date-time(6)',
      'date-time(9)',
    ],
    [
      { type: 'string' },
      'a',
      list({ type: 'string' }),
      ['a'],
      'text',
      'text[]',
    ],
    [
      list({ type: 'string' }),
      ['a'],
      { type: 'string' },
      'a',
      'text[]',
      'text',
    ],
    [
      list({ type: 'integer' }),
      [1],
      list({ type: 'string' }),
      ['a'],
      'integer[]',
      'text[]',
    ],
    [
      lines({ type: 'integer' }),
      [{ sku: 1 }],
      lines({ type: 'string' }),
      [{ sku: 'a' }],
      'struct(sku integer)[]',
      'struct(sku text)[]',
    ],
    [
      list({ type: 'string' }),
      ['a'],
      list({ type: ['string', 'null'] }),
      [null],
      'text[]',
      'text?[]',
    ],
    [
      address({ city }),
      { city: 'a' },
      address({ city, zip: { type: ['string', 'null'] } }),
      { city: 'a', zip: null },
      'struct(city text)',
      'struct(city text, zip text?)',
    ],
    [
      address({ city, zip: { type: 'string' } }),
      { city: 'a', zip: 'b' },
      address({ city }),
      { city: 'a' },
      'struct(city text, zip text)',
      'struct(city text)',
    ],
    [
      list(address({ city })),
      [{ city: 'a' }],
      list(address({ city, zip: { type: ['string', 'null'] } })),
      [{ city: 'a', zip: null }],
      'struct(city text)[]',
      'struct(city text, zip text?)[]',
    ],
    [
      list(address({ city, zip: { type: 'string' } })),
      [{ city: 'a', zip: 'b' }],
      list(address({ city })),
      [{ city: 'a' }],
      'struct(city text, zip text)[]',
      'struct(city text)[]',
    ],
    [
      address({ city }),
      { city: 'a' },
      address({ city: { type: ['string', 'null'] } }),
      { city: null },
      'struct(city text)',
      'struct(city text?)',
    ],
    [
      address({ city }),
      { city: 'a' },
      list(address({ city })),
      [{ city: 'a' }],
      'struct(city text)',
      'struct(city text)[]',
    ],
    [
      address({ geo: address({ lat: { type: 'integer' } }) }),
      { geo: { lat: 1 } },
      address({ geo: address({ lat: { type: 'number' } }) }),
      { geo: { lat: 1.5 } },
      'struct(geo struct(lat integer))',
      'struct(geo struct(lat real))',
    ],
    [
      address({ city }),
      { city: 'a' },
      { type: 'object' },
      { city: 'a' },
      'struct(city text)',
      'json',
    ],
    [
      { type: 'object' },
      { city: 'a' },
      { type: 'string' },
      'a',
      'json',
      'text',
    ],
    // Two fields that would take one name in the file: the order in which the
    // stream declares them decides which one gets it.
    [
      list(address({ Name: { type: 'string' }, name: { type: 'integer' } })),
      [{ Name: 'UP', name: 5 }],
      list(address({ name: { type: 'integer' }, Name: { type: 'string' } })),
      [{ Name: 'UP', name: 5 }],
      'struct(Name text, name integer)[] ("name" as name_1)',
      'struct(Name text, name integer)[] ("Name" as Name_1)',
    ],
    [
      list(address({ Total: { type: 'integer' }, total: { type: 'number' } })),
      [{ Total: 1, total: 2.5 }],
      list(address({ total: { type: 'number' }, Total: { type: 'integer' } })),
      [{ Total: 1, total: 2.5 }],
      'struct(Total integer, total real)[] ("total" as total_1)',
      'struct(Total integer, total real)[] ("Total" as Total_1)',
    ],
    [
      address({ geo: address({ 'a-b': city, a_b: city }) }),
      { geo: { 'a-b': 'dash', a_b: 'under' } },
      address({ geo: address({ a_b: city, 'a-b': city }) }),
      { geo: { 'a-b': 'dash', a_b: 'under' } },
      'struct(geo struct("a-b" text, a_b text)) ("geo"."a-b" as a_b, "geo"."a_b" as a_b_1)',
      'struct(geo struct("a-b" text, a_b text)) ("geo"."a-b" as a_b_1)',
    ],
  ] as const satisfies readonly (readonly [
    FieldSchema,
    unknown,
    FieldSchema,
    unknown,
    string,
    string,
  ])[],
  ([before, old, after, value, stored, declared]) =>
    test(`a column of an appended table that changes from ${JSON.stringify(before)} to ${JSON.stringify(after)} is refused before the source is read, also after a run without it, until a clear`, async () => {
      await using scratch = await new TemporaryFiles().directory(
        'elt-parquet-',
      );
      const lake = new Lake(scratch.path);
      const changed = () =>
        new Events([[], [], [{ id: 3, Value: value }]], {
          properties: { ...id, Value: after },
        });
      await lake
        .pipeline(
          new Events([[{ id: 1, Value: old }]], {
            properties: { ...id, Value: before },
          }),
        )
        .run();
      const next = changed();
      const [refused] = await rejection(lake.pipeline(next).run());
      await lake.pipeline(new Events([[], [{ id: 2 }]])).run();
      const [again] = await rejection(lake.pipeline(changed()).run());
      const kept = await lake.files('events/*');

      await lake.pipeline(changed()).clear();
      const cleared = await lake.files('events/*');
      await lake.pipeline(changed()).run();

      for (const error of [refused, again]) {
        assert.ok(error instanceof StoredRowsRefusedError, String(error));
        assert.equal(error.refusal, 'type');
        assert.ok(
          error.message.includes(
            `column Value is ${stored} in the table, and is ${declared} in the stream`,
          ),
          error.message,
        );
      }
      assert.deepEqual(next.resumed, []);
      assert.deepEqual(kept, [
        'events/000000000001.parquet',
        'events/000000000002.parquet',
      ]);
      assert.deepEqual(cleared, []);
      assert.deepEqual(await lake.ids(), [3]);
      // A number is not used again.
      assert.deepEqual(await lake.files('events/*'), [
        'events/000000000003.parquet',
      ]);
    }),
);

test('an added column reads as null for older rows, a removed one for newer rows, and neither they nor a column that becomes nullable stop an append', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  const text = { type: 'string' } as const;
  await lake
    .pipeline(
      new Events([[{ id: 1, old: 'a', note: 'b' }]], {
        properties: {
          ...id,
          old: text,
          note: text,
        },
      }),
    )
    .run();

  await lake
    .pipeline(
      new Events([[], [{ id: 2, note: null, sold: 3 }]], {
        properties: {
          ...id,
          note: { type: ['string', 'null'] },
          sold: { type: 'integer' },
        },
      }),
    )
    .run();

  assert.deepEqual(
    await lake.query(
      'SELECT id::INTEGER AS id, old, note, sold::INTEGER AS sold FROM events ORDER BY id',
    ),
    [
      {
        id: 1,
        old: 'a',
        note: 'b',
        sold: null,
      },
      {
        id: 2,
        old: null,
        note: null,
        sold: 3,
      },
    ],
  );
});

test('an object whose fields the stream declares in another order, and which may now be null, still appends, and each field keeps its values', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  const text = { type: 'string' } as const;
  const load = (batches: unknown[][], value: FieldSchema) =>
    lake.pipeline(new Events(batches, { properties: { ...id, value } })).run();
  await load(
    [[{ id: 1, value: { city: 'a', street: 'b' } }]],
    address({ city: text, street: text }),
  );

  await load(
    [
      [],
      [
        { id: 2, value: { street: 'd', city: 'c' } },
        { id: 3, value: null },
      ],
    ],
    {
      type: ['object', 'null'],
      properties: { street: text, city: text },
      required: ['street', 'city'],
    },
  );

  assert.deepEqual(
    await lake.query(
      'SELECT value.city AS city, value.street AS street FROM events ORDER BY id',
    ),
    [
      { city: 'a', street: 'b' },
      { city: 'c', street: 'd' },
      { city: null, street: null },
    ],
  );
});

test('objects of a list whose fields the stream declares in another order still append, also with fields that the file names in another way, and each field keeps its values', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  const text = { type: 'string' } as const;
  const integer = { type: 'integer' } as const;
  const load = (batches: unknown[][], fields: Properties) =>
    lake
      .pipeline(
        new Events(batches, {
          properties: { ...id, value: list(address(fields)) },
        }),
      )
      .run();
  await load(
    [[{ id: 1, value: [{ Name: 'A', name: 'a', 'Unit price': 1 }] }]],
    { Name: text, name: text, 'Unit price': integer },
  );

  await load(
    [[], [{ id: 2, value: [{ 'Unit price': 2, Name: 'B', name: 'b' }] }]],
    { 'Unit price': integer, Name: text, name: text },
  );

  assert.deepEqual(
    await lake.query(
      'SELECT value[1]."Name" AS upper, value[1].name_1 AS lower, value[1].Unit_price AS price FROM events ORDER BY id',
    ),
    [
      { upper: 'A', lower: 'a', price: '1' },
      { upper: 'B', lower: 'b', price: '2' },
    ],
  );
});

test('an overwrite takes a changed type of an appended table, and an append after it takes that type', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  const load = (value: unknown, field: FieldSchema, modes: CopyModes) =>
    lake
      .pipeline(
        new Events([[{ id: 1, value }]], {
          properties: { ...id, value: field },
        }),
        { modes },
      )
      .run();
  await load(1, { type: 'integer' }, appendAll);

  await load('a', { type: 'string' }, overwrite);
  await load('b', { type: 'string' }, appendAll);

  assert.deepEqual(
    await lake.query('SELECT value FROM events ORDER BY value'),
    [{ value: 'a' }, { value: 'b' }],
  );
});

void test.each(['events', 'Events'], (table) =>
  test(`a second copy into an appended table, by the name ${table}, is refused in a later run and reads nothing, until the first copy is cleared`, async () => {
    await using scratch = await new TemporaryFiles().directory('elt-parquet-');
    const lake = new Lake(scratch.path);
    const first = new Events([[{ id: 1 }]]);
    const second = new Events([[{ id: 2 }]]);
    await lake.pipeline(first).run();

    const [refused] = await rejection(
      lake.pipeline(second, { id: 'second', table }).run(),
    );
    const read = second.resumed.length;
    await assert.rejects(
      lake.pipeline(second, { id: 'second', table }).clear(),
      TargetOwnedError,
    );
    const kept = await lake.ids();
    await lake.pipeline(first).clear();
    await lake.pipeline(second, { id: 'second', table }).run();

    assert.ok(refused instanceof TargetOwnedError, String(refused));
    assert.equal(read, 0);
    assert.deepEqual(kept, [1]);
    assert.deepEqual(await lake.ids('[eE]vents'), [2]);
  }),
);

test('of two copies that append to one table at once, the second to commit fails and adds nothing', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  const read = new Latch();
  const committed = new Latch();
  const second = rejection(
    lake
      .pipeline(
        new Events([[{ id: 2 }]], {
          beforeState: () => {
            read.open();
            return committed.wait();
          },
        }),
        { id: 'second' },
      )
      .run(),
  );
  await Promise.race([read.wait(), second]);
  await lake.pipeline(new Events([[{ id: 1 }]])).run();
  committed.open();

  const [refused] = await second;

  assert.ok(refused instanceof TargetOwnedError, String(refused));
  assert.deepEqual(await lake.ids(), [1]);
  assert.deepEqual(await lake.drafts(), []);
});

test('of two copies that append to one table at once, the second is refused at its commit also when it has no rows', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  const read = new Latch();
  const committed = new Latch();
  const second = rejection(
    lake
      .pipeline(
        new Events([[]], {
          beforeState: () => {
            read.open();
            return committed.wait();
          },
        }),
        { id: 'second' },
      )
      .run(),
  );
  await Promise.race([read.wait(), second]);
  await lake.pipeline(new Events([[{ id: 1 }]])).run();
  committed.open();

  const [refused] = await second;
  const next = new Events([[], [{ id: 2 }]]);
  await lake.pipeline(next).run();

  assert.ok(refused instanceof TargetOwnedError, String(refused));
  assert.deepEqual(next.resumed, [{ read: 1 }]);
  assert.deepEqual(await lake.ids(), [1, 2]);
});

test('a table that is cleared and then overwritten keeps its new file through the next loads', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  const load = (id: number, modes: CopyModes) =>
    lake.pipeline(new Events([[{ id }]]), { modes });
  await load(1, overwrite).run();

  await load(1, overwrite).clear();
  const cleared = await lake.files('events/*');
  await load(2, overwrite).run();
  await load(3, appendAll).run();
  await load(4, appendAll).run();

  assert.deepEqual(cleared, []);
  assert.deepEqual(await lake.ids(), [2, 3, 4]);
});

test('an overwrite that commits after a clear could not remove the old file keeps its new file, which has the same name', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  const folder = join(lake.path, 'events');
  const load = (id: number, beforeState?: () => Promise<void>) =>
    lake.pipeline(new Events([[{ id }]], { beforeState }), {
      modes: overwrite,
    });
  await load(1).run();
  const read = new Latch();
  const cleared = new Latch();
  const running = load(2, () => {
    read.open();
    return cleared.wait();
  }).run();
  await Promise.race([read.wait(), running]);
  await chmod(folder, 0o555);
  try {
    await assert.rejects(load(1).clear(), { code: 'EACCES' });
  } finally {
    await chmod(folder, 0o755);
    cleared.open();
  }

  await running;
  const replaced = await lake.ids();
  await lake.pipeline(new Events([[{ id: 3 }]]), { modes: appendAll }).run();

  assert.deepEqual(replaced, [2]);
  assert.deepEqual(await lake.ids(), [2, 3]);
});

// Clears the append copy that Lake.pipeline makes, in a process of its own.
// With stop a number, the process sends itself SIGKILL in place of that COMMIT
// of the clear, counted from 0. With stop 'emptied', the COMMIT of the
// transaction that leaves the table with no owner fails, as on a full disk.
const clearing = `
  import { DatabaseSync } from 'node:sqlite';
  import { SemaphoreSlim } from '@zukhruf/async';
  import { Catalog, Connection, Copy, Pipeline, Source, Stream, SyncHistory } from '@eltjs/elt';
  const { ParquetDestination } = await import(process.env.DESTINATION);
  const { lake, stop } = JSON.parse(process.env.JOB);
  console.log('clearing');
  let commits = 0;
  const { exec } = DatabaseSync.prototype;
  DatabaseSync.prototype.exec = function (sql) {
    if (sql === 'COMMIT') {
      if (commits++ === stop) process.kill(process.pid, 'SIGKILL');
      if (stop === 'emptied' && this.prepare('SELECT 1 FROM "_elt_writers"').get() === undefined)
        throw new Error('disk full');
    }
    exec.call(this, sql);
  };
  class Events extends Source {
    identity = 'events';
    stream = new Stream({
      name: 'events',
      jsonSchema: { type: 'object', properties: { id: { type: 'integer' } }, required: ['id'] },
      supportedSyncModes: ['full_refresh', 'incremental'],
      sourceDefinedCursor: true,
    });
    catalog = new Catalog([this.stream]);
    coverage() { return { description: 'test', selection: {} }; }
    async upstream() { return { kind: 'live' }; }
    async open() { return new AsyncDisposableStack(); }
    changeSignals() { return []; }
    async *extract() {}
  }
  class Unrecorded extends SyncHistory {
    async recordChecks() {}
    async install() {}
    failureType() { return 'config'; }
    async begin() { return { finish: async () => {}, fail: async () => {}, [Symbol.asyncDispose]: async () => {} }; }
  }
  const source = new Events();
  const destination = new ParquetDestination({ url: lake });
  await new Pipeline({
    clock: globalThis,
    history: new Unrecorded(),
    admission: new SemaphoreSlim(1),
    connections: [new Connection({ name: 'events', source, destination, steps: [
      new Copy(source.stream, destination.table('events'), { id: 'events', syncMode: 'incremental', destinationSyncMode: 'append' }),
    ] })],
  }).clear().then(() => console.log('cleared'), (error) => console.log(error.message));
`;

// The lines that the process tells: how the clear ended, or none when it was
// killed.
const clearStoppedAt = async (lake: Lake, stop: number | 'emptied') => {
  await using clear = await new Command(
    process.execPath,
    ['--input-type=module', '-e', clearing],
    {
      cwd: import.meta.dirname,
      env: {
        ...process.env,
        DESTINATION: pathToFileURL(join(import.meta.dirname, 'index.ts')).href,
        JOB: JSON.stringify({ lake: lake.path, stop }),
      },
      clock: globalThis,
    },
  ).start({ stderr: 'inherit', ready: { line: 'clearing' } });
  const lines = await Array.fromAsync(clear.lines());
  return lines.filter((line) => line !== 'clearing');
};

test('a clear that is killed at any of its commits leaves an append copy that the next run brings to each row once', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const batches = [[{ id: 1 }], [{ id: 2 }], [{ id: 3 }]];
  const kills: { ids: unknown[]; drafts: string[] }[] = [];

  for (let stop = 0; ; stop += 1) {
    const lake = new Lake(join(scratch.path, String(stop)));
    await lake.pipeline(new Events(batches)).run();
    const told = await clearStoppedAt(lake, stop);
    if (told.length > 0) {
      assert.deepEqual(told, ['cleared']);
      break;
    }
    await lake.pipeline(new Events(batches)).run();
    kills.push({ ids: await lake.ids(), drafts: await lake.drafts() });
  }

  assert.notEqual(kills.length, 0);
  assert.deepEqual(
    kills,
    kills.map(() => ({ ids: [1, 2, 3], drafts: [] })),
  );
});

test('a clear that fails after it emptied the table, at its commit, keeps the rows and the checkpoint, so the next run of an append copy adds nothing', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  const source = new Events([[{ id: 1 }], [{ id: 2 }]]);
  await lake.pipeline(source).run();

  const told = await clearStoppedAt(lake, 'emptied');
  const kept = await lake.ids();
  await lake.pipeline(source).run();

  assert.deepEqual(told, ['disk full']);
  assert.deepEqual(kept, [1, 2]);
  assert.deepEqual(source.resumed, [null, { read: 2 }]);
  assert.deepEqual(await lake.ids(), [1, 2]);
});

test('a run after a clear loads each row of an append copy once, from no checkpoint', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  const source = new Events([[{ id: 1 }], [{ id: 2 }]]);
  await lake.pipeline(source).run();

  await lake.pipeline(source).clear();
  await lake.pipeline(source).run();

  assert.deepEqual(source.resumed, [null, null]);
  assert.deepEqual(await lake.ids(), [1, 2]);
});

test('a clear that is refused, as another copy owns the table, keeps the checkpoint of the copy', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  const checkpoints = () => {
    using state = open(join(lake.path, '_elt/state.sqlite'), {
      readOnly: true,
    });
    return state
      .prepare(
        'SELECT consumer_group, position FROM zukhruf_checkpoints WHERE position IS NOT NULL ORDER BY consumer_group',
      )
      .all();
  };
  const first = new Events([[{ id: 1 }]]);
  await lake.pipeline(first, { id: 'first' }).run();
  // Files that a person removed release the owner, so another copy can take
  // the table.
  await rm(join(lake.path, 'events'), { recursive: true });
  await lake.pipeline(new Events([[{ id: 2 }]]), { id: 'second' }).run();
  const saved = checkpoints();

  await assert.rejects(
    lake.pipeline(first, { id: 'first' }).clear(),
    TargetOwnedError,
  );

  assert.deepEqual(
    saved.map(({ consumer_group }) => consumer_group),
    ['first', 'second'],
  );
  assert.deepEqual(checkpoints(), saved);
  assert.deepEqual(await lake.ids(), [2]);
});

test('a clear while a run of the copy is live fences that run: nothing it commits lands in the emptied table, and the next run loads each row once', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  const held = new Latch();
  const release = new Latch();
  const live = rejection(
    lake
      .pipeline(
        new Events([[{ id: 1 }], [{ id: 2 }]], {
          beforeState: async (batch) => {
            if (batch !== 1) return;
            held.open();
            await release.wait();
          },
        }),
      )
      .run(),
  );
  await Promise.race([held.wait(), live]);

  await lake.pipeline(new Events([])).clear();
  release.open();
  const [error] = await live;
  const cleared = await lake.files('events/*');
  const next = new Events([[{ id: 1 }], [{ id: 2 }]]);
  await lake.pipeline(next).run();

  assert.ok(error instanceof CheckpointFencedError, String(error));
  assert.deepEqual(cleared, []);
  assert.deepEqual(next.resumed, [null]);
  assert.deepEqual(await lake.ids(), [1, 2]);
});

test('a clear that is repeated after it could not remove the files removes them, also by the name of the table in another case', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  const folder = join(lake.path, 'events');
  const clear = () =>
    lake.pipeline(new Events([]), { table: 'Events' }).clear();
  await lake.pipeline(new Events([[{ id: 1 }], [{ id: 2 }]])).run();
  await chmod(folder, 0o555);
  try {
    await assert.rejects(clear(), { code: 'EACCES' });
  } finally {
    await chmod(folder, 0o755);
  }

  await clear();
  const cleared = await lake.files('events/*');
  const next = new Events([[{ id: 3 }]]);
  await lake.pipeline(next).run();

  assert.deepEqual(cleared, []);
  assert.deepEqual(next.resumed, [null]);
  assert.deepEqual(await lake.ids(), [3]);
});

void test.each([[['a']], ['a'], [null]], ([record]) =>
  test(`a record that is ${JSON.stringify(record)} and no object fails the copy and adds no row`, async () => {
    await using scratch = await new TemporaryFiles().directory('elt-parquet-');
    const lake = new Lake(scratch.path);

    const errors = await rejection(
      lake.pipeline(new Events([[record]], { required: [] })).run(),
    );

    assert.match(String(errors), /A record must be an object/);
    assert.deepEqual(await lake.files('events/*'), []);
  }),
);

test('a state file that another connection keeps locked is a transient failure', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const path = join(scratch.path, 'locked.sqlite');
  using holder = open(path, { timeout: 0 });
  using waiter = open(path, { timeout: 0 });
  holder.exec('BEGIN IMMEDIATE');
  const destination = new ParquetDestination({ url: scratch.path });

  assert.throws(
    () => waiter.exec('BEGIN IMMEDIATE'),
    (error) => destination.failureType(error) === 'transient',
  );
});

test('a copy that spells the name of its table in another case appends to the same folder', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  await lake.pipeline(new Events([[{ id: 1 }]]), { modes: appendAll }).run();

  await lake
    .pipeline(new Events([[{ id: 2 }]]), { table: 'Events', modes: appendAll })
    .run();

  assert.deepEqual(await lake.ids(), [1, 2]);
});

test('a clear after a rename that failed drops the rows that waited', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  const second = join(lake.path, 'events/000000000002.parquet');
  await block(second);
  const source = () => new Events([[{ id: 1 }], [{ id: 2 }]]);
  await rejection(lake.pipeline(source()).run());
  await rm(second, { recursive: true });

  await lake.pipeline(source()).clear();
  await lake.pipeline(source()).run();

  assert.deepEqual(await lake.ids(), [1, 2]);
  assert.deepEqual(await lake.drafts(), []);
});

test('a lake folder that moved to another path resumes from its checkpoint, and finishes the file that waited there', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const old = new Lake(join(scratch.path, 'old'));
  const lake = new Lake(join(scratch.path, 'new'));
  const second = 'events/000000000002.parquet';
  await block(join(old.path, second));
  await rejection(old.pipeline(new Events([[{ id: 1 }], [{ id: 2 }]])).run());
  await rm(join(old.path, second), { recursive: true });
  await rename(old.path, lake.path);

  const next = new Events([[], [], [{ id: 3 }]]);
  await lake.pipeline(next).run();

  assert.deepEqual(next.resumed, [{ read: 2 }]);
  assert.deepEqual(await lake.ids(), [1, 2, 3]);
});

test('an appended table whose folder a person removed is read from the start', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  await lake.pipeline(new Events([[{ id: 1 }], [{ id: 2 }]])).run();
  await rm(join(lake.path, 'events'), { recursive: true });

  const next = new Events([[{ id: 1 }], [{ id: 2 }], [{ id: 3 }]]);
  await lake.pipeline(next).run();

  assert.deepEqual(next.resumed, [null]);
  assert.deepEqual(await lake.ids(), [1, 2, 3]);
});

// The state that each run of a copy resumed from. Each run reads the batches
// of the runs before it and one more, of the ids given for it.
const resumptions = async (
  lake: Lake,
  runs: readonly (readonly number[])[],
) => {
  const batches = runs.map((ids) => ids.map((id) => ({ id })));
  const resumed: unknown[] = [];
  for (const run of runs.keys()) {
    const source = new Events(batches.slice(0, run + 1));
    await lake.pipeline(source).run();
    resumed.push(...source.resumed);
  }
  return resumed;
};

test('a copy that never had a row resumes from its checkpoint, before and after its first row, and starts over once after a clear', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  const runs = [[], [], [1], [], []];
  const states = [null, { read: 1 }, { read: 2 }, { read: 3 }, { read: 4 }];

  const resumed = await resumptions(lake, runs);
  const loaded = await lake.ids();
  await lake.pipeline(new Events([])).clear();
  const cleared = await lake.files('events/*');
  const again = await resumptions(lake, runs);

  assert.deepEqual(resumed, states);
  assert.deepEqual(loaded, [1]);
  assert.deepEqual(cleared, []);
  assert.deepEqual(again, states);
  assert.deepEqual(await lake.ids(), [1]);
});

test('a copy whose table folder a person removed starts over once, also when it then finds no rows', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  await lake.pipeline(new Events([[{ id: 1 }]])).run();
  await rm(join(lake.path, 'events'), { recursive: true });

  const resumed = await resumptions(lake, [[], [], [2]]);

  assert.deepEqual(resumed, [null, { read: 1 }, { read: 2 }]);
  assert.deepEqual(await lake.ids(), [2]);
});

test('a copy whose table folder a person removes while it loads starts over in the next run', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  await lake.pipeline(new Events([[{ id: 1 }]])).run();
  await lake
    .pipeline(
      new Events([[], []], {
        beforeState: () => rm(join(lake.path, 'events'), { recursive: true }),
      }),
    )
    .run();

  const next = new Events([[{ id: 1 }], []]);
  await lake.pipeline(next).run();

  assert.deepEqual(next.resumed, [null]);
  assert.deepEqual(await lake.ids(), [1]);
});

test('a copy whose table folder a person removes while it loads rows fails, and the next run loads every row again', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  await lake.pipeline(new Events([[{ id: 1 }]])).run();

  await assert.rejects(
    lake
      .pipeline(
        new Events([[], [{ id: 2 }]], {
          beforeState: () => rm(join(lake.path, 'events'), { recursive: true }),
        }),
      )
      .run(),
    /files of table events were removed while the copy loaded/,
  );
  const next = new Events([[{ id: 1 }], [{ id: 2 }]]);
  await lake.pipeline(next).run();

  assert.deepEqual(next.resumed, [null]);
  assert.deepEqual(await lake.ids(), [1, 2]);
});

void test.each([append, appendAll], (modes) =>
  test(`a second copy into a table to which a first copy of ${modes.syncMode} committed no rows is refused and reads nothing, until the first copy is cleared`, async () => {
    await using scratch = await new TemporaryFiles().directory('elt-parquet-');
    const lake = new Lake(scratch.path);
    const first = lake.pipeline(new Events([[]]), { modes });
    const second = new Events([[{ id: 2 }]]);
    await first.run();

    const [refused] = await rejection(
      lake.pipeline(second, { id: 'second' }).run(),
    );
    const read = second.resumed.length;
    await first.clear();
    await lake.pipeline(second, { id: 'second' }).run();

    assert.ok(refused instanceof TargetOwnedError, String(refused));
    assert.equal(read, 0);
    assert.deepEqual(await lake.ids(), [2]);
  }),
);

test('an append to a table whose state a person removed replaces none of its files', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  await lake.pipeline(new Events([[{ id: 1 }], [{ id: 2 }]])).run();
  await rm(join(lake.path, '_elt'), { recursive: true });

  await lake.pipeline(new Events([[{ id: 3 }]])).run();

  assert.deepEqual(await lake.ids(), [1, 2, 3]);
});

import assert from 'node:assert/strict';
import { chmodSync, statSync } from 'node:fs';
import { join } from 'node:path';

import { SemaphoreSlim } from '@zukhruf/async';
import {
  CheckpointFencedError,
  IncompatibleCheckpointError,
} from '@zukhruf/checkpoint';
import { TemporaryFiles } from '@zukhruf/fs';
import { test } from '@zukhruf/parameterized-test';
import { ClosedWorld } from '@zukhruf/snapshot-differential';
import { open } from '@zukhruf/sqlite-open';

import {
  Catalog,
  Connection,
  Copy,
  type CopyConfiguration,
  type DestinationSyncMode,
  type PartitionStates,
  Pipeline,
  PipelineError,
  Source,
  type SourceMessage,
  Stream,
  TargetOwnedError,
  diffSnapshot,
} from '@eltjs/elt';

import { SQLiteDestination, SQLiteSyncHistory } from './index.ts';
import { storedRows } from './testing/stored-rows.ts';
import { withWarehouse } from './testing/warehouse.ts';

// Notes keyed by id, read incrementally; with emitsDeletes, deletable, so
// a read can RESET.
const notes = new Stream({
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
const deletable = new Stream({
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
  emitsDeletes: true,
});

// Reads its ids in order, each note followed by a STATE that counts the
// notes read, and resumes after the count its state holds. With reset, a
// read starts over with a RESET of the stream; with hold, it waits after the
// note of that id, before its STATE, until its wait resolves; with fail, it throws at that id.
class Notes extends Source {
  readonly identity: string;
  protected readonly catalog: Catalog;
  readonly resumed: unknown[] = [];
  ids: readonly string[];
  reset = false;
  hold: { readonly at: string; readonly wait: () => Promise<void> } | undefined;
  fail: string | undefined;

  constructor(stream: Stream, ids: readonly string[], identity = 'notes') {
    super();
    this.identity = identity;
    this.catalog = new Catalog([stream]);
    this.ids = ids;
  }

  override coverage() {
    return { description: 'test', selection: {} };
  }

  override async currentAsOf() {
    return null;
  }

  // No test watches: each runs the pipeline itself.
  override changeSignals() {
    return [];
  }

  protected override async open() {
    return new AsyncDisposableStack();
  }

  protected override async *extract(
    _configuration: CopyConfiguration,
    state: unknown,
  ): AsyncGenerator<SourceMessage> {
    this.resumed.push(state);
    const from =
      !this.reset &&
      typeof state === 'object' &&
      state !== null &&
      'read' in state &&
      typeof state.read === 'number'
        ? state.read
        : 0;
    if (this.reset) yield { type: 'RESET', stream: 'notes' };
    for (const [index, id] of this.ids.entries()) {
      if (index < from) continue;
      if (id === this.fail) throw new Error(`note ${id} is unreadable`);
      yield { stream: 'notes', data: { id } };
      if (id === this.hold?.at) await this.hold.wait();
      yield { type: 'STATE', stream: 'notes', state: { read: index + 1 } };
    }
  }
}

// A file and a pipeline of one incremental copy of stream into it; the file
// keeps the copy's checkpoint.
function notesFile(
  directory: string,
  stream: Stream,
  destinationSyncMode: DestinationSyncMode,
) {
  const destination = withWarehouse(
    new SQLiteDestination({
      path: join(directory, 'data.sqlite'),
    }),
  );
  const pipeline = (source: Source) =>
    new Pipeline({
      clock: globalThis,
      history: new SQLiteSyncHistory(),
      connections: [
        new Connection({
          name: 'notes',
          source,
          destination,
          steps: [
            new Copy(stream, destination.table('notes'), {
              id: 'notes',
              syncMode: 'incremental',
              destinationSyncMode,
            }),
          ],
        }),
      ],
      admission: new SemaphoreSlim(1),
    });
  const loaded = () =>
    storedRows(destination.path, 'SELECT id FROM notes ORDER BY id').map(
      ({ id }) => String(id),
    );
  // The position that the copy's checkpoint committed, as JSON.
  const position = (): unknown => {
    const [row] = storedRows(
      destination.path,
      'SELECT position FROM zukhruf_checkpoints WHERE position IS NOT NULL',
    );
    return row === undefined ? undefined : JSON.parse(String(row.position));
  };
  return { destination, pipeline, loaded, position };
}

// What a run that rejects rejects with.
const rejection = (running: Promise<unknown>) =>
  running.then(
    () => assert.fail('the run succeeded'),
    (error: unknown) => error,
  );

test('a run that a newer run of its copy claimed commits nothing more: its next commit is fenced, it ends cancelled with CheckpointFencedError, and the newer run keeps its rows and its checkpoint', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-fenced-');
  const { pipeline, loaded, position } = notesFile(
    scratch.path,
    notes,
    'append',
  );
  const release = Promise.withResolvers<void>();
  const held = Promise.withResolvers<void>();
  const older = new Notes(notes, ['a', 'b']);
  older.hold = {
    at: 'b',
    wait: async () => {
      held.resolve();
      await release.promise;
    },
  };
  const olderRun = rejection(pipeline(older).run());
  await held.promise;

  const newer = new Notes(notes, ['a', 'b', 'c']);
  await pipeline(newer).run();
  release.resolve();
  const error = await olderRun;

  assert.ok(error instanceof PipelineError, String(error));
  const [outcome] = error.results;
  assert.equal(outcome?.cancelled, true);
  assert.ok(
    outcome?.failures[0]?.error instanceof CheckpointFencedError,
    String(outcome?.failures[0]?.error),
  );
  assert.deepEqual(newer.resumed, [{ read: 1 }]);
  // The older run's b never landed beside the newer run's.
  assert.deepEqual(loaded(), ['a', 'b', 'c']);
  assert.deepEqual(Reflect.get(Object(position()), 'state'), { read: 3 });
});

test('two connections whose copies load one table at once both prepare it, and only the first to commit writes it: the other fails its copy with TargetOwnedError at its commit, leaves no row and no checkpoint, and reads from the start once the table is free', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-owners-');
  const destination = withWarehouse(
    new SQLiteDestination({
      path: join(scratch.path, 'data.sqlite'),
    }),
  );
  const pipeline = (id: string, source: Source) =>
    new Pipeline({
      clock: globalThis,
      history: new SQLiteSyncHistory(),
      connections: [
        new Connection({
          name: id,
          source,
          destination,
          steps: [
            new Copy(notes, destination.table('notes'), {
              id,
              syncMode: 'incremental',
              destinationSyncMode: 'append',
            }),
          ],
        }),
      ],
      admission: new SemaphoreSlim(1),
    });
  const loaded = () =>
    storedRows(destination.path, 'SELECT id FROM notes ORDER BY id').map(
      ({ id }) => String(id),
    );
  // A run of source waits after its note at, once its copy prepared the
  // table and before it commits, until released.
  const holding = (source: Notes, at: string) => {
    const held = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    source.hold = {
      at,
      wait: async () => {
        held.resolve();
        await release.promise;
      },
    };
    return { held: held.promise, release: release.resolve };
  };
  const first = new Notes(notes, ['a']);
  const second = new Notes(notes, ['b']);
  const firstHeld = holding(first, 'a');
  const secondHeld = holding(second, 'b');
  const firstRun = pipeline('first', first).run();
  // What the second run ends with: its error, or that it committed.
  const secondRun = pipeline('second', second)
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
  const raced = loaded();
  await pipeline('first', first).clear();
  second.hold = undefined;
  await pipeline('second', second).run();

  assert.deepEqual(
    {
      refused:
        error instanceof PipelineError &&
        error.results.flatMap(({ failures }) =>
          failures.map(({ error }) => error instanceof TargetOwnedError),
        ),
      raced,
      resumed: second.resumed,
      loaded: loaded(),
    },
    { refused: [true], raced: ['a'], resumed: [null, null], loaded: ['b'] },
  );
  assert.ok(error instanceof PipelineError, String(error));
  assert.match(
    String(error.errors[0]),
    /Target notes is written by \{"copy":"first"\}; \{"copy":"second"\} cannot write it/,
  );
});

test('a checkpoint commit that fails after the stage merged leaves neither its rows nor its checkpoint, and the next run replays from the last checkpoint with no duplicate in an append target', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-merge-');
  const { destination, pipeline, loaded, position } = notesFile(
    scratch.path,
    notes,
    'append',
  );
  const source = new Notes(notes, ['a']);
  await pipeline(source).run();
  source.ids = ['a', 'b'];
  // The run's claim provisions the store's tables, which drops each trigger
  // the store did not declare, so the read makes the trigger after it.
  source.hold = {
    at: 'b',
    wait: async () => {
      using database = open(destination.path);
      database.exec(
        `CREATE TRIGGER refuse BEFORE UPDATE OF position ON zukhruf_checkpoints BEGIN SELECT RAISE(ABORT, 'disk full'); END`,
      );
    },
  };

  const error = await rejection(pipeline(source).run());
  const refused = { loaded: loaded(), position: position() };
  source.hold = undefined;
  {
    using database = open(destination.path);
    database.exec('DROP TRIGGER refuse');
  }
  await pipeline(source).run();

  assert.ok(error instanceof PipelineError, String(error));
  assert.match(String(error.errors[0]), /disk full/);
  assert.deepEqual(refused, {
    loaded: ['a'],
    position: {
      state: { read: 1 },
      reloading: false,
      declarations: Reflect.get(Object(refused.position), 'declarations'),
    },
  });
  assert.deepEqual(source.resumed, [null, { read: 1 }, { read: 1 }]);
  assert.deepEqual(loaded(), ['a', 'b']);
});

test('a stage merge that fails inside the commit leaves neither its rows nor its checkpoint, and the next run replays from the last checkpoint with no duplicate in an append target', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-merge-');
  const { destination, pipeline, loaded, position } = notesFile(
    scratch.path,
    notes,
    'append',
  );
  const source = new Notes(notes, ['a']);
  await pipeline(source).run();
  // The target's own table refuses the merge's rows, as a full disk or a
  // constraint of the database would.
  {
    using database = open(destination.path);
    database.exec(
      `CREATE TRIGGER refuse BEFORE INSERT ON raw_notes BEGIN SELECT RAISE(ABORT, 'merge refused'); END`,
    );
  }
  source.ids = ['a', 'b'];

  const error = await rejection(pipeline(source).run());
  const refused = { loaded: loaded(), position: position() };
  {
    using database = open(destination.path);
    database.exec('DROP TRIGGER refuse');
  }
  await pipeline(source).run();

  assert.ok(error instanceof PipelineError, String(error));
  assert.match(String(error.errors[0]), /merge refused/);
  assert.deepEqual(refused, {
    loaded: ['a'],
    position: {
      state: { read: 1 },
      reloading: false,
      declarations: Reflect.get(Object(refused.position), 'declarations'),
    },
  });
  assert.deepEqual(source.resumed, [null, { read: 1 }, { read: 1 }]);
  assert.deepEqual(loaded(), ['a', 'b']);
});

void test.each(
  [
    {
      binding: 'source identity',
      identity: 'moved',
      target: 'notes',
      mode: 'append',
    },
    { binding: 'target', identity: 'notes', target: 'moved', mode: 'append' },
    {
      binding: 'selection',
      identity: 'notes',
      target: 'notes',
      mode: 'append_dedup',
    },
  ] as const,
  ({ binding, identity, target, mode }) =>
    test(`a copy whose ${binding} changed reads from no checkpoint, with no error, and the checkpoint of its old binding stays`, async () => {
      await using scratch = await new TemporaryFiles().directory(
        'elt-binding-',
      );
      const destination = withWarehouse(
        new SQLiteDestination({
          path: join(scratch.path, 'data.sqlite'),
        }),
      );
      const run = (
        source: Source,
        to: string,
        destinationSyncMode: DestinationSyncMode,
      ) =>
        new Pipeline({
          clock: globalThis,
          history: new SQLiteSyncHistory(),
          connections: [
            new Connection({
              name: 'notes',
              source,
              destination,
              steps: [
                new Copy(notes, destination.table(to), {
                  id: 'notes',
                  syncMode: 'incremental',
                  destinationSyncMode,
                }),
              ],
            }),
          ],
          admission: new SemaphoreSlim(1),
        }).run();
      const checkpoints = () =>
        storedRows(
          destination.path,
          'SELECT stream, partition, checkpoint_id, position FROM zukhruf_checkpoints ORDER BY stream',
        );
      await run(new Notes(notes, ['a']), 'notes', 'append');
      const [old] = checkpoints();
      const changed = new Notes(notes, ['a', 'b'], identity);

      await run(changed, target, mode);

      assert.deepEqual(changed.resumed, [null]);
      const after = checkpoints();
      assert.equal(after.length, 2);
      assert.deepEqual(
        after.filter(({ stream }) => stream === old?.stream),
        [old],
      );
    }),
);

test('a reload commits its checkpoints as reloading until it completes, resumes in the hidden target from them, and its completion commits them as no longer reloading', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-reload-');
  const { pipeline, loaded, position } = notesFile(
    scratch.path,
    deletable,
    'append_dedup',
  );
  const source = new Notes(deletable, ['a']);
  await pipeline(source).run();
  source.reset = true;
  source.ids = ['a', 'b', 'c'];
  source.fail = 'c';
  await assert.rejects(pipeline(source).run(), PipelineError);
  const midway = { loaded: loaded(), position: position() };
  source.reset = false;
  source.fail = undefined;

  await pipeline(source).run();

  assert.deepEqual(
    {
      loaded: midway.loaded,
      state: Reflect.get(Object(midway.position), 'state'),
      reloading: Reflect.get(Object(midway.position), 'reloading'),
    },
    { loaded: ['a'], state: { read: 2 }, reloading: true },
  );
  assert.deepEqual(source.resumed, [null, { read: 1 }, { read: 2 }]);
  assert.deepEqual(loaded(), ['a', 'b', 'c']);
  assert.deepEqual(
    {
      state: Reflect.get(Object(position()), 'state'),
      reloading: Reflect.get(Object(position()), 'reloading'),
    },
    { state: { read: 3 }, reloading: false },
  );
});

test('a clear while a run of the copy is live fences that run, which ends cancelled: nothing it commits lands in the emptied target, and the next run reads from no checkpoint', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-clear-');
  const { pipeline, loaded, position } = notesFile(
    scratch.path,
    notes,
    'append',
  );
  const release = Promise.withResolvers<void>();
  const held = Promise.withResolvers<void>();
  const live = new Notes(notes, ['a', 'b']);
  live.hold = {
    at: 'b',
    wait: async () => {
      held.resolve();
      await release.promise;
    },
  };
  const running = rejection(pipeline(live).run());
  await held.promise;

  await pipeline(new Notes(notes, [])).clear();
  release.resolve();
  const error = await running;
  const cleared = { loaded: loaded(), position: position() };
  const next = new Notes(notes, ['a', 'b']);
  await pipeline(next).run();

  assert.ok(error instanceof PipelineError, String(error));
  assert.equal(error.results[0]?.cancelled, true);
  assert.ok(
    error.results[0]?.failures[0]?.error instanceof CheckpointFencedError,
    String(error.results[0]?.failures[0]?.error),
  );
  assert.deepEqual(cleared, { loaded: [], position: undefined });
  assert.deepEqual(next.resumed, [null]);
  assert.deepEqual(loaded(), ['a', 'b']);
});

test('a clear that fails after it emptied the table keeps the rows and the checkpoint, so the next run of an append copy adds nothing', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-clear-');
  const { destination, pipeline, loaded, position } = notesFile(
    scratch.path,
    notes,
    'append',
  );
  const source = new Notes(notes, ['a', 'b']);
  await pipeline(source).run();
  const saved = position();
  {
    using database = open(destination.path);
    database.exec(
      `CREATE TRIGGER refuse AFTER DELETE ON raw_notes WHEN NOT EXISTS (SELECT 1 FROM raw_notes) BEGIN SELECT RAISE(ABORT, 'disk full'); END`,
    );
  }

  await assert.rejects(pipeline(source).clear(), /disk full/);
  const kept = { loaded: loaded(), position: position() };
  {
    using database = open(destination.path);
    database.exec('DROP TRIGGER refuse');
  }
  await pipeline(source).run();

  assert.deepEqual(kept, { loaded: ['a', 'b'], position: saved });
  assert.deepEqual(source.resumed, [null, { read: 2 }]);
  assert.deepEqual(loaded(), ['a', 'b']);
});

test('a run after a clear loads each row of an append copy once, from no checkpoint', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-clear-');
  const { pipeline, loaded, position } = notesFile(
    scratch.path,
    notes,
    'append',
  );
  const source = new Notes(notes, ['a', 'b']);
  await pipeline(source).run();

  await pipeline(source).clear();
  const cleared = { loaded: loaded(), position: position() };
  await pipeline(source).run();

  assert.deepEqual(cleared, { loaded: [], position: undefined });
  assert.deepEqual(source.resumed, [null, null]);
  assert.deepEqual(loaded(), ['a', 'b']);
});

test('a clear that is refused, as another copy owns the target, keeps the checkpoint of the copy', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-clear-');
  const destination = withWarehouse(
    new SQLiteDestination({ path: join(scratch.path, 'data.sqlite') }),
  );
  const pipeline = (id: string) => {
    const source = new Notes(notes, [id]);
    return new Pipeline({
      clock: globalThis,
      history: new SQLiteSyncHistory(),
      connections: [
        new Connection({
          name: id,
          source,
          destination,
          steps: [
            new Copy(notes, destination.table('notes'), {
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
    storedRows(
      destination.path,
      'SELECT consumer_group, position FROM zukhruf_checkpoints WHERE position IS NOT NULL ORDER BY consumer_group',
    );
  await pipeline('first').run();
  // A dropped table releases its owner, so another copy can take it.
  {
    using database = open(destination.path);
    database.exec('DROP TABLE raw_notes');
  }
  await pipeline('second').run();
  const saved = checkpoints();

  await assert.rejects(pipeline('first').clear(), TargetOwnedError);

  assert.deepEqual(
    saved.map(({ consumer_group }) => consumer_group),
    ['first', 'second'],
  );
  assert.deepEqual(checkpoints(), saved);
  assert.deepEqual(
    storedRows(destination.path, 'SELECT id FROM notes').map(({ id }) => id),
    ['second'],
  );
});

test('a checkpoint whose position another version of its format wrote fails the copy with IncompatibleCheckpointError, and leaves its rows', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-format-');
  const { destination, pipeline, loaded } = notesFile(
    scratch.path,
    notes,
    'append',
  );
  const source = new Notes(notes, ['a']);
  await pipeline(source).run();
  {
    using database = open(destination.path);
    database.exec('UPDATE zukhruf_checkpoints SET version = 2');
  }

  const error = await rejection(pipeline(source).run());

  assert.ok(error instanceof PipelineError, String(error));
  assert.ok(
    error.errors[0] instanceof IncompatibleCheckpointError,
    String(error.errors[0]),
  );
  assert.deepEqual(source.resumed, [null]);
  assert.deepEqual(loaded(), ['a']);
});

// Titled notes, read as a snapshot that the upstream lists whole each time.
const titled = new Stream({
  name: 'notes',
  jsonSchema: {
    type: 'object',
    description: 'A note.',
    properties: {
      id: { type: 'string', description: 'Note id.' },
      title: { type: 'string', description: 'Note title.' },
    },
    required: ['id', 'title'],
  },
  primaryKey: ['id'],
  supportedSyncModes: ['incremental'],
  sourceDefinedCursor: true,
  emitsDeletes: true,
});

// Lists its rows, and diffs them with the snapshot of the last scan; with
// continues, a run lists one part of a scan that a later run goes on with.
class Titles extends Source {
  readonly identity = 'titles';
  protected readonly catalog = new Catalog([titled]);
  rows: readonly { readonly id: string; readonly title: string }[];
  continues = false;

  constructor(
    rows: readonly { readonly id: string; readonly title: string }[],
  ) {
    super();
    this.rows = rows;
  }

  override coverage() {
    return { description: 'test', selection: {} };
  }

  override async currentAsOf() {
    return null;
  }

  override changeSignals() {
    return [];
  }

  protected override async open() {
    return new AsyncDisposableStack();
  }

  protected override extract(
    configuration: CopyConfiguration,
    _state: unknown,
    _partition: null,
    _context: AsyncDisposableStack,
    signal: AbortSignal | undefined,
    states: PartitionStates,
  ): AsyncGenerator<SourceMessage> {
    return diffSnapshot(configuration, this.rows, states, {
      policy: new ClosedWorld(),
      continues: this.continues,
      signal,
    });
  }
}

// Titles whose read first makes the table written and the triggers that log
// into it each write of a map state. The read makes them because the run's
// claim, before it, provisions the store's tables, which drops each trigger
// that the store did not declare.
class WrittenTitles extends Titles {
  readonly path: string;

  constructor(
    path: string,
    rows: readonly { readonly id: string; readonly title: string }[],
  ) {
    super(rows);
    this.path = path;
  }

  protected override async *extract(
    configuration: CopyConfiguration,
    state: unknown,
    partition: null,
    context: AsyncDisposableStack,
    signal: AbortSignal | undefined,
    states: PartitionStates,
  ): AsyncGenerator<SourceMessage> {
    {
      using database = open(this.path);
      database.exec(`
        CREATE TABLE written (state TEXT NOT NULL, key TEXT NOT NULL);
        CREATE TRIGGER inserted AFTER INSERT ON zukhruf_checkpoint_states BEGIN INSERT INTO written VALUES (NEW.state, NEW.key); END;
        CREATE TRIGGER updated AFTER UPDATE ON zukhruf_checkpoint_states BEGIN INSERT INTO written VALUES (NEW.state, NEW.key); END;
        CREATE TRIGGER deleted AFTER DELETE ON zukhruf_checkpoint_states BEGIN INSERT INTO written VALUES (OLD.state, OLD.key); END;
      `);
    }
    yield* super.extract(
      configuration,
      state,
      partition,
      context,
      signal,
      states,
    );
  }
}

const scanned = [
  { id: 'a', title: 'Groceries' },
  { id: 'b', title: 'Trip' },
  { id: 'c', title: 'Books' },
];

void test.each(
  [
    {
      scan: 'lists every row as the last scan did',
      rows: scanned,
      written: [],
    },
    {
      scan: 'lists one changed row',
      rows: scanned.with(1, { id: 'b', title: 'Trip to Rome' }),
      // The store keeps each key as JSON text.
      written: [{ state: 'snapshot', key: JSON.stringify('["b"]') }],
    },
  ],
  ({ scan, rows, written }) =>
    test(`a commit of a plain snapshot whose scan ${scan} writes only the keys that changed into its map state`, async () => {
      await using scratch = await new TemporaryFiles().directory(
        'elt-snapshot-keys-',
      );
      const { destination, pipeline } = notesFile(
        scratch.path,
        titled,
        'append_dedup',
      );
      await pipeline(new Titles(scanned)).run();

      await pipeline(new WrittenTitles(destination.path, rows)).run();

      assert.deepEqual(
        storedRows(destination.path, 'SELECT state, key FROM written'),
        written,
      );
      assert.deepEqual(
        storedRows(destination.path, 'SELECT id, title FROM notes ORDER BY id'),
        rows,
      );
    }),
);

test('a plain snapshot scanned in parts keeps the keys of its open parts in the map state snapshot:listed, and the part that ends the scan removes them and deletes the key that no part listed', async () => {
  await using scratch = await new TemporaryFiles().directory(
    'elt-snapshot-parts-',
  );
  const { destination, pipeline } = notesFile(
    scratch.path,
    titled,
    'append_dedup',
  );
  const source = new Titles(scanned);
  await pipeline(source).run();
  // The store keeps each key as JSON text.
  const keys = (state: string) =>
    storedRows(
      destination.path,
      `SELECT key FROM zukhruf_checkpoint_states WHERE state = '${state}' ORDER BY key`,
    ).map(({ key }) => key);
  const ids = () =>
    storedRows(destination.path, 'SELECT id FROM notes ORDER BY id').map(
      ({ id }) => id,
    );
  source.rows = scanned.slice(0, 1);
  source.continues = true;
  await pipeline(source).run();
  const open = { listed: keys('snapshot:listed'), ids: ids() };
  source.rows = scanned.slice(1, 2);
  source.continues = false;

  await pipeline(source).run();

  assert.deepEqual(
    {
      open,
      listed: keys('snapshot:listed'),
      snapshot: keys('snapshot'),
      ids: ids(),
    },
    {
      open: { listed: [JSON.stringify('["a"]')], ids: ['a', 'b', 'c'] },
      listed: [],
      snapshot: [JSON.stringify('["a"]'), JSON.stringify('["b"]')],
      ids: ['a', 'b'],
    },
  );
});

void test.each(
  [
    {
      file: 'a data file that its host made owner-only',
      before: (path: string) => chmodSync(path, 0o600),
      modes: [0o600, 0o600, 0o600],
    },
    {
      file: 'a data file that its host made readable by others',
      before: (path: string) => chmodSync(path, 0o644),
      modes: [0o644, 0o644, 0o644],
    },
  ],
  ({ file, before, modes }) =>
    test(
      `${file} gives its -wal and -shm files its mode, which the destination keeps as it writes`,
      {
        skip:
          process.platform === 'win32' ? 'Windows has no file modes' : false,
      },
      async () => {
        await using scratch = await new TemporaryFiles().directory(
          'elt-file-mode-',
        );
        const { destination, pipeline } = notesFile(
          scratch.path,
          notes,
          'append',
        );
        before(destination.path);
        // SQLite deletes the -wal and -shm files at the last close, so a
        // connection stays open while the destination writes.
        using reader = open(destination.path);
        reader.prepare('SELECT 1 FROM sqlite_schema').get();

        await pipeline(new Notes(notes, ['a'])).run();

        assert.deepEqual(
          ['', '-wal', '-shm'].map(
            (suffix) => statSync(`${destination.path}${suffix}`).mode & 0o777,
          ),
          modes,
        );
      },
    ),
);

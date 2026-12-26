import assert from 'node:assert/strict';
import { constants } from 'node:sqlite';
import { test } from 'node:test';

import { Gauge, SemaphoreSlim } from '@zukhruf/async';
import { CheckpointStore } from '@zukhruf/checkpoint';
import { SqliteDatabase } from '@zukhruf/database/sqlite';
import { ClosedWorld } from '@zukhruf/snapshot-differential';
import { open } from '@zukhruf/sqlite-open';

import {
  Catalog,
  Connection,
  Copy,
  type CopyConfiguration,
  Destination,
  type FailureType,
  type Load,
  type PartitionStates,
  Pipeline,
  Source,
  type SourceMessage,
  type Stage,
  Stream,
  SyncHistory,
  Target,
  type Upstream,
  type WriteOperation,
  Writer,
  diffGroupedSnapshot,
  diffSnapshot,
  resumeGroupedSnapshot,
} from './index.ts';

const items = new Stream({
  name: 'items',
  jsonSchema: {
    type: 'object',
    properties: { id: { type: 'string' }, version: { type: 'integer' } },
    required: ['id', 'version'],
  },
  primaryKey: ['id'],
  supportedSyncModes: ['incremental'],
  sourceDefinedCursor: true,
  emitsDeletes: true,
});

type Item = { readonly id: string; readonly version: number };

// What the test sets the upstream to: a watch finds it changed at each check
// after the test moved it.
class UpstreamGauge extends Gauge<number> {
  moves = 0;

  protected async read(): Promise<number> {
    return this.moves;
  }
}

// A source that lists every item of its upstream in one diffSnapshot scan.
class Items extends Source {
  readonly identity = 'items';
  protected readonly catalog = new Catalog([items]);
  readonly gauge = new UpstreamGauge();
  rows: readonly Item[];
  // The id at which a scan throws, failing the pass.
  failAt: string | null = null;

  constructor(rows: readonly Item[]) {
    super();
    this.rows = rows;
  }

  override coverage() {
    return { description: 'test', selection: {} };
  }

  override async upstream(): Promise<Upstream> {
    return { kind: 'live' };
  }

  override changeSignals(streams: readonly Stream[]) {
    return [{ gauge: this.gauge, streams, interval: 5, timeout: 1000 }];
  }

  protected override async open() {
    return new AsyncDisposableStack();
  }

  protected override async *extract(
    configuration: CopyConfiguration,
    _state: unknown,
    _partition: unknown,
    _context: AsyncDisposable,
    signal: AbortSignal | undefined,
    states: PartitionStates,
  ): AsyncGenerator<SourceMessage> {
    const { rows, failAt } = this;
    function* scan() {
      for (const row of rows) {
        if (row.id === failAt) throw new Error(`Item ${row.id} did not answer`);
        yield row;
      }
    }
    yield* diffSnapshot(configuration, scan(), states, {
      policy: new ClosedWorld(),
      signal,
    });
  }
}

// The items of the upstream in one diffGroupedSnapshot scan, in groups by the
// first letter of their id, each fingerprinted by its rows.
class GroupedItems extends Items {
  protected override async *extract(
    configuration: CopyConfiguration,
    _state: unknown,
    _partition: unknown,
    _context: AsyncDisposable,
    signal: AbortSignal | undefined,
    states: PartitionStates,
  ): AsyncGenerator<SourceMessage> {
    await using snapshot = await resumeGroupedSnapshot(configuration, states);
    const groups = Map.groupBy(this.rows, ({ id }) => id.slice(0, 1));
    yield* diffGroupedSnapshot(
      configuration,
      Array.from(groups, ([key, rows]) => ({
        key,
        fingerprint: JSON.stringify(rows),
        records: () => rows,
      })),
      snapshot,
      { policy: new ClosedWorld(), signal },
    );
  }
}

class Named extends Target {}

class Rowless extends Writer<'sqlite'> {
  async clear(): Promise<void> {}
}

// Keeps the committed rows by id in memory, and the checkpoints in a
// CheckpointStore over SQLite in memory. SQLite's authorizer counts each
// statement that reads the values of the map states, which only a read of a
// snapshot does: a commit writes them, and a claim reads the checkpoint.
class Rows extends Destination<Named, 'sqlite'> {
  readonly supportedDestinationSyncModes = Object.freeze([
    'append_dedup',
  ] as const);
  readonly #database = open(':memory:');
  readonly store = new CheckpointStore(new SqliteDatabase(this.#database));
  readonly rows = new Map<string, number>();
  snapshotReads = 0;
  // How many commits of a stage to refuse, from the next one.
  refusals = 0;

  constructor() {
    super();
    this.#database.setAuthorizer((action, table, column) => {
      if (
        action === constants.SQLITE_READ &&
        table === 'zukhruf_checkpoint_states' &&
        column === 'value'
      )
        this.snapshotReads++;
      return constants.SQLITE_OK;
    });
  }

  override location(): string {
    return 'items';
  }

  override createWriter(
    configuration: CopyConfiguration,
    target: Named,
  ): Rowless {
    this.validateConfiguration(configuration, target);
    return new Rowless(configuration.stream);
  }

  override async load(): Promise<Load<Named, 'sqlite'>> {
    return {
      checkpoints: this.store,
      prepare: async () => this.#stage(),
      [Symbol.asyncDispose]: async () => {},
    };
  }

  override async checkpoints() {
    return { store: this.store, [Symbol.asyncDispose]: async () => {} };
  }

  override failureType(): FailureType {
    return 'system';
  }

  #stage(): Stage<'sqlite'> {
    const pending: WriteOperation[] = [];
    return {
      fresh: false,
      reloading: false,
      values: async function* () {},
      apply: async (operation) => {
        pending.push(operation);
      },
      // The rows commit before the checkpoint, as a store elsewhere than the
      // destination's database takes no write.
      commit: async (checkpoint) => {
        if (this.refusals > 0) {
          this.refusals--;
          throw new Error('The store refused the commit');
        }
        for (const operation of pending.splice(0)) {
          if (operation.type === 'RECORD') {
            const { data } = operation;
            assert.ok(isItem(data));
            this.rows.set(data.id, data.version);
          } else if (operation.type === 'DELETE')
            this.rows.delete(String(operation.key['id']));
        }
        await checkpoint?.(undefined);
      },
      complete: async (checkpoint) => {
        await checkpoint?.(undefined);
      },
      discard: async () => {
        pending.length = 0;
      },
      [Symbol.asyncDispose]: async () => {},
    };
  }
}

class Unrecorded extends SyncHistory<Named> {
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

// The pipeline of one connection that copies the source's items into
// destination incrementally.
const itemsPipeline = (source: Items, destination: Rows) =>
  new Pipeline({
    clock: globalThis,
    history: new Unrecorded(),
    connections: [
      new Connection({
        name: 'items',
        source,
        destination,
        steps: [
          new Copy(items, new Named(), {
            id: 'items',
            syncMode: 'incremental',
            destinationSyncMode: 'append_dedup',
          }),
        ],
      }),
    ],
    admission: new SemaphoreSlim(1),
  });

// What one pass of a watch loaded, whether it failed, whether it read the
// snapshot from the checkpoint store, and the rows after it.
type Watched = {
  readonly count: number;
  readonly deleted: number;
  readonly failed: boolean;
  readonly snapshot: 'read' | 'kept';
  readonly rows: Readonly<Record<string, number>>;
};

// Watches the source into destination: after the pass of each step's index,
// runs the step, then moves the upstream, which starts the next pass, until
// the passes outnumber the steps.
async function watched(
  source: Items,
  destination: Rows,
  steps: readonly (() => Promise<void> | void)[],
): Promise<Watched[]> {
  const stop = new AbortController();
  const passes: Watched[] = [];
  let reads = destination.snapshotReads;
  for await (const event of itemsPipeline(source, destination).watch({
    signal: stop.signal,
  })) {
    if (event.kind !== 'pass') continue;
    const [outcome] = event.outcomes;
    assert.ok(outcome);
    passes.push({
      count: outcome.count,
      deleted: outcome.deleted,
      failed: outcome.failures.length > 0,
      snapshot: destination.snapshotReads > reads ? 'read' : 'kept',
      rows: Object.fromEntries(destination.rows),
    });
    const step = steps[passes.length - 1];
    if (step === undefined) {
      stop.abort();
      continue;
    }
    await step();
    reads = destination.snapshotReads;
    source.gauge.moves++;
  }
  return passes;
}

const item = (id: string, version: number): Item => ({ id, version });

// Whether a record that the pipeline gave the stage is an item.
function isItem(data: unknown): data is Item {
  return (
    typeof data === 'object' &&
    data !== null &&
    'id' in data &&
    typeof data.id === 'string' &&
    'version' in data &&
    typeof data.version === 'number'
  );
}

test('a pass of a watch with nothing changed diffs against the snapshot index of the pass before it, and reads no snapshot from the store', async () => {
  const destination = new Rows();
  const source = new Items([item('a', 1), item('b', 1)]);

  const passes = await watched(source, destination, [() => {}]);

  assert.deepEqual(passes, [
    {
      count: 2,
      deleted: 0,
      failed: false,
      snapshot: 'read',
      rows: { a: 1, b: 1 },
    },
    {
      count: 0,
      deleted: 0,
      failed: false,
      snapshot: 'kept',
      rows: { a: 1, b: 1 },
    },
  ]);
});

test('changes and deletions across three passes of a watch load as they do from the store, against the kept index', async () => {
  const destination = new Rows();
  const source = new Items([item('a', 1), item('b', 1), item('c', 1)]);

  const passes = await watched(source, destination, [
    () => {
      source.rows = [item('a', 2), item('b', 1)];
    },
    () => {
      source.rows = [item('a', 2), item('b', 2), item('d', 1)];
    },
  ]);

  assert.deepEqual(passes, [
    {
      count: 3,
      deleted: 0,
      failed: false,
      snapshot: 'read',
      rows: { a: 1, b: 1, c: 1 },
    },
    {
      count: 1,
      deleted: 1,
      failed: false,
      snapshot: 'kept',
      rows: { a: 2, b: 1 },
    },
    {
      count: 2,
      deleted: 0,
      failed: false,
      snapshot: 'kept',
      rows: { a: 2, b: 2, d: 1 },
    },
  ]);
});

test('a pass after another pipeline committed the checkpoint reads the snapshot from the store again, and loads only what changed since that commit', async () => {
  const destination = new Rows();
  const source = new Items([item('a', 1), item('b', 1)]);
  const other = new Items([item('a', 2), item('b', 1), item('c', 1)]);

  const passes = await watched(source, destination, [
    async () => {
      await itemsPipeline(other, destination).run();
      source.rows = other.rows;
    },
  ]);

  assert.deepEqual(passes, [
    {
      count: 2,
      deleted: 0,
      failed: false,
      snapshot: 'read',
      rows: { a: 1, b: 1 },
    },
    {
      count: 0,
      deleted: 0,
      failed: false,
      snapshot: 'read',
      rows: { a: 2, b: 1, c: 1 },
    },
  ]);
});

test('a pass whose commit the store refused leaves no index ahead of the checkpoint: the next pass reads the snapshot again and loads what the refused commit held', async () => {
  const destination = new Rows();
  const source = new Items([item('a', 1), item('b', 1)]);

  const passes = await watched(source, destination, [
    () => {
      source.rows = [item('a', 1), item('b', 1), item('c', 1)];
      destination.refusals = 1;
    },
    () => {},
  ]);

  assert.deepEqual(passes, [
    {
      count: 2,
      deleted: 0,
      failed: false,
      snapshot: 'read',
      rows: { a: 1, b: 1 },
    },
    {
      count: 0,
      deleted: 0,
      failed: true,
      snapshot: 'kept',
      rows: { a: 1, b: 1 },
    },
    {
      count: 1,
      deleted: 0,
      failed: false,
      snapshot: 'read',
      rows: { a: 1, b: 1, c: 1 },
    },
  ]);
});

test('a pass that fails after its first STATE committed keeps the index of that STATE, and the next pass loads the rest of the scan once and deletes what vanished', async () => {
  const destination = new Rows();
  const old = Array.from({ length: 5 }, (_, index) => item(`k${index}`, 1));
  const fresh = Array.from({ length: 25_000 }, (_, index) =>
    item(`n${index}`, 1),
  );
  const source = new Items(old);

  const passes = await watched(source, destination, [
    () => {
      source.rows = fresh;
      source.failAt = 'n15000';
    },
    () => {
      source.failAt = null;
    },
  ]);

  assert.deepEqual(
    passes.map(({ rows, ...pass }) => ({
      ...pass,
      rows: Object.keys(rows).length,
      old: Object.keys(rows).filter((id) => id.startsWith('k')).length,
    })),
    [
      {
        count: 5,
        deleted: 0,
        failed: false,
        snapshot: 'read',
        rows: 5,
        old: 5,
      },
      {
        count: 10_000,
        deleted: 0,
        failed: true,
        snapshot: 'kept',
        rows: 10_005,
        old: 5,
      },
      {
        count: 15_000,
        deleted: 5,
        failed: false,
        snapshot: 'kept',
        rows: 25_000,
        old: 0,
      },
    ],
  );
});

test('a pass of a watch with nothing changed diffs its groups against the grouped snapshot index of the pass before it, and reads no snapshot from the store', async () => {
  const destination = new Rows();
  const source = new GroupedItems([
    item('a1', 1),
    item('a2', 1),
    item('b1', 1),
  ]);

  const passes = await watched(source, destination, [() => {}, () => {}]);

  assert.deepEqual(
    passes.map(({ snapshot, count }) => ({ snapshot, count })),
    [
      { snapshot: 'read', count: 3 },
      { snapshot: 'kept', count: 0 },
      { snapshot: 'kept', count: 0 },
    ],
  );
  assert.deepEqual(passes.at(-1)?.rows, { a1: 1, a2: 1, b1: 1 });
});

test('changes and deletions of groups across three passes of a watch load as they do from the store, against the kept grouped index', async () => {
  const destination = new Rows();
  const source = new GroupedItems([
    item('a1', 1),
    item('a2', 1),
    item('b1', 1),
  ]);

  const passes = await watched(source, destination, [
    () => {
      source.rows = [item('a1', 2), item('b1', 1)];
    },
    () => {
      source.rows = [item('a1', 2), item('c1', 1)];
    },
  ]);

  assert.deepEqual(passes, [
    {
      count: 3,
      deleted: 0,
      failed: false,
      snapshot: 'read',
      rows: { a1: 1, a2: 1, b1: 1 },
    },
    {
      count: 1,
      deleted: 1,
      failed: false,
      snapshot: 'kept',
      rows: { a1: 2, b1: 1 },
    },
    {
      count: 1,
      deleted: 1,
      failed: false,
      snapshot: 'kept',
      rows: { a1: 2, c1: 1 },
    },
  ]);
});

test('a grouped pass after another pipeline committed the checkpoint, or reset it, reads the snapshot from the store again', async () => {
  const destination = new Rows();
  const source = new GroupedItems([item('a1', 1), item('b1', 1)]);
  const other = new GroupedItems([item('a1', 2), item('b1', 1), item('c1', 1)]);

  const passes = await watched(source, destination, [
    async () => {
      await itemsPipeline(other, destination).run();
      source.rows = other.rows;
    },
    async () => {
      await itemsPipeline(other, destination).reset();
    },
  ]);

  assert.deepEqual(passes, [
    {
      count: 2,
      deleted: 0,
      failed: false,
      snapshot: 'read',
      rows: { a1: 1, b1: 1 },
    },
    {
      count: 0,
      deleted: 0,
      failed: false,
      snapshot: 'read',
      rows: { a1: 2, b1: 1, c1: 1 },
    },
    {
      count: 3,
      deleted: 0,
      failed: false,
      snapshot: 'read',
      rows: { a1: 2, b1: 1, c1: 1 },
    },
  ]);
});

test('a grouped pass whose commit the store refused leaves no index ahead of the checkpoint: the next pass reads the snapshot again and loads what the refused commit held', async () => {
  const destination = new Rows();
  const source = new GroupedItems([item('a1', 1), item('b1', 1)]);

  const passes = await watched(source, destination, [
    () => {
      source.rows = [item('a1', 1), item('b1', 1), item('c1', 1)];
      destination.refusals = 1;
    },
    () => {},
  ]);

  assert.deepEqual(passes, [
    {
      count: 2,
      deleted: 0,
      failed: false,
      snapshot: 'read',
      rows: { a1: 1, b1: 1 },
    },
    {
      count: 0,
      deleted: 0,
      failed: true,
      snapshot: 'kept',
      rows: { a1: 1, b1: 1 },
    },
    {
      count: 1,
      deleted: 0,
      failed: false,
      snapshot: 'read',
      rows: { a1: 1, b1: 1, c1: 1 },
    },
  ]);
});

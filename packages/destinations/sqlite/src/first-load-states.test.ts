import assert from 'node:assert/strict';
import { join } from 'node:path';

import { SemaphoreSlim } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { test } from '@zukhruf/parameterized-test';
import { ClosedWorld } from '@zukhruf/snapshot-differential';

import {
  Catalog,
  Connection,
  Copy,
  type CopyConfiguration,
  type PartitionStates,
  Pipeline,
  PipelineError,
  Source,
  type SourceMessage,
  Stream,
  type Upstream,
  diffGroupedSnapshot,
  diffSnapshot,
  resumeGroupedSnapshot,
} from '@eltjs/elt';

import { SQLiteDestination, SQLiteSyncHistory } from './index.ts';
import { storedRows } from './testing/stored-rows.ts';
import { withWarehouse } from './testing/warehouse.ts';

const items = new Stream({
  name: 'items',
  jsonSchema: {
    type: 'object',
    description: 'An item.',
    properties: { id: { type: 'string', description: 'Id of the item.' } },
    required: ['id'],
  },
  primaryKey: ['id'],
  supportedSyncModes: ['incremental'],
  sourceDefinedCursor: true,
  emitsDeletes: true,
});

// A source that lists every item of its upstream in one scan: through
// diffSnapshot, or with grouped, through diffGroupedSnapshot with each item
// in a group of its own.
class Items extends Source {
  readonly identity = 'items';
  readonly streams = [items];
  protected readonly catalog = new Catalog([items]);
  readonly grouped: boolean;
  // Each item as its group and its id.
  items: readonly (readonly [group: string, id: string])[] = [];
  // The id at which a scan stops, failing the run.
  failAt: string | undefined;
  // The state that the source writes after a scan, as a cursor.
  cursor: unknown = null;
  // The state that the last scan resumed from.
  resumed: unknown = null;
  // The state of each STATE that the last scan yielded.
  states: unknown[] = [];

  constructor(grouped: boolean) {
    super();
    this.grouped = grouped;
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
    configuration: CopyConfiguration,
    state: unknown,
    _partition: unknown,
    _context: AsyncDisposable,
    signal: AbortSignal | undefined,
    states: PartitionStates,
  ): AsyncGenerator<SourceMessage> {
    const listed = this.items;
    const failAt = this.failAt;
    function* scan() {
      for (const [group, id] of listed) {
        if (id === failAt) throw new Error(`Item ${id} did not answer`);
        yield [group, id] as const;
      }
    }
    const options = {
      policy: new ClosedWorld(),
      state: { from: state, to: this.cursor },
      signal,
    };
    this.resumed = state;
    this.states = [];
    await using snapshot = await resumeGroupedSnapshot(configuration, states);
    const messages = this.grouped
      ? diffGroupedSnapshot(
          configuration,
          scan().map(([group, id]) => ({
            key: group,
            fingerprint: 'v1',
            records: () => [{ id }],
          })),
          snapshot,
          options,
        )
      : diffSnapshot(
          configuration,
          scan().map(([, id]) => ({ id })),
          states,
          options,
        );
    for await (const message of messages) {
      if ('type' in message && message.type === 'STATE')
        this.states.push(message.state);
      yield message;
    }
  }
}

// The items from to to, each in a group of its own.
const range = (from: number, to: number) =>
  Array.from({ length: to - from }, (_, index) => {
    const position = from + index;
    return [`g${position}`, `k${position}`] as const;
  });

// A destination and a run of an incremental copy of the source's items.
function itemsFile(directory: string) {
  const destination = withWarehouse(
    new SQLiteDestination({ path: join(directory, 'data.sqlite') }),
  );
  const run = async (source: Items) =>
    (
      await new Pipeline({
        clock: globalThis,
        history: new SQLiteSyncHistory(),
        connections: [
          new Connection({
            name: 'items',
            source,
            destination,
            steps: [
              new Copy(items, destination.table('items'), {
                id: 'items',
                syncMode: 'incremental',
                destinationSyncMode: 'append_dedup',
              }),
            ],
          }),
        ],
        admission: new SemaphoreSlim(1),
      }).run()
    ).map(({ count, deleted }) => ({ count, deleted }));
  // How many rows the table holds, how many ids, and whether it holds k0.
  const loaded = () =>
    storedRows(
      destination.path,
      "SELECT count(*) AS rows, count(DISTINCT id) AS ids, max(id = 'k0') AS k0 FROM items",
    )[0];
  return { run, loaded };
}

const modes = [{ grouped: false }, { grouped: true }];

void test.each(modes, ({ grouped }) =>
  test(`a first load of 25,000 items ${grouped ? 'in groups' : 'in one diff'} commits a STATE after every 10,000 new items and one at its end, and the next scan loads nothing`, async () => {
    await using scratch = await new TemporaryFiles().directory('elt-states-');
    const { run, loaded } = itemsFile(scratch.path);
    const source = new Items(grouped);
    source.items = range(0, 25_000);

    const first = await run(source);
    const states = source.states.length;
    const next = await run(source);

    assert.deepEqual(
      { first, states, loaded: loaded(), next },
      {
        first: [{ count: 25_000, deleted: 0 }],
        states: 3,
        loaded: { rows: 25_000, ids: 25_000, k0: 1 },
        next: [{ count: 0, deleted: 0 }],
      },
    );
  }),
);

void test.each(modes, ({ grouped }) =>
  test(`an item listed again after the first STATE of a first load ${grouped ? 'in groups' : 'in one diff'} fails the copy`, async () => {
    await using scratch = await new TemporaryFiles().directory('elt-states-');
    const { run } = itemsFile(scratch.path);
    const source = new Items(grouped);
    source.items = [...range(0, 15_000), ['g15000', 'k0']];

    const failure = await run(source).then(
      () => assert.fail('the copy took k0 twice'),
      (failure: unknown) => failure,
    );

    assert.ok(failure instanceof PipelineError, String(failure));
    assert.match(
      String(failure.errors[0]),
      /Snapshot items returned id k0 twice in one scan/,
    );
  }),
);

void test.each(modes, ({ grouped }) =>
  test(`a first load ${grouped ? 'in groups' : 'in one diff'} commits a STATE as soon as its 10,000th item is read, so a read that fails at the next item keeps those items`, async () => {
    await using scratch = await new TemporaryFiles().directory('elt-states-');
    const { run, loaded } = itemsFile(scratch.path);
    const source = new Items(grouped);
    source.items = range(0, 10_001);
    source.failAt = 'k10000';

    await assert.rejects(run(source), PipelineError);
    const states = source.states;

    assert.deepEqual(states, [null]);
    assert.deepEqual(loaded(), { rows: 10_000, ids: 10_000, k0: 1 });
  }),
);

void test.each(modes, ({ grouped }) =>
  test(`a first load ${grouped ? 'in groups' : 'in one diff'} that fails after two STATEs keeps their items, and the next run loads every item once and deletes the ones that vanished`, async () => {
    await using scratch = await new TemporaryFiles().directory('elt-states-');
    const { run, loaded } = itemsFile(scratch.path);
    const source = new Items(grouped);
    source.items = range(0, 30_000);
    source.failAt = 'k25000';
    await assert.rejects(run(source), PipelineError);
    const failed = loaded();

    source.failAt = undefined;
    source.items = range(10, 30_000);
    const resumed = await run(source);

    assert.deepEqual(
      { failed, resumed, loaded: loaded() },
      {
        failed: { rows: 20_000, ids: 20_000, k0: 1 },
        resumed: [{ count: 10_000, deleted: 10 }],
        loaded: { rows: 29_990, ids: 29_990, k0: 0 },
      },
    );
  }),
);

void test.each(modes, ({ grouped }) =>
  test(`a scan ${grouped ? 'in groups' : 'in one diff'} that writes its own state commits the state it resumed from with each STATE before its last, and its new state with the last, so a run that stops after its first STATE resumes from the state before it`, async () => {
    await using scratch = await new TemporaryFiles().directory('elt-states-');
    const { run, loaded } = itemsFile(scratch.path);
    const source = new Items(grouped);
    source.items = range(0, 25_000);
    source.cursor = { scan: 1 };
    await run(source);
    const first = source.states;
    // The second scan finds 10,000 new items, commits them, and fails.
    source.items = range(0, 40_000);
    source.cursor = { scan: 2 };
    source.failAt = 'k36000';
    await assert.rejects(run(source), PipelineError);
    const stopped = source.states;

    source.failAt = undefined;
    source.cursor = { scan: 3 };
    const resumed = await run(source);

    assert.deepEqual(
      {
        first,
        stopped,
        resumedFrom: source.resumed,
        resumed,
        states: source.states,
        loaded: loaded(),
      },
      {
        first: [null, null, { scan: 1 }],
        stopped: [{ scan: 1 }],
        resumedFrom: { scan: 1 },
        resumed: [{ count: 5000, deleted: 0 }],
        states: [{ scan: 3 }],
        loaded: { rows: 40_000, ids: 40_000, k0: 1 },
      },
    );
  }),
);

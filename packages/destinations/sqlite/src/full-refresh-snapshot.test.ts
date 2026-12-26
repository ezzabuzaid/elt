import assert from 'node:assert/strict';
import { join } from 'node:path';
import { test } from 'node:test';

import { SemaphoreSlim } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { ClosedWorld } from '@zukhruf/snapshot-differential';
import { open } from '@zukhruf/sqlite-open';

import {
  Catalog,
  type ChangeSignal,
  Connection,
  Copy,
  type CopyConfiguration,
  Gauge,
  type PartitionStates,
  Pipeline,
  PipelineError,
  Source,
  Stream,
  type Upstream,
  diffGroupedSnapshot,
  diffSnapshot,
  resumeGroupedSnapshot,
} from '@eltjs/elt';

import { SQLiteDestination, SQLiteSyncHistory } from './index.ts';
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

test('a full refresh checks a snapshot stream’s declaration as an incremental copy does', async () => {
  const deleting = new Stream({
    name: 'deleting',
    jsonSchema: {
      description: 'One deleting record.',
      type: 'object',
      properties: { id: { description: 'Id of the record.', type: 'string' } },
    },
    primaryKey: ['id'],
    supportedSyncModes: ['full_refresh', 'incremental'],
    sourceDefinedCursor: true,
    emitsDeletes: true,
  });
  const forgetting = new Stream({
    name: 'forgetting',
    jsonSchema: {
      description: 'One forgetting record.',
      type: 'object',
      properties: { id: { description: 'Id of the record.', type: 'string' } },
    },
    primaryKey: ['id'],
    supportedSyncModes: ['full_refresh', 'incremental'],
    sourceDefinedCursor: true,
  });
  const uncursored = new Stream({
    name: 'uncursored',
    jsonSchema: {
      description: 'One uncursored record.',
      type: 'object',
      properties: { id: { description: 'Id of the record.', type: 'string' } },
    },
    primaryKey: ['id'],
    supportedSyncModes: ['full_refresh', 'incremental'],
  });
  const rows = [{ id: 'a' }];
  class MisdeclaredSource extends LiveSource {
    override coverage() {
      return { description: 'test', selection: {} };
    }

    protected override async open() {
      return new AsyncDisposableStack();
    }

    readonly identity = 'misdeclared-snapshot-test';
    protected readonly catalog = new Catalog([
      deleting,
      forgetting,
      uncursored,
    ]);
    override changeSignals(streams: readonly Stream[]) {
      return filled(streams);
    }
    protected override async *extract(
      configuration: CopyConfiguration,
      _state: unknown,
      _partition: null,
      _context: AsyncDisposable,
      _signal: AbortSignal | undefined,
      states: PartitionStates,
    ) {
      if (configuration.stream === deleting)
        yield* diffSnapshot(configuration, rows, states, { signal: undefined });
      else if (configuration.stream === forgetting) {
        await using snapshot = await resumeGroupedSnapshot(
          configuration,
          states,
        );
        yield* diffGroupedSnapshot(
          configuration,
          [{ key: 'g', fingerprint: '1', records: () => rows }],
          snapshot,
          { policy: new ClosedWorld(), signal: undefined },
        );
      } else
        yield* diffSnapshot(configuration, rows, states, { signal: undefined });
    }
  }

  await using scratch = await new TemporaryFiles().directory(
    'elt-full-refresh-declaration-',
  );
  const destination = withWarehouse(
    new SQLiteDestination({
      path: join(scratch.path, 'd.sqlite'),
    }),
  );
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name: 'test',
        source: new MisdeclaredSource(),
        destination,
        steps: [
          new Copy(deleting, destination.table('deleting')),
          new Copy(forgetting, destination.table('forgetting')),
          new Copy(uncursored, destination.table('uncursored')),
        ],
      }),
    ],
    admission: new SemaphoreSlim(1),
  });

  const error = await pipeline.run().then(
    () => assert.fail('the misdeclared copies should fail'),
    (error: unknown) => error,
  );

  assert.ok(error instanceof PipelineError, String(error));
  assert.deepEqual(
    error.results.map(({ copy, count, failures }) => [
      copy.from.name,
      count,
      failures.map(({ error }) =>
        Error.isError(error) ? error.message : String(error),
      ),
    ]),
    [
      [
        'deleting',
        0,
        [
          'Stream deleting emits deletions with no snapshot diff policy: a stream whose every read lists every row declares listsEveryRow, otherwise its diff takes Retention for an upstream that expires records, or ClosedWorld for reads that do not list every row each sync, such as a scan that continues across runs',
        ],
      ],
      [
        'forgetting',
        0,
        [
          'Stream forgetting emits no deletions, so its snapshot diff takes no policy',
        ],
      ],
      [
        'uncursored',
        0,
        [
          'Stream uncursored must declare sourceDefinedCursor to diff snapshots',
        ],
      ],
    ],
  );
});

test('a full refresh of a snapshot stream loads every record of each scan as scanned, and a later full refresh replaces them', async () => {
  let rows: { id: string; name: string }[] = [];
  const items = new Stream({
    name: 'items',
    jsonSchema: {
      description: 'One items record.',
      type: 'object',
      properties: {
        id: { description: 'Id of the record.', type: 'string' },
        name: { description: 'Name of the record.', type: 'string' },
      },
    },
    primaryKey: ['id'],
    supportedSyncModes: ['full_refresh', 'incremental'],
    sourceDefinedCursor: true,
    emitsDeletes: true,
  });
  class ItemsSource extends LiveSource {
    override coverage() {
      return { description: 'test', selection: {} };
    }

    protected override async open() {
      return new AsyncDisposableStack();
    }

    readonly identity = 'full-refresh-snapshot-test';
    protected readonly catalog = new Catalog([items]);
    override changeSignals(streams: readonly Stream[]) {
      return filled(streams);
    }
    protected override async *extract(
      configuration: CopyConfiguration,
      _state: unknown,
      _partition: unknown,
      _context: unknown,
      _signal: AbortSignal | undefined,
      states: PartitionStates,
    ) {
      yield* diffSnapshot(configuration, rows, states, {
        policy: new ClosedWorld(),
        signal: undefined,
      });
    }
  }

  await using scratch = await new TemporaryFiles().directory(
    'elt-full-refresh-snapshot-',
  );
  const destination = withWarehouse(
    new SQLiteDestination({
      path: join(scratch.path, 'd.sqlite'),
    }),
  );
  const copy = new Copy(items, destination.table('items'));
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name: 'test',
        source: new ItemsSource(),
        destination,
        steps: [copy],
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
  const loaded = () => {
    using database = open(destination.path, { readOnly: true });
    return database
      .prepare('SELECT id, name FROM items ORDER BY id')
      .all()
      .map(({ id, name }) => ({ id, name }));
  };

  rows = [
    { id: 'a', name: 'A' },
    { id: 'b', name: 'B' },
    { id: 'c', name: 'C' },
  ];
  assert.deepEqual(await pipeline.run(), [{ copy, count: 3, deleted: 0 }]);
  assert.deepEqual(loaded(), rows);

  rows = [
    { id: 'a', name: 'A2' },
    { id: 'c', name: 'C' },
  ];
  assert.deepEqual(await pipeline.run(), [{ copy, count: 2, deleted: 0 }]);
  assert.deepEqual(loaded(), rows);
});

test('a full refresh of a grouped snapshot stream reads every group, also one whose fingerprint did not change', async () => {
  type Group = { key: string; rows: { id: string; name: string }[] };
  let groups: Group[] = [];
  const items = new Stream({
    name: 'items',
    jsonSchema: {
      description: 'One items record.',
      type: 'object',
      properties: {
        id: { description: 'Id of the record.', type: 'string' },
        name: { description: 'Name of the record.', type: 'string' },
      },
    },
    primaryKey: ['id'],
    supportedSyncModes: ['full_refresh', 'incremental'],
    sourceDefinedCursor: true,
    emitsDeletes: true,
  });
  class GroupedSource extends LiveSource {
    override coverage() {
      return { description: 'test', selection: {} };
    }

    protected override async open() {
      return new AsyncDisposableStack();
    }

    readonly identity = 'full-refresh-grouped-snapshot-test';
    protected readonly catalog = new Catalog([items]);
    override changeSignals(streams: readonly Stream[]) {
      return filled(streams);
    }
    protected override async *extract(
      configuration: CopyConfiguration,
      _state: unknown,
      _partition: null,
      _context: AsyncDisposable,
      _signal: AbortSignal | undefined,
      states: PartitionStates,
    ) {
      await using snapshot = await resumeGroupedSnapshot(configuration, states);
      yield* diffGroupedSnapshot(
        configuration,
        groups.map(({ key, rows }) => ({
          key,
          fingerprint: 'unchanged',
          records: () => rows,
        })),
        snapshot,
        { policy: new ClosedWorld(), signal: undefined },
      );
    }
  }

  await using scratch = await new TemporaryFiles().directory(
    'elt-full-refresh-grouped-',
  );
  const destination = withWarehouse(
    new SQLiteDestination({
      path: join(scratch.path, 'd.sqlite'),
    }),
  );
  const copy = new Copy(items, destination.table('items'));
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name: 'test',
        source: new GroupedSource(),
        destination,
        steps: [copy],
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
  const loaded = () => {
    using database = open(destination.path, { readOnly: true });
    return database
      .prepare('SELECT id, name FROM items ORDER BY id')
      .all()
      .map(({ id, name }) => ({ id, name }));
  };

  groups = [
    {
      key: 'one',
      rows: [
        { id: 'a', name: 'A' },
        { id: 'b', name: 'B' },
      ],
    },
    { key: 'two', rows: [{ id: 'c', name: 'C' }] },
  ];
  assert.deepEqual(await pipeline.run(), [{ copy, count: 3, deleted: 0 }]);
  assert.deepEqual(loaded(), [
    { id: 'a', name: 'A' },
    { id: 'b', name: 'B' },
    { id: 'c', name: 'C' },
  ]);

  // Group one keeps its fingerprint but changes a record: a full refresh has
  // no saved fingerprint to trust, so it reads the group again.
  groups = [
    {
      key: 'one',
      rows: [
        { id: 'a', name: 'A2' },
        { id: 'b', name: 'B' },
      ],
    },
    { key: 'two', rows: [{ id: 'c', name: 'C' }] },
  ];
  assert.deepEqual(await pipeline.run(), [{ copy, count: 3, deleted: 0 }]);
  assert.deepEqual(loaded(), [
    { id: 'a', name: 'A2' },
    { id: 'b', name: 'B' },
    { id: 'c', name: 'C' },
  ]);
});

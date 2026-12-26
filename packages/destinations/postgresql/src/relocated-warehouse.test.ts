import assert from 'node:assert/strict';
import { test } from 'node:test';

import { SemaphoreSlim } from '@zukhruf/async';
import { ClosedWorld } from '@zukhruf/snapshot-differential';
import { Postgres } from '@zukhruf/testing/postgres';

import {
  Catalog,
  Connection,
  Copy,
  type CopyConfiguration,
  Gauge,
  type PartitionStates,
  Pipeline,
  Source,
  Stream,
  type Upstream,
  diffSnapshot,
} from '@eltjs/elt';

import { PostgresDestination, PostgresSyncHistory } from './index.ts';
import { warehouseDatabases } from './testing/warehouse-databases.ts';

// The upstream of a test source, which the test fills before it reads: a
// watch finds it changed at its first check and unchanged after.
class Filled extends Gauge<number> {
  protected async read(): Promise<number> {
    return 0;
  }
}

const databases = warehouseDatabases(
  new Postgres({
    environment: process.env,
  }),
);

// An app's store whose every scan lists all its notes, as Apple's stores do.
class Notes extends Source {
  readonly identity = 'notes';
  // The keys of the snapshot that each extract resumes from.
  readonly received: number[] = [];
  readonly notes = new Stream({
    name: 'notes',
    jsonSchema: {
      type: 'object',
      description: 'Notes.',
      properties: {
        id: { type: 'string', description: 'Note id.' },
        title: { type: 'string', description: 'Note title.' },
      },
      required: ['id', 'title'],
    },
    primaryKey: ['id'],
    supportedSyncModes: ['full_refresh', 'incremental'],
    sourceDefinedCursor: true,
    emitsDeletes: true,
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

  protected override async *extract(
    configuration: CopyConfiguration,
    _state: unknown,
    _partition: unknown,
    _context: unknown,
    _signal: AbortSignal | undefined,
    states: PartitionStates,
  ) {
    this.received.push(
      (
        await Array.fromAsync(
          states
            .state('snapshot', {
              version: 1,
              encode: (value: null) => value,
              decode: () => null,
            })
            .entries(),
        )
      ).length,
    );
    yield* diffSnapshot(
      configuration,
      [
        { id: 'a', title: 'Groceries' },
        { id: 'b', title: 'Trip' },
      ],
      states,
      { policy: new ClosedWorld(), signal: undefined },
    );
  }
}

// One pass into the warehouse at url, its checkpoints beside the rows.
async function passInto(url: string, source: Notes) {
  const history = new PostgresSyncHistory({ url });
  const destination = new PostgresDestination({ url });
  return new Pipeline({
    clock: globalThis,
    history,
    connections: [
      new Connection({
        name: 'notes',
        source,
        destination,
        steps: [
          new Copy(source.notes, destination.table('notes'), {
            id: 'notes',
            syncMode: 'incremental',
            destinationSyncMode: 'append_dedup',
          }),
        ],
      }),
    ],
    admission: new SemaphoreSlim(1),
  }).run();
}

test('a copy resumes when its warehouse is reached through another host name', async () => {
  await using database = await databases.database();
  const through = (host: string) => {
    const url = new URL(database.connectionString);
    url.hostname = host;
    return url.href;
  };
  const source = new Notes();
  await passInto(through('localhost'), source);

  const results = await passInto(through('127.0.0.1'), source);

  assert.deepEqual(
    results.map(({ count, deleted }) => ({ count, deleted })),
    [{ count: 0, deleted: 0 }],
  );
  assert.deepEqual(source.received, [0, 2]);
});

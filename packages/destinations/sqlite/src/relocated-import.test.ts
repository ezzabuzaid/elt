import assert from 'node:assert/strict';
import { mkdir, readFile, rename, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';

import { SemaphoreSlim } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { ClosedWorld } from '@zukhruf/snapshot-differential';
import { open } from '@zukhruf/sqlite-open';

import {
  Catalog,
  Connection,
  Copy,
  type CopyConfiguration,
  Gauge,
  LocalFiles,
  type PartitionStates,
  Pipeline,
  Source,
  Stream,
  type Upstream,
  diffSnapshot,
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

// An app's store whose every scan lists all its notes, as Apple's stores do,
// each with the file the app keeps it in.
class Notes extends Source {
  readonly identity = 'notes';
  // The keys of the snapshot that each extract resumes from.
  readonly received: number[] = [];
  readonly list = [
    { id: 'a', title: 'Groceries' },
    { id: 'b', title: 'Trip' },
  ];
  readonly attachments = new Map<string, string>();
  readonly notes = new Stream({
    name: 'notes',
    jsonSchema: {
      description: 'One notes record.',
      type: 'object',
      properties: {
        id: { description: 'Id of the record.', type: 'string' },
        title: { description: 'Title of the record.', type: 'string' },
      },
      required: ['id', 'title'],
    },
    primaryKey: ['id'],
    supportedSyncModes: ['full_refresh', 'incremental'],
    sourceDefinedCursor: true,
    emitsDeletes: true,
    supportsFileTransfer: true,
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
    for await (const message of diffSnapshot(configuration, this.list, states, {
      policy: new ClosedWorld(),
      signal: undefined,
    }))
      yield 'type' in message || configuration.fileReads.length === 0
        ? message
        : {
            ...message,
            file: this.attachments.get(message.data.id),
          };
  }
}

// An import as the Apple hosts keep one: its rows, its checkpoints and the
// files it stores in one folder, which the user may move or copy to another
// disk or home.
async function importIn(folder: string, source: Notes, storesFiles: boolean) {
  const destination = withWarehouse(
    new SQLiteDestination({
      path: join(folder, 'data.sqlite'),
    }),
  );
  const files = new LocalFiles({ directory: join(folder, 'files') });
  const target = storesFiles
    ? destination.table('notes', (c) => [
        c.text('id'),
        c.text('title'),
        c.text('attachmentRef').from(source.notes.file.store(files)),
      ])
    : destination.table('notes');
  const history = new SQLiteSyncHistory();
  return new Pipeline({
    clock: globalThis,
    history,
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
    admission: new SemaphoreSlim(1),
  });
}

test('a copy resumes from its checkpoint after its database and checkpoint store move to another folder', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-relocated-');
  const before = join(scratch.path, 'before');
  const after = join(scratch.path, 'after');
  await mkdir(before);
  const source = new Notes();
  await (await importIn(before, source, false)).run();

  await rename(before, after);
  const results = await (await importIn(after, source, false)).run();

  assert.deepEqual(
    results.map(({ count, deleted }) => ({ count, deleted })),
    [{ count: 0, deleted: 0 }],
  );
  assert.deepEqual(source.received, [0, 2]);
});

test("a moved import's stored files still resolve, and the next load keeps them", async () => {
  await using scratch = await new TemporaryFiles().directory('elt-relocated-');
  const upstream = join(scratch.path, 'upstream');
  const before = join(scratch.path, 'before');
  const after = join(scratch.path, 'after');
  await mkdir(upstream);
  await mkdir(before);
  const source = new Notes();
  const attach = async (id: string, text: string) => {
    const path = join(upstream, `${id}.txt`);
    await writeFile(path, text);
    source.attachments.set(id, path);
  };
  await attach('a', 'milk, eggs');
  await attach('b', 'boarding pass');
  await (await importIn(before, source, true)).run();

  await rename(before, after);
  // A note written after the move stores its file beside the moved ones.
  source.list.push({ id: 'c', title: 'Recipe' });
  await attach('c', 'flour, butter');
  const results = await (await importIn(after, source, true)).run();

  assert.deepEqual(
    results.map(({ count, deleted }) => ({ count, deleted })),
    [{ count: 1, deleted: 0 }],
  );
  using database = open(join(after, 'data.sqlite'), {
    readOnly: true,
  });
  const stored = database
    .prepare('SELECT id, attachmentRef FROM notes ORDER BY id')
    .all();
  assert.deepEqual(
    await Promise.all(
      stored.map(async ({ id, attachmentRef }) => [
        id,
        await readFile(join(after, 'files', String(attachmentRef)), 'utf8'),
      ]),
    ),
    [
      ['a', 'milk, eggs'],
      ['b', 'boarding pass'],
      ['c', 'flour, butter'],
    ],
  );
});

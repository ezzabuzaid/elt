import assert from 'node:assert/strict';
import { mkdir, rename, rm, symlink } from 'node:fs/promises';
import { join } from 'node:path';

import { SemaphoreSlim } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { test } from '@zukhruf/parameterized-test';
import { open } from '@zukhruf/sqlite-open';
import { parquetWriteBuffer } from 'hyparquet-writer';

import {
  Connection,
  Copy,
  type FailureType,
  Pipeline,
  PipelineError,
  type Stream,
} from '@eltjs/elt';
import {
  SQLiteDestination,
  SQLiteSyncHistory,
  type SQLiteTable,
  warehouse,
} from '@eltjs/elt-sqlite';
import {
  type ListedParquetFile,
  MissingListedFileError,
  type ParquetFileColumns,
  ParquetFolder,
  ParquetFolderUnavailableError,
  ParquetFolderVersion,
} from '@eltjs/sdk-parquet-files';

import {
  GlobbedTable,
  ListedTable,
  ParquetFilesChangedError,
  ParquetSource,
  type ParquetTable,
} from './parquet-files-source.ts';

type Manifest = readonly [ListedParquetFile, ...ListedParquetFile[]];

const listed = (path: string, split: string): ListedParquetFile => ({
  path,
  partition: { split },
});

const splits = (root: string, files: Manifest) =>
  new ListedTable({
    description: 'The rows of each split.',
    root,
    files,
    keyPartitions: ['split'],
  });

// Tables whose files a manifest names, each with its split. `read` gives the
// tables as the manifest has them at that moment.
class SplitTables extends ParquetSource {
  readonly identity = 'splits:shop';
  readonly #read: () => ReadonlyMap<string, ParquetTable>;

  constructor(read: () => ReadonlyMap<string, ParquetTable>) {
    super();
    this.#read = read;
  }

  override coverage() {
    return { description: 'Every split.', selection: {} };
  }

  protected override async tables() {
    return this.#read();
  }

  // No test here waits for a change.
  protected override versions(streams: readonly Stream[]) {
    const folder = new ParquetFolder({ root: '/never', globs: ['*'] });
    return [{ gauge: new ParquetFolderVersion(folder), streams }];
  }
}

// One whose manifest is there before the files, as that of a download.
class DownloadedSplitTables extends SplitTables {
  override failureType(error: unknown): FailureType {
    return error instanceof MissingListedFileError
      ? 'transient'
      : super.failureType(error);
  }
}

// A Parquet file with one row for each value of its INT32 columns.
const file = (columns: Record<string, number[]>) =>
  new Uint8Array(
    parquetWriteBuffer({
      columnData: Object.entries(columns).map(([name, data]) => ({
        name,
        type: 'INT32',
        data,
      })),
    }),
  );

const directory = (files: Record<string, Uint8Array>) =>
  new TemporaryFiles().directory('source-parquet-files-', { files });

// Copies each of the streams of the source into a table of its name.
class Warehouse {
  readonly pipeline: Pipeline<SQLiteTable>;
  readonly #path: string;

  constructor(folder: string, source: ParquetSource, streams = ['orders']) {
    this.#path = join(folder, 'out.sqlite');
    const destination = new SQLiteDestination({ path: this.#path });
    using database = open(this.#path);
    warehouse.apply(database, { rows: 'keep' });
    this.pipeline = new Pipeline({
      history: new SQLiteSyncHistory(),
      clock: globalThis,
      admission: new SemaphoreSlim(1),
      connections: [
        new Connection({
          name: 'splits',
          source,
          destination,
          steps: streams.map(
            (name) =>
              new Copy({ name }, destination.table(name), {
                id: name,
                syncMode: 'incremental',
                destinationSyncMode: 'append_dedup',
              }),
          ),
        }),
      ],
    });
  }

  // What a run committed for the first stream.
  async load() {
    const [result] = await this.pipeline.run().catch((error: unknown) => {
      throw error instanceof PipelineError
        ? new AggregateError(
            error.results.flatMap(({ failures }) =>
              failures.map((failure) => failure.error),
            ),
          )
        : error;
    });
    assert.ok(result);
    return { count: result.count, deleted: result.deleted };
  }

  // The first pass of a watch: a run waits minutes for the retries of a
  // transient failure.
  async firstPass(signal: AbortSignal) {
    const stop = new AbortController();
    const passes = this.pipeline.watch({
      signal: AbortSignal.any([stop.signal, signal]),
    });
    try {
      const event = await passes.next();
      assert.ok(!event.done);
      assert.strictEqual(event.value.kind, 'pass');
      const [outcome] = event.value.outcomes;
      assert.ok(outcome);
      return outcome;
    } finally {
      stop.abort();
      await passes.return(undefined);
    }
  }

  rows(query: string): Record<string, unknown>[] {
    using database = open(this.#path, { readOnly: true });
    return database
      .prepare(query)
      .all()
      .map((row) => ({ ...row }));
  }
}

// Breaks when the group of the diff is named by the path and the row group alone,
// which one scan then lists twice, or when the key has no split: one of the two
// rows then takes the place of the other.
test('a file that is in two partitions loads its rows for both, and a run with no change writes nothing', async () => {
  await using folder = await directory({
    'corpus.parquet': file({ id: [7, 5] }),
  });
  const source = new SplitTables(
    () =>
      new Map([
        [
          'orders',
          splits(folder.path, [
            listed('corpus.parquet', 'dev'),
            listed('corpus.parquet', 'test'),
          ]),
        ],
      ]),
  );
  const loaded = new Warehouse(folder.path, source);

  const first = await loaded.load();
  const second = await loaded.load();

  assert.deepEqual(first, { count: 4, deleted: 0 });
  assert.deepEqual(second, { count: 0, deleted: 0 });
  assert.deepEqual(
    loaded.rows(
      'SELECT "split", "file", "row", "id" FROM "orders" ORDER BY "split", "row"',
    ),
    [
      { split: 'dev', file: 'corpus.parquet', row: 0, id: 7 },
      { split: 'dev', file: 'corpus.parquet', row: 1, id: 5 },
      { split: 'test', file: 'corpus.parquet', row: 0, id: 7 },
      { split: 'test', file: 'corpus.parquet', row: 1, id: 5 },
    ],
  );
});

// Breaks when a partition key of the primary key is not in it, can be null, or
// comes after the columns, and when the description of the table is lost.
test('a partition key that the table has in the primary key is before the file and the place, and another one is after the columns', async () => {
  await using folder = await directory({ 'a.parquet': file({ id: [1] }) });
  const source = new SplitTables(
    () =>
      new Map([
        [
          'orders',
          new ListedTable({
            description: 'The orders of each split.',
            root: folder.path,
            files: [
              { path: 'a.parquet', partition: { side: 'left', split: 'dev' } },
            ],
            keyPartitions: ['split'],
          }),
        ],
      ]),
  );

  const catalog = await source.discover({
    signal: new AbortController().signal,
  });

  const { primaryKey, jsonSchema } = catalog.get('orders');
  assert.deepEqual(primaryKey, ['split', 'file', 'row']);
  assert.equal(jsonSchema.description, 'The orders of each split.');
  assert.deepEqual(Object.keys(jsonSchema.properties ?? {}), [
    'split',
    'file',
    'row',
    'id',
    'side',
  ]);
  assert.deepEqual(jsonSchema.properties?.['split'], {
    type: 'string',
    description:
      'The value of "split" that the list of the files gives the file.',
  });
});

// Breaks when a column with the name of a partition key or of a field of the row
// is lost, takes the value of that field, or takes the name of another column of
// the files, and when a reader cannot tell which column of the file it is.
test('a column with a taken name loads under the next free name, and its description names the column', async () => {
  await using folder = await directory({
    'a.parquet': file({ split: [1], split_1: [2], file: [3], row: [4] }),
  });
  const source = new SplitTables(
    () =>
      new Map([['orders', splits(folder.path, [listed('a.parquet', 'dev')])]]),
  );
  const loaded = new Warehouse(folder.path, source);

  await loaded.load();

  assert.deepEqual(
    loaded.rows(
      'SELECT "split", "file", "row", "split_2", "split_1", "file_1", "row_1" FROM "orders"',
    ),
    [
      {
        split: 'dev',
        file: 'a.parquet',
        row: 0,
        split_2: 1,
        split_1: 2,
        file_1: 3,
        row_1: 4,
      },
    ],
  );
  const catalog = await source.discover({
    signal: new AbortController().signal,
  });
  const { properties } = catalog.get('orders').jsonSchema;
  assert.match(
    properties?.['split_2']?.description ?? '',
    /^The column split of the files:/,
  );
});

// Breaks when the primary key names a partition key as the files do, where the
// field of the row has that name.
test('a partition key of the primary key with a taken name is in the key under the next free name', async () => {
  await using folder = await directory({ 'a.parquet': file({ id: [1] }) });
  const source = new SplitTables(
    () =>
      new Map([
        [
          'orders',
          new ListedTable({
            description: 'The orders of each list.',
            root: folder.path,
            files: [
              { path: 'a.parquet', partition: { file: 'x' } },
              { path: 'a.parquet', partition: { file: 'y' } },
            ],
            keyPartitions: ['file'],
          }),
        ],
      ]),
  );
  const loaded = new Warehouse(folder.path, source);

  const run = await loaded.load();

  assert.deepEqual(run, { count: 2, deleted: 0 });
  assert.deepEqual(
    loaded.rows(
      'SELECT "file_1", "file", "id" FROM "orders" ORDER BY "file_1"',
    ),
    [
      { file_1: 'x', file: 'a.parquet', id: 1 },
      { file_1: 'y', file: 'a.parquet', id: 1 },
    ],
  );
  const catalog = await source.discover({
    signal: new AbortController().signal,
  });
  assert.deepEqual(catalog.get('orders').primaryKey, ['file_1', 'file', 'row']);
});

// Breaks when a table that can give two rows one key fails in each pass, for a
// reason that names neither the table nor the file.
void test.each<[string, Manifest, RegExp]>(
  [
    [
      'that one of its files does not have',
      [
        { path: 'a.parquet', partition: { side: 'left' } },
        { path: 'b.parquet', partition: { side: 'left' } },
      ],
      /"The rows of each split\.".*"a\.parquet".*no value.*"split"/,
    ],
    [
      'that do not tell its files apart',
      [
        { path: 'a.parquet', partition: { split: 'dev', side: 'left' } },
        { path: 'b.parquet', partition: { split: 'dev', side: 'left' } },
        { path: 'b.parquet', partition: { split: 'dev', side: 'right' } },
      ],
      /"The rows of each split\.".*"b\.parquet" twice.*\["split"\]/,
    ],
  ],
  ([name, files, message]) =>
    test(`a table with key partitions ${name} is refused at construction`, () => {
      assert.throws(() => splits('/never', files), {
        name: 'TypeError',
        message,
      });
    }),
);

// Breaks when the fingerprint of a file has only its bytes: the rows then keep the
// old value.
test('a new value of a partition key that is not in the primary key rewrites the rows of the file and deletes none', async () => {
  await using folder = await directory({
    'a.parquet': file({ id: [1, 2] }),
    'b.parquet': file({ id: [3] }),
  });
  const sides = (side: string) =>
    splits(folder.path, [
      { path: 'a.parquet', partition: { split: 'dev', side } },
      { path: 'b.parquet', partition: { split: 'dev', side: 'left' } },
    ]);
  let table = sides('left');
  const loaded = new Warehouse(
    folder.path,
    new SplitTables(() => new Map([['orders', table]])),
  );
  await loaded.load();
  table = sides('right');

  const changed = await loaded.load();

  assert.deepEqual(changed, { count: 2, deleted: 0 });
  assert.deepEqual(
    loaded.rows('SELECT "id", "side" FROM "orders" ORDER BY "id"'),
    [
      { id: 1, side: 'right' },
      { id: 2, side: 'right' },
      { id: 3, side: 'left' },
    ],
  );
});

// Breaks when a pass loads a file whose folders give a value that no field holds,
// or fails without a word of which keys the file has.
test('a pass that finds a file with other folder keys than the discovery fails by the keys of the file', async (t) => {
  await using folder = await directory({
    'old/year=2024/a.parquet': file({ id: [1] }),
    'new/month=01/a.parquet': file({ id: [1] }),
  });
  const table = (root: string) =>
    new Map([
      [
        'orders',
        new GlobbedTable({
          description: 'The orders.',
          root: join(folder.path, root),
          globs: ['**/*.parquet'],
        }),
      ],
    ]);
  const answers = [table('old')];
  const loaded = new Warehouse(
    folder.path,
    new SplitTables(() => answers.shift() ?? table('new')),
  );

  const { count, failures } = await loaded.firstPass(t.signal);

  assert.equal(count, 0);
  const [failure] = failures;
  assert.ok(failure?.error instanceof ParquetFilesChangedError);
  assert.match(
    failure.error.message,
    /"month=01\/a\.parquet" is new or another one, and it has the partition keys \["month"\]$/,
  );
  assert.equal(failure.failureType, 'transient');
});

// A table format whose writer puts a comment for each column in the footers.
class CommentedTable extends ListedTable {
  override columnComments(files: readonly ParquetFileColumns[]) {
    return new Map(
      files.flatMap(({ keyValueMetadata }) =>
        keyValueMetadata.map(({ key, value }): [string, string] => [
          key,
          value ?? '',
        ]),
      ),
    );
  }
}

// Breaks when the table does not get the footer of each file, or when a comment
// is found by the name of the field: the column split of the file is split_1.
test('a comment that the table gives a column is in the description of its field, after its type', async () => {
  const commented = (column: string) =>
    new Uint8Array(
      parquetWriteBuffer({
        columnData: [{ name: column, type: 'INT32', data: [1] }],
        kvMetadata: [{ key: column, value: `Comment of ${column}.` }],
      }),
    );
  await using folder = await directory({
    'a.parquet': commented('split'),
    'b.parquet': commented('id'),
    'c.parquet': file({ plain: [1] }),
  });
  const source = new SplitTables(
    () =>
      new Map([
        [
          'orders',
          new CommentedTable({
            description: 'The orders.',
            root: folder.path,
            files: [
              listed('a.parquet', 'dev'),
              listed('b.parquet', 'dev'),
              listed('c.parquet', 'dev'),
            ],
            keyPartitions: ['split'],
          }),
        ],
      ]),
  );

  const catalog = await source.discover({
    signal: new AbortController().signal,
  });

  const { properties } = catalog.get('orders').jsonSchema;
  assert.match(
    properties?.['split_1']?.description ?? '',
    /^The column split of the files: [^.]+\. Comment of split\.$/,
  );
  assert.match(properties?.['id']?.description ?? '', /\. Comment of id\.$/);
  assert.match(
    properties?.['plain']?.description ?? '',
    /^The column plain of the files: [^.]+\.$/,
  );
});

// Breaks when a text that only describes stops the load of the rows: a destination
// refuses such a description before the first stream is read.
void test.each(
  [
    ['a NUL', 'nul \0 here'],
    ['a lone surrogate', 'nul \ud800 here'],
  ] as const,
  ([name, comment]) =>
    test(`a comment with ${name} has U+FFFD in its place, and the rows load`, async () => {
      class DamagedComment extends ListedTable {
        override columnComments() {
          return new Map([['id', comment]]);
        }
      }
      await using folder = await directory({ 'a.parquet': file({ id: [1] }) });
      const source = new SplitTables(
        () =>
          new Map([
            [
              'orders',
              new DamagedComment({
                description: 'The orders.',
                root: folder.path,
                files: [listed('a.parquet', 'dev')],
                keyPartitions: ['split'],
              }),
            ],
          ]),
      );

      const run = await new Warehouse(folder.path, source).load();

      assert.deepEqual(run, { count: 1, deleted: 0 });
      const catalog = await source.discover({
        signal: new AbortController().signal,
      });
      assert.match(
        catalog.get('orders').jsonSchema.properties?.['id']?.description ?? '',
        /\. nul \uFFFD here$/,
      );
    }),
);

// Breaks when a pass keeps the files of the discovery or of the last pass, and
// when it takes a folder of another revision for a disk that is away: the manifest
// says that the author dropped the files.
test('a pass reads the files that the manifest has then, also in another folder, and deletes the rows of the others', async () => {
  await using folder = await directory({
    '1/a.parquet': file({ id: [1] }),
    '1/b.parquet': file({ id: [2, 3] }),
    'disk/c.parquet': file({ id: [4] }),
    '2/README.md': new Uint8Array(),
  });
  await symlink('../disk', join(folder.path, '2/train'));
  let table = splits(join(folder.path, '1'), [
    listed('a.parquet', 'train'),
    listed('b.parquet', 'test'),
  ]);
  const loaded = new Warehouse(
    folder.path,
    new SplitTables(() => new Map([['orders', table]])),
  );
  await loaded.load();

  table = splits(join(folder.path, '1'), [listed('a.parquet', 'test')]);
  const moved = await loaded.load();
  const rows = loaded.rows('SELECT "split", "id" FROM "orders"');
  table = splits(join(folder.path, '2'), [listed('train/c.parquet', 'train')]);
  const replaced = await loaded.load();

  assert.deepEqual(moved, { count: 1, deleted: 3 });
  assert.deepEqual(rows, [{ split: 'test', id: 1 }]);
  assert.deepEqual(replaced, { count: 1, deleted: 1 });
  assert.deepEqual(loaded.rows('SELECT "split", "id" FROM "orders"'), [
    { split: 'train', id: 4 },
  ]);
});

// Breaks when a manifest saves no folders: the first scan after it then takes the
// files of a disk that is away for deleted ones.
test('the first scan after a manifest deletes nothing for a linked folder that is away, and the rows of a link that is deleted', async (t) => {
  await using folder = await directory({
    'root/a.parquet': file({ id: [1] }),
    'disk/b.parquet': file({ id: [2] }),
  });
  const at = (path: string) => join(folder.path, path);
  await symlink('../disk', at('root/linked'));
  let table: ParquetTable = new ListedTable({
    description: 'The orders.',
    root: at('root'),
    files: [
      { path: 'a.parquet', partition: {} },
      { path: 'linked/b.parquet', partition: {} },
    ],
    keyPartitions: [],
  });
  const loaded = new Warehouse(
    folder.path,
    new SplitTables(() => new Map([['orders', table]])),
  );
  await loaded.load();
  await rename(at('disk'), at('away'));
  await mkdir(at('disk'));
  table = new GlobbedTable({
    description: 'The orders.',
    root: at('root'),
    globs: ['**/*.parquet'],
  });

  const away = await loaded.firstPass(t.signal);
  const kept = loaded.rows('SELECT "id" FROM "orders" ORDER BY "id"');
  await rm(at('disk'), { recursive: true });
  await rename(at('away'), at('disk'));
  const back = await loaded.load();
  await rm(at('root/linked'));
  const unlinked = await loaded.load();

  assert.deepEqual([away.count, away.deleted], [0, 0]);
  const [failure] = away.failures;
  assert.ok(failure?.error instanceof ParquetFolderUnavailableError);
  assert.match(failure.error.message, /"linked" had files/);
  assert.equal(failure.failureType, 'config');
  assert.deepEqual(kept, [{ id: 1 }, { id: 2 }]);
  assert.deepEqual(back, { count: 0, deleted: 0 });
  assert.deepEqual(unlinked, { count: 0, deleted: 1 });
});

// Breaks when each stream asks for its table: two streams of one pass are then of
// two revisions.
test('all the streams of a pass are of the tables of one moment', async () => {
  await using folder = await directory({ 'a.parquet': file({ id: [1] }) });
  let asked = 0;
  const source = new SplitTables(() => {
    asked += 1;
    const table = splits(folder.path, [listed('a.parquet', `at ${asked}`)]);
    return new Map([
      ['orders', table],
      ['items', table],
    ]);
  });
  const loaded = new Warehouse(folder.path, source, ['orders', 'items']);

  await loaded.load();

  const [orders] = loaded.rows('SELECT "split" FROM "orders"');
  assert.ok(orders);
  assert.deepEqual(loaded.rows('SELECT "split" FROM "items"'), [orders]);
});

// Breaks when a download that is not whole deletes the rows of the files that it
// has not brought, or ends a watch of a source that says it can wait. A source
// that does not say so has lost a file, which no later try brings back.
void test.each<[string, typeof SplitTables, FailureType]>(
  [
    ['can be ahead of the disk', DownloadedSplitTables, 'transient'],
    ['is written after the files', SplitTables, 'config'],
  ],
  ([name, Tables, failureType]) =>
    test(`a listed file that is not there, of a source whose manifest ${name}, is a ${failureType} failure and deletes nothing`, async (t) => {
      await using folder = await directory({
        'a.parquet': file({ id: [1] }),
        'b.parquet': file({ id: [2] }),
      });
      let table = splits(folder.path, [
        listed('a.parquet', 'dev'),
        listed('b.parquet', 'dev'),
      ]);
      const loaded = new Warehouse(
        folder.path,
        new Tables(() => new Map([['orders', table]])),
      );
      await loaded.load();
      table = splits(folder.path, [
        listed('a.parquet', 'dev'),
        listed('c.parquet', 'dev'),
      ]);

      const { count, deleted, failures } = await loaded.firstPass(t.signal);

      assert.deepEqual([count, deleted], [0, 0]);
      const [failure] = failures;
      assert.ok(failure?.error instanceof MissingListedFileError);
      assert.match(failure.error.message, /"c\.parquet"/);
      assert.equal(failure.failureType, failureType);
      assert.deepEqual(loaded.rows('SELECT "id" FROM "orders" ORDER BY "id"'), [
        { id: 1 },
        { id: 2 },
      ]);
    }),
);

// Breaks when a table that goes away after the discovery reads as one with no
// files, whose rows are all deleted.
test('a table that is gone when a pass starts fails by the name of its stream and deletes nothing', async (t) => {
  await using folder = await directory({ 'a.parquet': file({ id: [1] }) });
  const tables = new Map([
    ['orders', splits(folder.path, [listed('a.parquet', 'dev')])],
  ]);
  // For the discovery and the pass of the run, and the discovery of the watch.
  const answers = [tables, tables, tables];
  const loaded = new Warehouse(
    folder.path,
    new SplitTables(() => answers.shift() ?? new Map()),
  );
  await loaded.load();

  const { count, deleted, failures } = await loaded.firstPass(t.signal);

  assert.deepEqual([count, deleted], [0, 0]);
  const [failure] = failures;
  assert.ok(failure?.error instanceof ParquetFilesChangedError);
  assert.match(failure.error.message, /"orders"/);
  assert.equal(failure.failureType, 'transient');
  assert.deepEqual(loaded.rows('SELECT "id" FROM "orders"'), [{ id: 1 }]);
});

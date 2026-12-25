import assert from 'node:assert/strict';
import { hash } from 'node:crypto';
import {
  mkdir,
  readFile,
  rename,
  rm,
  symlink,
  utimes,
  writeFile,
} from 'node:fs/promises';
import { dirname, join, relative } from 'node:path';

import { SemaphoreSlim } from '@zukhruf/async';
import { TemporaryFiles, isErrno } from '@zukhruf/fs';
import { test } from '@zukhruf/parameterized-test';
import { open } from '@zukhruf/sqlite-open';
import { type KeyValue, parquetWriteBuffer } from 'hyparquet-writer';

import {
  Connection,
  Copy,
  Pipeline,
  type PipelineClock,
  PipelineError,
  type WatchEvent,
} from '@eltjs/elt';
import {
  SQLiteDestination,
  SQLiteSyncHistory,
  type SQLiteTable,
  warehouse,
} from '@eltjs/elt-sqlite';
import {
  CachedDataset,
  DatasetFolder,
  type DatasetReadOptions,
  DatasetUnavailableError,
  type HuggingFaceDataset,
  IncompleteDatasetError,
  RefusedDatasetError,
} from '@eltjs/sdk-hugging-face-dataset';
import {
  MissingListedFileError,
  ParquetFolderUnavailableError,
} from '@eltjs/sdk-parquet-files';

import { HuggingFaceDatasetSource } from './hugging-face-dataset-source.ts';

const first = '5a8a3b632e28582ab85087da984bef822e34e415';
const second = '4bb6404fdc6cacfda99d4ac4205087b89d32030c';

type Files = Readonly<Record<string, Uint8Array | string>>;

// A Parquet file with one row for each value of its columns.
const parquet = (
  columns: Record<string, (number | string)[]>,
  kvMetadata: KeyValue[] = [],
) =>
  new Uint8Array(
    parquetWriteBuffer({
      columnData: Object.entries(columns).map(([name, data]) => ({
        name,
        type: typeof data[0] === 'number' ? 'INT32' : 'STRING',
        data,
      })),
      kvMetadata,
    }),
  );

// The key that `datasets` puts in the footer of a file.
const features = (described: Record<string, unknown>): KeyValue[] => [
  {
    key: 'huggingface',
    value: JSON.stringify({ info: { features: described } }),
  },
];

// A card that names the files of each split of each config.
const card = (configs: Record<string, Record<string, string>>) =>
  [
    '---',
    'configs:',
    ...Object.entries(configs).flatMap(([name, splits]) => [
      `  - config_name: ${name}`,
      '    data_files:',
      ...Object.entries(splits).flatMap(([split, path]) => [
        `      - split: ${split}`,
        `        path: ${path}`,
      ]),
    ]),
    '---',
    '',
  ].join('\n');

// A folder with a hub cache in it, in the layout and the order of `hf download`:
// the listing of a commit, then the ref, then each file as a link to its bytes.
class Hub implements AsyncDisposable {
  readonly folder: string;
  readonly cache: string;
  readonly #repository: string;
  readonly #scratch: AsyncDisposable;

  constructor(scratch: AsyncDisposable & { readonly path: string }) {
    this.#scratch = scratch;
    this.folder = scratch.path;
    this.cache = join(scratch.path, 'hub');
    this.#repository = join(this.cache, 'datasets--owner--searches');
  }

  dataset(revision = 'main'): CachedDataset {
    return new CachedDataset({
      cache: this.cache,
      repository: 'owner/searches',
      revision,
    });
  }

  async download(commit: string, files: Files): Promise<void> {
    await this.list(commit, Object.keys(files));
    await this.point(commit);
    await this.bring(commit, files);
  }

  async list(commit: string, paths: readonly string[]): Promise<void> {
    await this.#write(
      join(this.#repository, 'trees', `${commit}.json`),
      JSON.stringify({
        format_version: 1,
        files: Object.fromEntries(paths.map((path) => [path, { size: 1 }])),
      }),
    );
  }

  // Moves `main` in one step, so a watch never reads half a ref.
  async point(commit: string): Promise<void> {
    const ref = join(this.#repository, 'refs/main');
    await this.#write(`${ref}.new`, commit);
    await rename(`${ref}.new`, ref);
  }

  // `hf` writes the bytes that it does not have yet, and keeps the others.
  async bring(commit: string, files: Files): Promise<void> {
    for (const [path, bytes] of Object.entries(files)) {
      const blob = this.blob(bytes);
      try {
        await this.#write(blob, bytes, 'wx');
      } catch (error) {
        if (!isErrno(error, 'EEXIST')) throw error;
      }
      const link = join(this.#repository, 'snapshots', commit, path);
      await mkdir(dirname(link), { recursive: true });
      await symlink(relative(dirname(link), blob), link);
    }
  }

  blob(bytes: Uint8Array | string): string {
    return join(this.#repository, 'blobs', hash('sha256', bytes));
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.#scratch[Symbol.asyncDispose]();
  }

  async #write(
    path: string,
    content: Uint8Array | string,
    flag = 'w',
  ): Promise<void> {
    await mkdir(dirname(path), { recursive: true });
    await writeFile(path, content, { flag });
  }
}

const hub = async () =>
  new Hub(await new TemporaryFiles().directory('source-hugging-face-'));

// Copies each of the configs of the dataset into a table of its name, with `_` for
// each `-`, which a table cannot have.
class Warehouse {
  readonly pipeline: Pipeline<SQLiteTable>;
  readonly #path: string;

  constructor(
    folder: string,
    source: HuggingFaceDatasetSource,
    configs: readonly string[],
    clock: PipelineClock = globalThis,
  ) {
    this.#path = join(folder, 'out.sqlite');
    const destination = new SQLiteDestination({ path: this.#path });
    using database = open(this.#path);
    warehouse.apply(database, { rows: 'keep' });
    this.pipeline = new Pipeline({
      history: new SQLiteSyncHistory(),
      clock,
      admission: new SemaphoreSlim(1),
      connections: [
        new Connection({
          name: 'searches',
          source,
          destination,
          steps: configs.map(
            (name) =>
              new Copy({ name }, destination.table(name.replaceAll('-', '_')), {
                id: name,
                syncMode: 'incremental',
                destinationSyncMode: 'append_dedup',
              }),
          ),
        }),
      ],
    });
  }

  // What a run committed for each config, and the first failure.
  async load() {
    const results = await this.pipeline.run().then(
      (copied) => copied.map((each) => ({ ...each, failures: [] })),
      (error: unknown) => {
        if (error instanceof PipelineError) return error.results;
        throw error;
      },
    );
    return {
      committed: results.map(({ count, deleted }) => [count, deleted]),
      failure: results.flatMap(({ failures }) => failures)[0],
    };
  }

  // The first pass of a watch, for each test that expects a failure: a run waits
  // minutes for the retries of a transient one, also of one that has to be of
  // another type.
  async firstPass(signal: AbortSignal) {
    const stop = new AbortController();
    const passes = this.pipeline.watch({
      signal: AbortSignal.any([stop.signal, signal]),
    });
    try {
      return outcomeIn(await passes.next());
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

  // The split, the file, the place and the id of each row.
  ids(config: string): unknown[][] {
    return this.rows(
      `SELECT "split", "file", "row", "id" FROM "${config.replaceAll('-', '_')}" ORDER BY "split", "file", "row"`,
    ).map((row) => Object.values(row));
  }
}

function outcomeIn(event: IteratorResult<WatchEvent<SQLiteTable>, unknown>) {
  assert.ok(!event.done);
  assert.strictEqual(event.value.kind, 'pass');
  const [outcome] = event.value.outcomes;
  assert.ok(outcome);
  return outcome;
}

// The queries of the dataset as streams, with every config when none is named.
const searches = (
  dataset: HuggingFaceDataset,
  configs?: readonly [string, ...string[]],
) =>
  new HuggingFaceDatasetSource({
    name: 'searches',
    dataset,
    ...(configs === undefined ? {} : { configs }),
  });

const properties = async (source: HuggingFaceDatasetSource, config: string) => {
  const catalog = await source.discover({
    signal: new AbortController().signal,
  });
  return catalog.get(config).jsonSchema.properties ?? {};
};

// Breaks when a config, a split or a file is lost or gets the rows of another
// one, when a config that is not selected is read, and when a second run writes.
// `corpus.parquet` is in two configs and `queries.parquet` in two splits, as in a
// dataset that `HfDatasetLayout` writes.
test('each selected config is a stream with the rows of each of its splits, and a run with no change writes nothing', async () => {
  await using cache = await hub();
  await cache.download(first, {
    'README.md': card({
      'search-corpus': { corpus: 'corpus.parquet' },
      'similar-corpus': { corpus: 'corpus.parquet' },
      'search-queries': { dev: 'queries.parquet', test: 'queries.parquet' },
      'similar-queries': { dev: 'similar.jsonl' },
    }),
    'corpus.parquet': parquet({ id: [7, 5] }),
    'queries.parquet': parquet({ id: [3] }),
    'similar.jsonl': '{"id": 1}\n',
  });
  const names = ['search-corpus', 'similar-corpus', 'search-queries'];
  const loaded = new Warehouse(
    cache.folder,
    searches(cache.dataset(), [
      'search-corpus',
      'similar-corpus',
      'search-queries',
    ]),
    names,
  );

  const run = await loaded.load();
  const again = await loaded.load();

  assert.deepEqual(run, {
    committed: [
      [2, 0],
      [2, 0],
      [2, 0],
    ],
    failure: undefined,
  });
  assert.deepEqual(again, {
    committed: [
      [0, 0],
      [0, 0],
      [0, 0],
    ],
    failure: undefined,
  });
  const corpus = [
    ['corpus', 'corpus.parquet', 0, 7],
    ['corpus', 'corpus.parquet', 1, 5],
  ];
  assert.deepEqual(
    names.map((name) => loaded.ids(name)),
    [
      corpus,
      corpus,
      [
        ['dev', 'queries.parquet', 0, 3],
        ['test', 'queries.parquet', 0, 3],
      ],
    ],
  );
});

// Breaks when the identity has the path or the commit, when the split is not the
// first field and part of the key, when its description does not say what a split
// is, or when folder names such as `year=2024` give a column, which `datasets`
// gives none.
test('a stream has the split, the file and the row as its key, and then the columns of the files', async () => {
  await using cache = await hub();
  await cache.download(first, {
    'README.md': card({ search: { dev: 'year=2024/a.parquet' } }),
    'year=2024/a.parquet': parquet({ id: [1], text: ['one'] }),
  });
  const source = searches(cache.dataset());

  const catalog = await source.discover({
    signal: new AbortController().signal,
  });

  const { primaryKey, jsonSchema } = catalog.get('search');
  assert.equal(source.identity, 'hugging-face:searches');
  assert.deepEqual(primaryKey, ['split', 'file', 'row']);
  assert.deepEqual(Object.keys(jsonSchema.properties ?? {}), [
    'split',
    'file',
    'row',
    'id',
    'text',
  ]);
  assert.match(
    jsonSchema.properties?.['split']?.description ?? '',
    /^The split that has the row, /,
  );
  assert.match(jsonSchema.description ?? '', /"search".*searches/);
});

// Breaks when the fingerprint of a file has its commit or its link: no read of
// the rows of dev.parquet can succeed by then, and its size, its write time and
// its footer are the old ones.
test('a new revision reads only the file that changed, and writes only the rows that differ', async (t) => {
  await using cache = await hub();
  const readme = card({ search: { dev: 'dev.parquet', test: 'test.parquet' } });
  const dev = parquet({ id: [1, 2, 3] });
  await cache.download(first, {
    'README.md': readme,
    'dev.parquet': dev,
    'test.parquet': parquet({ id: [4, 5] }),
  });
  const loaded = new Warehouse(cache.folder, searches(cache.dataset()), [
    'search',
  ]);
  await utimes(cache.blob(dev), 1, 1);
  await loaded.load();
  await spoil(cache.blob(dev));
  await utimes(cache.blob(dev), 1, 1);
  await cache.download(second, {
    'README.md': readme,
    'dev.parquet': dev,
    'test.parquet': parquet({ id: [4, 6] }),
  });

  const run = await loaded.load();
  const rows = loaded.ids('search');
  await utimes(cache.blob(dev), 2, 2);
  const { failures } = await loaded.firstPass(t.signal);

  assert.deepEqual(run, { committed: [[1, 0]], failure: undefined });
  assert.deepEqual(rows, [
    ['dev', 'dev.parquet', 0, 1],
    ['dev', 'dev.parquet', 1, 2],
    ['dev', 'dev.parquet', 2, 3],
    ['test', 'test.parquet', 0, 4],
    ['test', 'test.parquet', 1, 6],
  ]);
  const [failure] = failures;
  assert.ok(Error.isError(failure?.error));
  assert.match(failure.error.message, /dev\.parquet is damaged/);
});

// Makes each read of the rows of the file fail, and keeps its size and its
// footer: the pages are between the 4 magic bytes at the start and the
// metadata, whose length is in the 8 bytes at the end.
async function spoil(path: string): Promise<void> {
  const bytes = await readFile(path);
  const metadataEnd = bytes.length - 8;
  const pagesEnd = metadataEnd - bytes.readUInt32LE(metadataEnd);
  await writeFile(path, bytes.fill(0xff, 4, pagesEnd));
}

// Breaks when a new split needs a new table, when a split that is gone keeps its
// rows, or when a file keeps the rows of the split that it was in before.
void test.each(
  [
    [
      'a split that it adds loads',
      { dev: 'a.parquet', test: 'b.parquet' },
      [1, 0],
      [
        ['dev', 'a.parquet', 0, 1],
        ['test', 'b.parquet', 0, 2],
      ],
    ],
    [
      'a file that another split names now moves its rows',
      { test: 'a.parquet' },
      [1, 1],
      [['test', 'a.parquet', 0, 1]],
    ],
    [
      'a split that is gone loses its rows',
      { test: 'b.parquet' },
      [1, 1],
      [['test', 'b.parquet', 0, 2]],
    ],
  ] as const,
  ([name, splits, committed, rows]) =>
    test(`in a new revision, ${name}`, async () => {
      await using cache = await hub();
      const files = {
        'a.parquet': parquet({ id: [1] }),
        'b.parquet': parquet({ id: [2] }),
      };
      await cache.download(first, {
        ...files,
        'README.md': card({ search: { dev: 'a.parquet' } }),
      });
      const loaded = new Warehouse(cache.folder, searches(cache.dataset()), [
        'search',
      ]);
      await loaded.load();
      await cache.download(second, {
        ...files,
        'README.md': card({ search: splits }),
      });

      const run = await loaded.load();

      assert.deepEqual(run, { committed: [committed], failure: undefined });
      assert.deepEqual(loaded.ids('search'), rows);
    }),
);

// Breaks when a config that the card lost reads as an empty table, whose rows are
// all deleted.
test('a config that a copy names and that the new card does not have fails and deletes nothing', async (t) => {
  await using cache = await hub();
  const file = { 'a.parquet': parquet({ id: [1] }) };
  await cache.download(first, {
    ...file,
    'README.md': card({ search: { dev: 'a.parquet' } }),
  });
  const loaded = new Warehouse(cache.folder, searches(cache.dataset()), [
    'search',
  ]);
  await loaded.load();
  await cache.download(second, {
    ...file,
    'README.md': card({ similar: { dev: 'a.parquet' } }),
  });

  const { count, deleted, failures } = await loaded.firstPass(t.signal);

  assert.deepEqual([count, deleted], [0, 0]);
  const [failure] = failures;
  assert.equal(failure?.failureType, 'config');
  assert.deepEqual(loaded.ids('search'), [['dev', 'a.parquet', 0, 1]]);
});

// Breaks when a revision that a reader cannot take is a dataset with no rows, or
// a failure that a retry can heal.
void test.each(
  [
    [
      'has no data file',
      { 'README.md': '# Nothing here yet' },
      'no-data-files',
    ],
    [
      'has a card that names no such config',
      {
        'README.md': card({ similar: { dev: 'a.parquet' } }),
        'a.parquet': parquet({ id: [1] }),
      },
      'unknown-config',
    ],
  ] as const,
  ([name, files, kind]) =>
    test(`a revision that ${name} is refused by name and deletes nothing`, async (t) => {
      await using cache = await hub();
      await cache.download(first, {
        'README.md': card({ default: { dev: 'a.parquet' } }),
        'a.parquet': parquet({ id: [1] }),
      });
      const loaded = new Warehouse(
        cache.folder,
        searches(cache.dataset(), ['default']),
        ['default'],
      );
      await loaded.load();
      await cache.download(second, files);

      const { count, deleted, failures } = await loaded.firstPass(t.signal);

      assert.deepEqual([count, deleted], [0, 0]);
      const [failure] = failures;
      assert.ok(failure?.error instanceof RefusedDatasetError);
      assert.equal(failure.error.problem.kind, kind);
      assert.equal(failure.failureType, 'config');
      assert.deepEqual(loaded.ids('default'), [['dev', 'a.parquet', 0, 1]]);
    }),
);

// The most important one. Breaks when the source trusts the folder: `hf` moves
// `main` before it brings the files, so the rows of each file that is still on
// its way are then deleted.
test('a download that is half there is a transient failure and deletes nothing, and its end loads', async (t) => {
  await using cache = await hub();
  const readme = card({ search: { dev: 'dev.parquet', test: 'test.parquet' } });
  const old = {
    'README.md': readme,
    'dev.parquet': parquet({ id: [1] }),
    'test.parquet': parquet({ id: [2] }),
  };
  await cache.download(first, old);
  const loaded = new Warehouse(cache.folder, searches(cache.dataset()), [
    'search',
  ]);
  await loaded.load();
  await cache.list(second, Object.keys(old));
  await cache.point(second);
  await cache.bring(second, {
    'README.md': readme,
    'dev.parquet': old['dev.parquet'],
  });

  const { count, deleted, failures } = await loaded.firstPass(t.signal);
  const during = loaded.ids('search');
  await cache.bring(second, { 'test.parquet': parquet({ id: [3] }) });
  const whole = await loaded.load();

  assert.deepEqual([count, deleted], [0, 0]);
  const [failure] = failures;
  assert.ok(failure?.error instanceof IncompleteDatasetError);
  assert.deepEqual(failure.error.files, ['test.parquet']);
  assert.equal(failure.failureType, 'transient');
  assert.deepEqual(during, [
    ['dev', 'dev.parquet', 0, 1],
    ['test', 'test.parquet', 0, 2],
  ]);
  assert.deepEqual(whole, { committed: [[1, 0]], failure: undefined });
});

// Breaks when a file that goes away after the check of the dataset ends a watch:
// `hf` brings it back, as it does one that the check misses.
test('a file that goes away between the check of the dataset and the listing is a transient failure and deletes nothing', async (t) => {
  let checked = async () => {};
  class ChangingDataset extends CachedDataset {
    override async read(options?: DatasetReadOptions) {
      const revision = await super.read(options);
      await checked();
      return revision;
    }
  }
  await using cache = await hub();
  await cache.download(first, {
    'README.md': card({ search: { dev: 'a.parquet', test: 'b.parquet' } }),
    'a.parquet': parquet({ id: [1] }),
    'b.parquet': parquet({ id: [2] }),
  });
  const dataset = new ChangingDataset({
    cache: cache.cache,
    repository: 'owner/searches',
    revision: 'main',
  });
  const loaded = new Warehouse(cache.folder, searches(dataset), ['search']);
  await loaded.load();
  checked = () =>
    rm(
      join(
        cache.cache,
        'datasets--owner--searches/snapshots',
        first,
        'b.parquet',
      ),
    );

  const { count, deleted, failures } = await loaded.firstPass(t.signal);

  assert.deepEqual([count, deleted], [0, 0]);
  const [failure] = failures;
  assert.ok(failure?.error instanceof MissingListedFileError);
  assert.equal(failure.failureType, 'transient');
  assert.deepEqual(loaded.ids('search'), [
    ['dev', 'a.parquet', 0, 1],
    ['test', 'b.parquet', 0, 2],
  ]);
});

// Breaks when a cache that is not there reads as a dataset with no files, or when
// the host is not told which command brings it.
test('a dataset that is not on the disk is a failure of the configuration', async (t) => {
  await using cache = await hub();
  const loaded = new Warehouse(cache.folder, searches(cache.dataset()), [
    'search',
  ]);

  const { failures } = await loaded.firstPass(t.signal);

  const [failure] = failures;
  assert.ok(failure?.error instanceof DatasetUnavailableError);
  assert.match(failure.error.message, /hf download owner\/searches/);
  assert.equal(failure.failureType, 'config');
});

// Breaks when a config of CSV files is tried again as a file that its writer has
// not finished, as an empty CSV file is, or when a missing one hides the refusal
// behind a download that cannot help. It stops no other config.
void test.each(
  [
    ['is on the disk', { 'b.csv': '' }],
    ['is not downloaded yet', {}],
  ] as const,
  ([name, brought]) =>
    test(`a config with a CSV file that ${name} is refused with the names of its files, and another config loads`, async (t) => {
      await using cache = await hub();
      const files = {
        'README.md': card({
          search: { dev: 'a.parquet' },
          mixed: { dev: 'a.parquet', test: 'b.csv', train: 'b.csv' },
        }),
        'a.parquet': parquet({ id: [1] }),
      };
      await cache.list(first, [...Object.keys(files), 'b.csv']);
      await cache.point(first);
      await cache.bring(first, { ...files, ...brought });
      const all = new Warehouse(cache.folder, searches(cache.dataset()), [
        'search',
      ]);
      const one = new Warehouse(
        cache.folder,
        searches(cache.dataset(), ['search']),
        ['search'],
      );

      const { failures } = await all.firstPass(t.signal);
      const run = await one.load();

      const [failure] = failures;
      assert.ok(failure?.error instanceof RefusedDatasetError);
      assert.deepEqual(failure.error.problem, {
        kind: 'not-parquet',
        config: 'mixed',
        files: ['b.csv'],
      });
      assert.equal(failure.failureType, 'config');
      assert.deepEqual(run, { committed: [[1, 0]], failure: undefined });
    }),
);

// Breaks when a column that a published dataset has cannot load, or takes the
// value of the field of the key.
test('a column of the files with the name of a field of the key loads under the next free name', async () => {
  await using cache = await hub();
  await cache.download(first, {
    'README.md': card({ search: { dev: 'a.parquet' } }),
    'a.parquet': parquet({ split: ['mine'], file: ['a.py'], row: [9] }),
  });
  const loaded = new Warehouse(cache.folder, searches(cache.dataset()), [
    'search',
  ]);

  await loaded.load();

  assert.deepEqual(
    loaded.rows(
      'SELECT "split", "file", "row", "split_1", "file_1", "row_1" FROM "search"',
    ),
    [
      {
        split: 'dev',
        file: 'a.parquet',
        row: 0,
        split_1: 'mine',
        file_1: 'a.py',
        row_1: 9,
      },
    ],
  );
});

// Breaks when the names of a ClassLabel, or that bytes are a picture or a sound,
// are lost, also for a column that gets another name, and when a feature that
// only says the type adds a text. The JSON is that of `datasets` 5.2.0.
test('what the features of the files say beyond the type is in the description of the column', async () => {
  await using cache = await hub();
  await cache.download(first, {
    'README.md': card({ search: { dev: 'a.parquet' } }),
    'a.parquet': parquet(
      { label: [0], split: [1], scan: ['a'], voice: ['b'], id: [1] },
      features({
        label: { names: ['neg', 'pos'], _type: 'ClassLabel' },
        split: { names: ['no', 'yes'], _type: 'ClassLabel' },
        scan: { _type: 'Image' },
        voice: { sampling_rate: 16000, _type: 'Audio' },
        id: { dtype: 'int32', _type: 'Value' },
      }),
    ),
  });

  const { label, split_1, scan, voice, id } = await properties(
    searches(cache.dataset()),
    'search',
  );

  assert.match(label?.description ?? '', / 0 is neg, 1 is pos\.$/);
  assert.match(split_1?.description ?? '', / 0 is no, 1 is yes\.$/);
  assert.match(scan?.description ?? '', / It is a picture\.$/);
  assert.match(voice?.description ?? '', / It is a sound, .* 16000 Hz\.$/);
  assert.match(id?.description ?? '', /^The column id of the files: [^.]*\.$/);
});

const tag = { names: ['O', 'B-PER'], _type: 'ClassLabel' };
const words = { dtype: 'string', _type: 'Value' };

// Breaks when what a feature below the top of a column says is lost, or when a
// reader cannot tell which part of the value it is about. The JSON is that of
// `datasets` 5.2.0.
void test.each<[string, unknown, string]>(
  [
    [
      'a list',
      { feature: tag, _type: 'List' },
      ' In each item, 0 is O, 1 is B-PER.',
    ],
    [
      'a list of large lists',
      { feature: { feature: tag, _type: 'LargeList' }, _type: 'List' },
      ' In each item of each item, 0 is O, 1 is B-PER.',
    ],
    [
      'a struct',
      { verdict: tag, text: words },
      ' In the field "verdict", 0 is O, 1 is B-PER.',
    ],
    [
      'a list in a struct in a struct',
      { inner: { tags: { feature: tag, _type: 'List' } } },
      ' In each item of the field "tags" of the field "inner", 0 is O, 1 is B-PER.',
    ],
    [
      'a list of structs with two of them',
      {
        feature: {
          role: { names: ['user', 'bot'], _type: 'ClassLabel' },
          text: words,
          tag,
        },
        _type: 'List',
      },
      ' In the field "role" of each item, 0 is user, 1 is bot. In the field "tag" of each item, 0 is O, 1 is B-PER.',
    ],
    [
      'a list of pictures',
      { feature: { _type: 'Image' }, _type: 'List' },
      ' Each item is a picture.',
    ],
    [
      'a list of structs with a sound and a label',
      {
        feature: {
          voice: { sampling_rate: 16000, _type: 'Audio' },
          tag,
        },
        _type: 'List',
      },
      ' The field "voice" of each item is a sound, which the library datasets reads at 16000 Hz. In the field "tag" of each item, 0 is O, 1 is B-PER.',
    ],
    ['a list of plain texts', { feature: words, _type: 'List' }, ''],
  ],
  ([name, feature, sentences]) =>
    test(`the description of ${name} says what its parts are`, async () => {
      await using cache = await hub();
      await cache.download(first, {
        'README.md': card({ search: { dev: 'a.parquet' } }),
        'a.parquet': parquet({ nested: [1] }, features({ nested: feature })),
      });

      const { nested } = await properties(searches(cache.dataset()), 'search');

      assert.equal(
        nested?.description,
        `The column nested of the files: an integer.${sentences}`,
      );
    }),
);

// Breaks when the names of one file are given to the numbers of another one.
test('label names that two files do not agree on are not in the description, which says so', async () => {
  await using cache = await hub();
  const labelled = (names: string[]) =>
    parquet(
      { label: [0] },
      features({ label: { names, _type: 'ClassLabel' } }),
    );
  await cache.download(first, {
    'README.md': card({ search: { dev: 'a.parquet', test: 'b.parquet' } }),
    'a.parquet': labelled(['neg', 'pos']),
    'b.parquet': labelled(['pos', 'neg']),
  });

  const { label } = await properties(searches(cache.dataset()), 'search');

  assert.match(label?.description ?? '', / Its files do not agree/);
  assert.doesNotMatch(label?.description ?? '', /neg|pos/);
});

// Breaks when the names of one file are said of the numbers of a file that gives
// none, and when a file that has no such column takes them away.
void test.each<[string, Uint8Array, RegExp]>(
  [
    [
      'whose feature says only the type',
      parquet(
        { label: [5] },
        features({ label: { dtype: 'int32', _type: 'Value' } }),
      ),
      / an integer\. Its files do not agree on what its values mean\.$/,
    ],
    [
      'whose footer has no feature',
      parquet({ label: [5] }),
      / an integer\. Its files do not agree on what its values mean\.$/,
    ],
    [
      'that does not have the column',
      parquet(
        { id: [5] },
        features({ id: { dtype: 'int32', _type: 'Value' } }),
      ),
      / an integer\. 0 is neg, 1 is pos\.$/,
    ],
  ],
  ([name, other, description]) =>
    test(`the description of a column with label names in one file is true of another file ${name}`, async () => {
      await using cache = await hub();
      await cache.download(first, {
        'README.md': card({
          search: { train: 'a.parquet', test: 'b.parquet' },
        }),
        'a.parquet': parquet(
          { label: [0] },
          features({ label: { names: ['neg', 'pos'], _type: 'ClassLabel' } }),
        ),
        'b.parquet': other,
      });

      const { label } = await properties(searches(cache.dataset()), 'search');

      assert.match(label?.description ?? '', description);
    }),
);

// Breaks when a text that only describes stops the load of the rows.
void test.each<[string, KeyValue]>(
  [
    ['is no JSON', { key: 'huggingface', value: '{"info": ' }],
    ['has no value', { key: 'huggingface' }],
    ['has another form', { key: 'huggingface', value: '{"info": {}}' }],
  ],
  ([name, metadata]) =>
    test(`a file whose huggingface key ${name} loads`, async () => {
      await using cache = await hub();
      await cache.download(first, {
        'README.md': card({ search: { dev: 'a.parquet' } }),
        'a.parquet': parquet({ id: [1] }, [metadata]),
      });
      const loaded = new Warehouse(cache.folder, searches(cache.dataset()), [
        'search',
      ]);

      const run = await loaded.load();

      assert.deepEqual(run, { committed: [[1, 0]], failure: undefined });
    }),
);

// A dataset whose branch moves to the other commit after each read.
class MovingDataset extends CachedDataset {
  readonly #hub: Hub;
  #next = second;

  constructor(cache: Hub) {
    super({
      cache: cache.cache,
      repository: 'owner/searches',
      revision: 'main',
    });
    this.#hub = cache;
  }

  override async read(options?: DatasetReadOptions) {
    const revision = await super.read(options);
    await this.#hub.point(this.#next);
    this.#next = this.#next === second ? first : second;
    return revision;
  }
}

// Breaks when each config reads the dataset for itself.
test('all the configs of a pass are of one commit, also when the branch moves meanwhile', async () => {
  await using cache = await hub();
  const readme = card({
    corpus: { train: 'corpus.parquet' },
    queries: { train: 'queries.parquet' },
  });
  for (const [commit, id] of [
    [second, 2],
    [first, 1],
  ] as const)
    await cache.download(commit, {
      'README.md': readme,
      'corpus.parquet': parquet({ id: [id] }),
      'queries.parquet': parquet({ id: [id] }),
    });
  const loaded = new Warehouse(
    cache.folder,
    searches(new MovingDataset(cache)),
    ['corpus', 'queries'],
  );

  await loaded.load();

  const [corpus] = loaded.rows('SELECT "id" FROM "corpus"');
  assert.ok(corpus);
  assert.deepEqual(loaded.rows('SELECT "id" FROM "queries"'), [corpus]);
});

// Breaks when a reader of the database cannot tell that rows of the dataset are
// in no table, or whether the rows follow a branch or stay at a commit.
test('extraction_coverage has the config, the revision that the host asks for, and the data files that no config names', async () => {
  await using cache = await hub();
  await cache.download(first, {
    'README.md': card({ search: { dev: 'a.parquet' } }),
    'a.parquet': parquet({ id: [1] }),
    'forgotten.parquet': parquet({ id: [2] }),
    LICENSE: 'MIT',
  });
  const loaded = new Warehouse(cache.folder, searches(cache.dataset()), [
    'search',
  ]);

  await loaded.load();

  const [coverage] = loaded.rows('SELECT "selection" FROM extraction_coverage');
  assert.deepEqual(JSON.parse(String(coverage?.['selection'])), {
    config: 'search',
    revision: 'main',
    undeclared: ['forgotten.parquet'],
  });
});

// Breaks when the coverage gives a revision that nobody asked for.
test('extraction_coverage of a folder has no revision', async () => {
  await using scratch = await new TemporaryFiles().directory(
    'source-hugging-face-',
    { files: { 'reviews/train.parquet': parquet({ id: [1] }) } },
  );
  const loaded = new Warehouse(
    scratch.path,
    searches(new DatasetFolder(join(scratch.path, 'reviews'))),
    ['default'],
  );

  await loaded.load();

  const [coverage] = loaded.rows('SELECT "selection" FROM extraction_coverage');
  assert.deepEqual(JSON.parse(String(coverage?.['selection'])), {
    config: 'default',
    undeclared: [],
  });
});

// Breaks when a folder that a program wrote needs a card or a listing, or when a
// file that the program deleted keeps its rows.
test('a folder with no card is the config default, with the splits that the names of its files give', async () => {
  await using scratch = await new TemporaryFiles().directory(
    'source-hugging-face-',
    {
      files: {
        'reviews/train.parquet': parquet({ id: [1, 2] }),
        'reviews/test.parquet': parquet({ id: [3] }),
      },
    },
  );
  const root = join(scratch.path, 'reviews');
  const loaded = new Warehouse(
    scratch.path,
    searches(new DatasetFolder(root)),
    ['default'],
  );

  const run = await loaded.load();
  const rows = loaded.ids('default');
  await rm(join(root, 'test.parquet'));
  const deleted = await loaded.load();

  assert.deepEqual(run, { committed: [[3, 0]], failure: undefined });
  assert.deepEqual(rows, [
    ['test', 'test.parquet', 0, 3],
    ['train', 'train.parquet', 0, 1],
    ['train', 'train.parquet', 1, 2],
  ]);
  assert.deepEqual(deleted, { committed: [[0, 1]], failure: undefined });
});

// A folder that a program wrote, in which a link leads to the folder of one of its
// two files.
async function reviews() {
  const scratch = await new TemporaryFiles().directory('source-hugging-face-', {
    files: {
      'reviews/train.parquet': parquet({ id: [1] }),
      'disk/test.parquet': parquet({ id: [2] }),
    },
  });
  const at = (path: string) => join(scratch.path, path);
  await symlink('../disk', at('reviews/more'));
  return {
    at,
    folder: scratch.path,
    dataset: () => new DatasetFolder(at('reviews')),
    [Symbol.asyncDispose]: () => scratch[Symbol.asyncDispose](),
  };
}

type Reviews = Awaited<ReturnType<typeof reviews>>;

// Breaks when a scan of a folder is trusted as a manifest is: the files of a disk
// that is not mounted then look deleted. The link stands in for a mount, which the
// guard tells by the same comparison.
void test.each<
  [
    string,
    (written: Reviews) => Promise<void>,
    abstract new (...args: never) => Error,
    RegExp,
  ]
>(
  [
    [
      'that is away',
      ({ at }) => rename(at('reviews'), at('away')),
      DatasetUnavailableError,
      /ENOENT/,
    ],
    [
      'with an empty folder in its place',
      async ({ at }) => {
        await rename(at('reviews'), at('away'));
        await mkdir(at('reviews'));
      },
      RefusedDatasetError,
      /no data file/,
    ],
    [
      'with a link that leads to nothing',
      ({ at }) => rename(at('disk'), at('away')),
      DatasetUnavailableError,
      /"more"/,
    ],
    [
      'with a link that leads to an empty folder',
      async ({ at }) => {
        await rename(at('disk'), at('away'));
        await mkdir(at('disk'));
      },
      ParquetFolderUnavailableError,
      /"more" had files that the last pass loaded/,
    ],
    [
      'with another folder in its place that has only the link',
      async ({ at }) => {
        await rename(at('reviews'), at('away'));
        await mkdir(at('reviews'));
        await symlink('../disk', at('reviews/more'));
      },
      ParquetFolderUnavailableError,
      /the folder itself had files that the last pass loaded/,
    ],
  ],
  ([name, change, type, message]) =>
    test(`a folder ${name} fails as one that the user has to correct and deletes nothing`, async (t) => {
      await using written = await reviews();
      const loaded = new Warehouse(
        written.folder,
        searches(written.dataset()),
        ['default'],
      );
      await loaded.load();
      await change(written);

      const { count, deleted, failures } = await loaded.firstPass(t.signal);

      assert.deepEqual([count, deleted], [0, 0]);
      const [failure] = failures;
      assert.ok(failure?.error instanceof type);
      assert.match(failure.error.message, message);
      assert.equal(failure.failureType, 'config');
      assert.deepEqual(loaded.ids('default'), [
        ['test', 'more/test.parquet', 0, 2],
        ['train', 'train.parquet', 0, 1],
      ]);
    }),
);

// Breaks when the guard also refuses files that were deleted, or when a pass that
// it refused replaces what the last good one saved.
test('a linked folder that comes back writes nothing, and a link that is deleted takes its rows', async (t) => {
  await using written = await reviews();
  const { at } = written;
  const loaded = new Warehouse(written.folder, searches(written.dataset()), [
    'default',
  ]);
  await loaded.load();
  await rename(at('disk'), at('away'));
  await mkdir(at('disk'));
  await loaded.firstPass(t.signal);
  const again = await loaded.firstPass(t.signal);
  await rm(at('disk'), { recursive: true });
  await rename(at('away'), at('disk'));

  const back = await loaded.load();
  await rm(at('reviews/more'));
  const unlinked = await loaded.load();

  assert.ok(again.failures[0]?.error instanceof ParquetFolderUnavailableError);
  assert.deepEqual(back, { committed: [[0, 0]], failure: undefined });
  assert.deepEqual(unlinked, { committed: [[0, 1]], failure: undefined });
  assert.deepEqual(loaded.ids('default'), [['train', 'train.parquet', 0, 1]]);
});

// A folder whose disk comes back after a read, before the files are listed.
class ReturningDisk extends DatasetFolder {
  #back: () => Promise<void> = async () => {};

  comesBack(back: () => Promise<void>): void {
    this.#back = back;
  }

  override async read(options?: DatasetReadOptions) {
    const revision = await super.read(options);
    if (!revision.listing.paths.includes('more/test.parquet'))
      await this.#back();
    return revision;
  }
}

// Breaks when the guard asks what is in the place of the disk after the scan: the
// disk is there, and the files that the scan did not find look deleted.
test('a disk that comes back between the scan and the listing takes no rows with it', async (t) => {
  await using written = await reviews();
  const { at } = written;
  const dataset = new ReturningDisk(at('reviews'));
  const loaded = new Warehouse(written.folder, searches(dataset), ['default']);
  await loaded.load();
  await rename(at('disk'), at('away'));
  await mkdir(at('disk'));
  let scans = 0;
  dataset.comesBack(async () => {
    scans += 1;
    // The first scan is that of the discovery, and the second that of the pass.
    if (scans !== 2) return;
    await rm(at('disk'), { recursive: true });
    await rename(at('away'), at('disk'));
  });

  const { deleted, failures } = await loaded.firstPass(t.signal);

  assert.equal(scans, 2);
  assert.equal(deleted, 0);
  assert.ok(failures[0]?.error instanceof ParquetFolderUnavailableError);
  assert.deepEqual(loaded.ids('default'), [
    ['test', 'more/test.parquet', 0, 2],
    ['train', 'train.parquet', 0, 1],
  ]);
});

// What `hf download --local-dir` keeps of the commit in the folder. The seconds
// are the time of the download.
async function localDownload(
  root: string,
  commit: string,
  paths: readonly string[],
  seconds: number,
): Promise<void> {
  const local = join(root, '.cache/huggingface');
  const files = {
    [`trees/${commit}.json`]: JSON.stringify({
      format_version: 1,
      files: Object.fromEntries(paths.map((path) => [path, { size: 1 }])),
    }),
    ...Object.fromEntries(
      paths.map((path) => [
        `download/${path}.metadata`,
        `${commit}\n957b2579c6ef2099\n${seconds}\n`,
      ]),
    ),
  };
  for (const [path, content] of Object.entries(files)) {
    await mkdir(dirname(join(local, path)), { recursive: true });
    await writeFile(join(local, path), content);
  }
}

// Breaks when a download saves no folders: the first pass that finds the listing
// of `hf` gone scans the folder, and takes the files of a disk that is away for
// deleted ones.
test('a download that becomes a folder of its own deletes nothing for a linked folder that is away', async (t) => {
  await using written = await reviews();
  const { at } = written;
  const paths = ['more/test.parquet', 'train.parquet'];
  await localDownload(at('reviews'), first, paths, 1);
  const loaded = new Warehouse(written.folder, searches(written.dataset()), [
    'default',
  ]);
  await loaded.load();
  await rm(at('reviews/.cache'), { recursive: true });
  await rename(at('disk'), at('away'));
  await mkdir(at('disk'));

  const { count, deleted, failures } = await loaded.firstPass(t.signal);
  await rm(at('disk'), { recursive: true });
  await rename(at('away'), at('disk'));
  const back = await loaded.load();

  assert.deepEqual([count, deleted], [0, 0]);
  const [failure] = failures;
  assert.ok(failure?.error instanceof ParquetFolderUnavailableError);
  assert.match(failure.error.message, /"more" had files/);
  assert.deepEqual(back, { committed: [[0, 0]], failure: undefined });
  assert.deepEqual(loaded.ids('default'), [
    ['test', 'more/test.parquet', 0, 2],
    ['train', 'train.parquet', 0, 1],
  ]);
});

// Breaks when a cache saves no folders: a host that gives the source a folder in
// place of the cache then loses the rows of the files that are not in it yet.
test('a written folder in place of a cache deletes nothing when only a linked folder of it has files', async (t) => {
  await using cache = await hub();
  await using written = await reviews();
  const { at } = written;
  await cache.download(first, {
    'more/test.parquet': parquet({ id: [2] }),
    'train.parquet': parquet({ id: [1] }),
  });
  await new Warehouse(cache.folder, searches(cache.dataset()), [
    'default',
  ]).load();
  await rm(at('reviews/train.parquet'));
  const loaded = new Warehouse(cache.folder, searches(written.dataset()), [
    'default',
  ]);

  const { count, deleted, failures } = await loaded.firstPass(t.signal);

  assert.deepEqual([count, deleted], [0, 0]);
  const [failure] = failures;
  assert.ok(failure?.error instanceof ParquetFolderUnavailableError);
  assert.match(failure.error.message, /the folder itself had files/);
  assert.deepEqual(loaded.ids('default'), [
    ['test', 'more/test.parquet', 0, 2],
    ['train', 'train.parquet', 0, 1],
  ]);
});

// The control. Breaks when a folder with the listing of `hf` in it is scanned: what
// a commit has does not depend on which folder is on the disk.
test('a listed file of a download whose linked folder is empty is not downloaded yet', async (t) => {
  await using written = await reviews();
  const { at } = written;
  const paths = ['more/test.parquet', 'train.parquet'];
  await localDownload(at('reviews'), first, paths, 1);
  const loaded = new Warehouse(written.folder, searches(written.dataset()), [
    'default',
  ]);
  await loaded.load();
  await rm(at('disk/test.parquet'));

  const { count, deleted, failures } = await loaded.firstPass(t.signal);

  assert.deepEqual([count, deleted], [0, 0]);
  assert.ok(failures[0]?.error instanceof IncompleteDatasetError);
  assert.equal(failures[0].failureType, 'transient');
});

// Breaks when the folder says which files there are: `hf` does not delete a file
// that a new commit dropped, and a glob of the card still finds it.
test('a file that a new commit dropped loses its rows, also when --local-dir still has it', async () => {
  await using scratch = await new TemporaryFiles().directory(
    'source-hugging-face-',
    {
      files: {
        'searches/README.md': card({ search: { dev: '"*.parquet"' } }),
        'searches/a.parquet': parquet({ id: [1] }),
        'searches/b.parquet': parquet({ id: [2] }),
      },
    },
  );
  const root = join(scratch.path, 'searches');
  await localDownload(root, first, ['README.md', 'a.parquet', 'b.parquet'], 1);
  const loaded = new Warehouse(
    scratch.path,
    searches(new DatasetFolder(root)),
    ['search'],
  );
  await loaded.load();
  await localDownload(root, second, ['README.md', 'a.parquet'], 2);

  const run = await loaded.load();

  assert.deepEqual(run, { committed: [[0, 1]], failure: undefined });
  assert.deepEqual(loaded.ids('search'), [['dev', 'a.parquet', 0, 1]]);
});

// The real time, but that a minute, the wait between two checks of the watch, is
// 10 milliseconds.
const quickClock: PipelineClock = {
  Date,
  performance,
  clearTimeout: globalThis.clearTimeout,
  setTimeout: (callback, ms) =>
    globalThis.setTimeout(callback, ms === 60_000 ? 10 : ms),
};

// Breaks when the change signal does not follow the branch, or tells only some of
// the configs.
test('a watch loads the new commit of a branch, for each config', async (t) => {
  await using cache = await hub();
  const readme = card({
    corpus: { train: 'corpus.parquet' },
    queries: { train: 'queries.parquet' },
  });
  await cache.download(first, {
    'README.md': readme,
    'corpus.parquet': parquet({ id: [1] }),
    'queries.parquet': parquet({ id: [2] }),
  });
  const loaded = new Warehouse(
    cache.folder,
    searches(cache.dataset()),
    ['corpus', 'queries'],
    quickClock,
  );
  const stop = new AbortController();
  const passes = loaded.pipeline.watch({
    signal: AbortSignal.any([stop.signal, t.signal]),
  });
  const files = {
    'README.md': readme,
    'corpus.parquet': parquet({ id: [3] }),
    'queries.parquet': parquet({ id: [4] }),
  };
  try {
    await passes.next();
    await cache.list(second, Object.keys(files));
    await cache.bring(second, files);
    await cache.point(second);
    await passes.next();
  } finally {
    stop.abort();
    await passes.return(undefined);
  }

  assert.deepEqual(loaded.ids('corpus'), [['train', 'corpus.parquet', 0, 3]]);
  assert.deepEqual(loaded.ids('queries'), [['train', 'queries.parquet', 0, 4]]);
});

// Breaks when an empty selection selects every config, or none.
test('an empty list of configs is refused at construction', () => {
  // @ts-expect-error A selection has a config: a host in JavaScript can leave it out.
  assert.throws(() => searches(new DatasetFolder('/never'), []), TypeError);
});

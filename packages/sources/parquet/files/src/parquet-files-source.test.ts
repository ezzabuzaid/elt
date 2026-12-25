import assert from 'node:assert/strict';
import { writeFileSync } from 'node:fs';
import {
  chmod,
  mkdir,
  readFile,
  rename,
  rm,
  symlink,
  truncate,
  utimes,
  writeFile,
} from 'node:fs/promises';
import { dirname, join, relative } from 'node:path';

import { createClock } from '@sinonjs/fake-timers';
import { SemaphoreSlim } from '@zukhruf/async';
import { TemporaryFiles, isErrno } from '@zukhruf/fs';
import { test } from '@zukhruf/parameterized-test';
import { open } from '@zukhruf/sqlite-open';
import { waitFor } from '@zukhruf/testing/async';
import { DuckDB } from '@zukhruf/testing/duckdb';

import {
  DamagedParquetError,
  EncryptedParquetError,
  NotParquetError,
  UnfinishedParquetError,
} from '@eltjs/codec-parquet';
import {
  Connection,
  Copy,
  CopyProgress,
  Pipeline,
  type PipelineClock,
  PipelineError,
  type WatchEvent,
  passChannels,
} from '@eltjs/elt';
import {
  SQLiteDestination,
  SQLiteSyncHistory,
  type SQLiteTable,
  warehouse,
} from '@eltjs/elt-sqlite';
import {
  ParquetColumnConflictError,
  ParquetFolderUnavailableError,
} from '@eltjs/sdk-parquet-files';

import {
  ParquetFilesChangedError,
  ParquetFilesSource,
} from './parquet-files-source.ts';

const incremental = {
  syncMode: 'incremental',
  destinationSyncMode: 'append_dedup',
} as const;
const fullRefresh = {
  syncMode: 'full_refresh',
  destinationSyncMode: 'overwrite',
} as const;

// A folder of exports beside the database that its stream `orders` loads into.
class Exports implements AsyncDisposable {
  readonly root: string;
  readonly #scratch: { readonly path: string } & AsyncDisposable;
  readonly #destination: SQLiteDestination;

  constructor(scratch: { readonly path: string } & AsyncDisposable) {
    this.#scratch = scratch;
    this.root = join(scratch.path, 'root');
    this.#destination = new SQLiteDestination({
      path: join(scratch.path, 'out.sqlite'),
    });
    using database = open(this.#destination.path);
    warehouse.apply(database, { rows: 'keep' });
  }

  [Symbol.asyncDispose](): PromiseLike<void> {
    return this.#scratch[Symbol.asyncDispose]();
  }

  // Beside the root.
  beside(name: string): string {
    return join(this.#scratch.path, name);
  }

  at(file: string): string {
    return join(this.root, file);
  }

  // DuckDB writes the rows of the query into a file of the root.
  async write(file: string, query: string, options = ''): Promise<void> {
    const path = this.at(file);
    await mkdir(dirname(path), { recursive: true });
    await using database = await new DuckDB().database();
    await database.connection.run(
      `COPY (${query}) TO '${path}' (FORMAT parquet${options})`,
    );
  }

  // Makes each read of the rows of the file fail, and keeps its size and its
  // footer: the pages are between the 4 magic bytes at the start and the
  // metadata, whose length is in the 8 bytes at the end.
  async spoil(file: string): Promise<void> {
    const bytes = await readFile(this.at(file));
    const metadataEnd = bytes.length - 8;
    const pagesEnd = metadataEnd - bytes.readUInt32LE(metadataEnd);
    await writeFile(this.at(file), bytes.fill(0xff, 4, pagesEnd));
  }

  pipeline({
    root = this.root,
    clock = globalThis,
    modes = incremental,
  }: {
    readonly root?: string;
    readonly clock?: PipelineClock;
    readonly modes?: typeof incremental | typeof fullRefresh;
  } = {}): Pipeline<SQLiteTable> {
    return new Pipeline({
      history: new SQLiteSyncHistory(),
      clock,
      admission: new SemaphoreSlim(1),
      connections: [
        new Connection({
          name: 'exports',
          source: new ParquetFilesSource({
            name: 'shop',
            root,
            streams: { orders: { globs: ['**/*.parquet'] } },
          }),
          destination: this.#destination,
          steps: [
            new Copy({ name: 'orders' }, this.#destination.table('orders'), {
              id: 'orders',
              ...modes,
            }),
          ],
        }),
      ],
    });
  }

  rows(query: string): Record<string, unknown>[] {
    using database = open(this.#destination.path, { readOnly: true });
    return database
      .prepare(query)
      .all()
      .map((row) => ({ ...row }));
  }

  // The ids of the loaded rows of each file, in the order of their places.
  loaded(): Record<string, unknown[]> {
    const ids: Record<string, unknown[]> = {};
    for (const { file, id } of this.rows(
      'SELECT "file", "id" FROM "orders" ORDER BY "file", "row"',
    ))
      (ids[String(file)] ??= []).push(id);
    return ids;
  }
}

async function exported(): Promise<Exports> {
  await using stack = new AsyncDisposableStack();
  const scratch = stack.use(
    await new TemporaryFiles().directory('source-parquet-files-', {
      files: { 'root/README.md': 'Not a file of the stream.' },
    }),
  );
  const exports = new Exports(scratch);
  stack.move();
  return exports;
}

// What a run committed, and its failures.
async function load(pipeline: Pipeline<SQLiteTable>) {
  const [result] = await pipeline.run().then(
    (results) => results.map((copied) => ({ ...copied, failures: [] })),
    (error: unknown) => {
      if (error instanceof PipelineError) return error.results;
      throw error;
    },
  );
  assert.ok(result);
  const { count, deleted, failures } = result;
  return { count, deleted, failures };
}

// What the one copy of a pass committed, and its failures.
function outcomeIn(event: IteratorResult<WatchEvent<SQLiteTable>, unknown>) {
  assert.ok(!event.done);
  assert.strictEqual(event.value.kind, 'pass');
  const [outcome] = event.value.outcomes;
  assert.ok(outcome);
  return outcome;
}

// The first pass of a watch, which waits for no retry. A run waits minutes for
// the retries of a transient failure, so a test that expects a failure of any
// type takes this pass: a wrong type then fails it at once.
async function firstPass(pipeline: Pipeline<SQLiteTable>, signal: AbortSignal) {
  const stop = new AbortController();
  const passes = pipeline.watch({
    signal: AbortSignal.any([stop.signal, signal]),
  });
  try {
    return outcomeIn(await passes.next());
  } finally {
    stop.abort();
    await passes.return(undefined);
  }
}

// Breaks when a row gets another key than its file and its place, when a file
// is left out, or when a second run writes a row again.
test('a first run loads each row of each file under its file and its place, and a run with no change writes nothing', async () => {
  await using exports = await exported();
  await exports.write('a.parquet', 'SELECT * FROM (VALUES (7), (5)) t(id)');
  await exports.write('2026/12/b.parquet', 'SELECT 5 AS id');
  const pipeline = exports.pipeline();

  const first = await load(pipeline);
  const second = await load(pipeline);

  assert.deepEqual(first, { count: 3, deleted: 0, failures: [] });
  assert.deepEqual(second, { count: 0, deleted: 0, failures: [] });
  await using database = await new DuckDB().database();
  const answer = await database.connection.runAndReadAll(
    `SELECT filename, file_row_number::INTEGER, id FROM read_parquet('${exports.at('**/*.parquet')}', filename = true) ORDER BY filename, file_row_number`,
  );
  assert.deepEqual(
    exports
      .rows('SELECT "file", "row", "id" FROM "orders" ORDER BY "file", "row"')
      .map(({ file, row, id }) => [file, row, id]),
    answer
      .getRows()
      .map(([file, row, id]) => [
        relative(exports.root, String(file)),
        row,
        id,
      ]),
  );
});

// Breaks when a changed file is found by a time that moved forward, or when one
// changed file reads the others again: no read of the rows of a.parquet can
// succeed by then, and its size, its write time and its footer are the old ones.
test('a rewritten file is read alone, also when its write time goes back', async (t) => {
  await using exports = await exported();
  await exports.write('a.parquet', 'SELECT 1 AS id FROM range(4)');
  await exports.write('b.parquet', 'SELECT 1 AS id FROM range(2)');
  await utimes(exports.at('a.parquet'), 1, 1);
  const pipeline = exports.pipeline();
  await load(pipeline);
  await exports.spoil('a.parquet');
  await utimes(exports.at('a.parquet'), 1, 1);
  await exports.write('b.parquet', 'SELECT 2 AS id FROM range(3)');
  await utimes(exports.at('b.parquet'), 1, 1);

  const result = await load(pipeline);
  const rows = exports.loaded();
  await utimes(exports.at('a.parquet'), 2, 2);
  const read = await firstPass(pipeline, t.signal);

  assert.deepEqual(result, { count: 3, deleted: 0, failures: [] });
  assert.deepEqual(rows, {
    'a.parquet': [1, 1, 1, 1],
    'b.parquet': [2, 2, 2],
  });
  assert.ok(read.failures[0]?.error instanceof DamagedParquetError);
});

// Breaks when the source keeps the newest write time and skips what is older.
test('a file that comes late with an older write time than the others loads', async () => {
  await using exports = await exported();
  await exports.write('b.parquet', 'SELECT 1 AS id');
  const pipeline = exports.pipeline();
  await load(pipeline);
  await exports.write('a.parquet', 'SELECT 2 AS id');
  await utimes(exports.at('a.parquet'), 1, 1);

  const result = await load(pipeline);

  assert.deepEqual(result, { count: 1, deleted: 0, failures: [] });
});

// Breaks when a deleted file keeps its rows, or when a renamed one does.
test('the rows of a deleted file are deleted, and a renamed file gets new ones', async () => {
  await using exports = await exported();
  await exports.write('gone.parquet', 'SELECT 1 AS id FROM range(4)');
  await exports.write('old.parquet', 'SELECT 1 AS id FROM range(2)');
  await exports.write('stays.parquet', 'SELECT 1 AS id');
  const pipeline = exports.pipeline();
  await load(pipeline);
  await rm(exports.at('gone.parquet'));
  await rename(exports.at('old.parquet'), exports.at('new.parquet'));

  const result = await load(pipeline);

  assert.deepEqual(result, { count: 2, deleted: 6, failures: [] });
  assert.deepEqual(exports.loaded(), {
    'new.parquet': [1, 1],
    'stays.parquet': [1],
  });
});

// Breaks when the key holds the row group, or when the place counts from the
// start of the group: the same rows in other groups are then other rows.
test('the same rows in other row groups write nothing, and a shorter file loses its last rows', async () => {
  await using exports = await exported();
  const rows = (count: number) => `SELECT range AS id FROM range(${count})`;
  await exports.write('a.parquet', rows(5000), ', ROW_GROUP_SIZE 2048');
  const pipeline = exports.pipeline();

  const first = await load(pipeline);
  await exports.write('a.parquet', rows(5000));
  const regrouped = await load(pipeline);
  await exports.write('a.parquet', rows(3000), ', ROW_GROUP_SIZE 2048');
  const shorter = await load(pipeline);

  assert.deepEqual(first, { count: 5000, deleted: 0, failures: [] });
  assert.deepEqual(regrouped, { count: 0, deleted: 0, failures: [] });
  assert.deepEqual(shorter, { count: 0, deleted: 2000, failures: [] });
  assert.deepEqual(
    exports.rows(
      'SELECT count(*) AS "rows", max("row") AS "last", sum("row" <> "id") AS "moved" FROM "orders"',
    ),
    [{ rows: 3000, last: 2999, moved: 0 }],
  );
});

// Breaks when the identity has the path: a folder that moves then loads again.
test('a folder that moves keeps its rows and its checkpoint', async () => {
  await using exports = await exported();
  await exports.write('a.parquet', 'SELECT 1 AS id');
  await load(exports.pipeline());
  await rename(exports.root, exports.beside('moved'));

  const result = await load(
    exports.pipeline({ root: exports.beside('moved') }),
  );

  assert.deepEqual(result, { count: 0, deleted: 0, failures: [] });
});

// Breaks when a folder that is not there reads as a folder with no files.
test('a missing folder, and an empty folder in its place, fail and delete nothing, and the folder that comes back writes nothing', async (t) => {
  await using exports = await exported();
  await exports.write('a.parquet', 'SELECT 1 AS id');
  const pipeline = exports.pipeline();
  await load(pipeline);
  await rename(exports.root, exports.beside('away'));

  const missing = await firstPass(pipeline, t.signal);
  await mkdir(exports.root);
  const empty = await firstPass(pipeline, t.signal);
  const kept = exports.loaded();
  await rm(exports.root, { recursive: true });
  await rename(exports.beside('away'), exports.root);
  const back = await load(pipeline);

  for (const { count, deleted, failures } of [missing, empty]) {
    assert.deepEqual([count, deleted], [0, 0]);
    assert.ok(failures[0]?.error instanceof ParquetFolderUnavailableError);
    assert.equal(failures[0].failureType, 'config');
  }
  assert.deepEqual(kept, { 'a.parquet': [1] });
  assert.deepEqual(back, { count: 0, deleted: 0, failures: [] });
  assert.deepEqual(exports.loaded(), { 'a.parquet': [1] });
});

// Breaks when the source compares no identity of the folders below the root:
// the files of a disk that is not mounted then look deleted.
test('an empty folder in the place of one that a link leads to deletes nothing, and a link that is deleted takes its rows', async (t) => {
  await using exports = await exported();
  await exports.write('a.parquet', 'SELECT 1 AS id');
  await exports.write('../disk/b.parquet', 'SELECT 2 AS id');
  await symlink('../disk', exports.at('train'));
  const pipeline = exports.pipeline();
  await load(pipeline);
  await rename(exports.beside('disk'), exports.beside('away'));
  await mkdir(exports.beside('disk'));

  const away = await firstPass(pipeline, t.signal);
  const kept = exports.loaded();
  await rm(exports.beside('disk'), { recursive: true });
  await rename(exports.beside('away'), exports.beside('disk'));
  const back = await load(pipeline);
  await rm(exports.at('train'));
  const unlinked = await load(pipeline);

  assert.deepEqual([away.count, away.deleted], [0, 0]);
  const error = away.failures[0]?.error;
  assert.ok(error instanceof ParquetFolderUnavailableError);
  assert.match(error.message, /"train"/);
  assert.deepEqual(kept, { 'a.parquet': [1], 'train/b.parquet': [2] });
  assert.deepEqual(back, { count: 0, deleted: 0, failures: [] });
  assert.deepEqual(unlinked, { count: 0, deleted: 1, failures: [] });
});

// Breaks when a folder below the root that is still the same one, and has no
// file any more, counts as one that is away: its deleted files then keep their
// rows, and each run fails.
test('files that are deleted behind a link that stays lose their rows, and load again when they are back', async () => {
  await using exports = await exported();
  await exports.write('a.parquet', 'SELECT 1 AS id');
  await exports.write('../disk/b.parquet', 'SELECT 2 AS id FROM range(3)');
  await symlink('../disk', exports.at('train'));
  const pipeline = exports.pipeline();
  await load(pipeline);
  await rm(exports.beside('disk/b.parquet'));

  const deleted = await load(pipeline);
  const left = exports.loaded();
  await exports.write('../disk/b.parquet', 'SELECT 2 AS id FROM range(3)');
  const back = await load(pipeline);

  assert.deepEqual(deleted, { count: 0, deleted: 3, failures: [] });
  assert.deepEqual(left, { 'a.parquet': [1] });
  assert.deepEqual(back, { count: 3, deleted: 0, failures: [] });
  assert.deepEqual(exports.loaded(), {
    'a.parquet': [1],
    'train/b.parquet': [2, 2, 2],
  });
});

// Breaks when only the last STATE of a pass names the folders: the rows that a
// stopped pass committed are then deleted with an empty folder. Breaks also when
// a file that nobody wrote again is not called damaged.
test('a first load that stops after it committed some rows knows their folder', async (t) => {
  await using exports = await exported();
  await exports.write(
    '../disk/a.parquet',
    'SELECT range AS id FROM range(10000)',
  );
  await symlink('../disk', exports.at('train'));
  await exports.write('z.parquet', 'SELECT range AS id FROM range(1000)');
  const whole = await readFile(exports.at('z.parquet'));
  await exports.spoil('z.parquet');
  const pipeline = exports.pipeline();

  const stopped = await firstPass(pipeline, t.signal);
  await writeFile(exports.at('z.parquet'), whole);
  await rm(exports.beside('disk'), { recursive: true });
  await mkdir(exports.beside('disk'));
  const replaced = await firstPass(pipeline, t.signal);

  assert.equal(stopped.count, 10_000);
  assert.ok(stopped.failures[0]?.error instanceof DamagedParquetError);
  assert.equal(stopped.failures[0].failureType, 'config');
  assert.equal(replaced.deleted, 0);
  assert.ok(
    replaced.failures[0]?.error instanceof ParquetFolderUnavailableError,
  );
  assert.deepEqual(exports.loaded(), {
    'train/a.parquet': Array.from({ length: 10_000 }, (_, id) => id),
  });
});

const readsAll = process.getuid?.() === 0 && 'root reads every file and folder';

// Breaks when a folder that the system refuses reads as one with no files.
test(
  'a folder below that this process may not read fails by name and deletes nothing',
  { skip: readsAll },
  async (t) => {
    await using exports = await exported();
    await exports.write('a.parquet', 'SELECT 1 AS id');
    await exports.write('private/b.parquet', 'SELECT 2 AS id');
    const pipeline = exports.pipeline();
    await load(pipeline);
    await chmod(exports.at('private'), 0);

    try {
      const { count, deleted, failures } = await firstPass(pipeline, t.signal);

      assert.deepEqual([count, deleted], [0, 0]);
      const error = failures[0]?.error;
      assert.ok(error instanceof ParquetFolderUnavailableError);
      assert.match(error.message, /private/);
      assert.deepEqual(exports.loaded(), {
        'a.parquet': [1],
        'private/b.parquet': [2],
      });
    } finally {
      await chmod(exports.at('private'), 0o700);
    }
  },
);

// Breaks when a refused file is a failure of the system: no host then tells the
// user to let the process read it, and a watch tries again without an end.
test(
  'a file that this process may not read fails by name as a failure of the configuration, and keeps the rows',
  { skip: readsAll },
  async (t) => {
    await using exports = await exported();
    await exports.write('a.parquet', 'SELECT 1 AS id');
    await exports.write('b.parquet', 'SELECT 2 AS id');
    const pipeline = exports.pipeline();
    await load(pipeline);
    await chmod(exports.at('b.parquet'), 0);

    const { count, deleted, failures } = await firstPass(pipeline, t.signal);

    assert.deepEqual([count, deleted], [0, 0]);
    const [failure] = failures;
    assert.ok(Error.isError(failure?.error));
    assert.ok(isErrno(failure.error, 'EACCES'));
    assert.match(failure.error.message, /b\.parquet/);
    assert.equal(failure.failureType, 'config');
    assert.deepEqual(exports.loaded(), { 'a.parquet': [1], 'b.parquet': [2] });
  },
);

// Breaks when a glob that can leave files out is taken: the rows of the files
// that it misses would be deleted.
void test.each(
  [
    ['a brace with no end', '{orders,events'],
    ['a part that goes up', '../orders/*.parquet'],
  ] as const,
  ([name, glob]) =>
    test(`a glob with ${name} is refused by name before anything is read`, () => {
      assert.throws(
        () =>
          new ParquetFilesSource({
            name: 'shop',
            root: '/data',
            streams: { orders: { globs: [glob] } },
          }),
        (error) =>
          error instanceof TypeError &&
          error.message.includes(JSON.stringify(glob)),
      );
    }),
);

// What makes a whole Parquet file one that no run may take for an empty one.
const unreadable: [
  string,
  (path: string) => Promise<void>,
  abstract new (...args: never[]) => Error,
][] = [
  [
    'is still being written',
    async (path) => {
      const { length } = await readFile(path);
      await truncate(path, length - 8);
    },
    UnfinishedParquetError,
  ],
  ['is cut short', async (path) => truncate(path, 20), UnfinishedParquetError],
  [
    'has no byte yet',
    async (path) => truncate(path, 0),
    UnfinishedParquetError,
  ],
  [
    'is encrypted',
    async (path) => writeFile(path, `PARE${'x'.repeat(20)}PARE`),
    EncryptedParquetError,
  ],
  [
    'is no Parquet file',
    async (path) => writeFile(path, 'id\n1\n'),
    NotParquetError,
  ],
];

// Breaks when a file that cannot be read gives no rows and no error.
void test.each(unreadable, ([name, spoil, type]) =>
  test(`a file that ${name} fails by name and keeps the rows`, async (t) => {
    await using exports = await exported();
    await exports.write('a.parquet', 'SELECT 1 AS id');
    await exports.write('b.parquet', 'SELECT 2 AS id');
    await load(exports.pipeline());
    await spoil(exports.at('b.parquet'));

    const { count, deleted, failures } = await firstPass(
      exports.pipeline(),
      t.signal,
    );

    assert.deepEqual([count, deleted], [0, 0]);
    const [failure] = failures;
    assert.ok(failure?.error instanceof type);
    assert.match(failure.error.message, /b\.parquet/);
    assert.equal(
      failure.failureType,
      type === UnfinishedParquetError ? 'transient' : 'config',
    );
    assert.deepEqual(exports.loaded(), { 'a.parquet': [1], 'b.parquet': [2] });
  }),
);

// Breaks when a file that its writer rewrites in place under a pass is called
// damaged: the user is then told to repair a good file, and nothing tries again.
test('a file that is written again while a pass reads it fails as one that the next pass loads', async (t) => {
  await using exports = await exported();
  await exports.write(
    'a.parquet',
    'SELECT range AS id FROM range(20000)',
    ', ROW_GROUP_SIZE 2048',
  );
  await exports.write('../new.parquet', 'SELECT 7 AS id');
  const rewritten = await readFile(exports.beside('new.parquet'));
  const pipeline = exports.pipeline();
  // The first commit comes before the read of the last row groups. The channel
  // carries the passes of the other tests too.
  const rewrite = (message: unknown) => {
    if (
      message instanceof CopyProgress &&
      message.connection === pipeline.connections[0] &&
      message.committed.count > 0
    )
      writeFileSync(exports.at('a.parquet'), rewritten);
  };

  passChannels.progress.subscribe(rewrite);
  const { failures } = await firstPass(pipeline, t.signal).finally(() =>
    passChannels.progress.unsubscribe(rewrite),
  );
  const next = await load(pipeline);

  const [failure] = failures;
  assert.ok(failure?.error instanceof ParquetFilesChangedError);
  assert.match(failure.error.message, /"a\.parquet" was written again/);
  assert.ok(failure.error.cause instanceof DamagedParquetError);
  assert.equal(failure.failureType, 'transient');
  assert.deepEqual(next.failures, []);
  assert.deepEqual(exports.loaded(), { 'a.parquet': [7] });
});

// Breaks when a damaged file that nobody writes again counts as one that the next
// pass loads: a run then tries it again for minutes, and no host tells the user.
test('a file with damaged pages that nobody writes again fails its first pass as a failure of the configuration', async (t) => {
  await using exports = await exported();
  await exports.write('a.parquet', 'SELECT 1 AS id');
  await exports.spoil('a.parquet');

  const { count, failures } = await firstPass(exports.pipeline(), t.signal);

  assert.equal(count, 0);
  const [failure] = failures;
  assert.ok(failure?.error instanceof DamagedParquetError);
  assert.equal(failure.failureType, 'config');
});

// Breaks when a full refresh replaces the rows with those of a part of the files.
test('a full refresh replaces every row, and one with a damaged file keeps the last complete load', async (t) => {
  await using exports = await exported();
  await exports.write('a.parquet', 'SELECT 1 AS id');
  await exports.write('b.parquet', 'SELECT range AS id FROM range(1000)');
  const pipeline = exports.pipeline({ modes: fullRefresh });
  const first = await load(pipeline);
  await exports.write('a.parquet', 'SELECT 2 AS id');
  await exports.spoil('b.parquet');

  const damaged = await firstPass(pipeline, t.signal);
  const kept = exports.rows(
    `SELECT "id" FROM "orders" WHERE "file" = 'a.parquet'`,
  );
  await rm(exports.at('b.parquet'));
  const again = await load(pipeline);

  assert.deepEqual(first, { count: 1001, deleted: 0, failures: [] });
  assert.ok(damaged.failures[0]?.error instanceof DamagedParquetError);
  assert.deepEqual(kept, [{ id: 1 }]);
  assert.deepEqual(again.failures, []);
  assert.deepEqual(exports.loaded(), { 'a.parquet': [2] });
});

// Breaks when two types that share no exact one are cast, or when the error
// leaves out a file.
test('two files that disagree on a type fail with the names of both, and the rows stay', async (t) => {
  await using exports = await exported();
  await exports.write('a.parquet', 'SELECT 1::BIGINT AS price');
  const pipeline = exports.pipeline();
  await load(pipeline);
  await exports.write('b.parquet', 'SELECT 1.6::DOUBLE AS price');

  const { count, deleted, failures } = await firstPass(pipeline, t.signal);

  assert.deepEqual([count, deleted], [0, 0]);
  const [failure] = failures;
  assert.ok(failure?.error instanceof ParquetColumnConflictError);
  assert.match(failure.error.message, /"price".*"a\.parquet".*"b\.parquet"/);
  assert.equal(failure.failureType, 'config');
  assert.deepEqual(exports.rows('SELECT "price" FROM "orders"'), [
    { price: 1 },
  ]);
});

// Breaks when the columns come from the first file only, or when a file that
// does not have a column is read again because another one brought it: no read
// of the rows of a.parquet can succeed by then.
test('a column that only one file has is null in the rows of the others', async (t) => {
  await using exports = await exported();
  await exports.write('a.parquet', 'SELECT 1 AS id');
  await utimes(exports.at('a.parquet'), 1, 1);
  const pipeline = exports.pipeline();
  await load(pipeline);
  await exports.spoil('a.parquet');
  await utimes(exports.at('a.parquet'), 1, 1);
  await exports.write('b.parquet', `SELECT 2 AS id, 'new' AS note`);

  const result = await load(pipeline);
  const rows = exports.rows('SELECT "id", "note" FROM "orders" ORDER BY "id"');
  await utimes(exports.at('a.parquet'), 2, 2);
  const read = await firstPass(pipeline, t.signal);

  assert.deepEqual(result, { count: 1, deleted: 0, failures: [] });
  assert.deepEqual(rows, [
    { id: 1, note: null },
    { id: 2, note: 'new' },
  ]);
  assert.ok(read.failures[0]?.error instanceof DamagedParquetError);
});

// Breaks when the file that did not change keeps its old spelling. SQLite stores
// a decimal of any scale in the same column, so it does not reload the table:
// only the types in the fingerprint read a.parquet again.
test('a decimal that another file widens has the wider spelling in every row', async () => {
  await using exports = await exported();
  await exports.write('a.parquet', 'SELECT 1.5::DECIMAL(4,1) AS price');
  const pipeline = exports.pipeline();
  await load(pipeline);
  await exports.write('b.parquet', 'SELECT 2.25::DECIMAL(6,2) AS price');

  const result = await load(pipeline);

  assert.deepEqual(result, { count: 2, deleted: 0, failures: [] });
  assert.deepEqual(
    exports.rows('SELECT "price" FROM "orders" ORDER BY "file"'),
    [{ price: '1.50' }, { price: '2.25' }],
  );
});

// Breaks when the names of the partition folders are dropped, are given a type
// by a guess, or lose their null.
test('the folders of a partitioned set are columns of text', async () => {
  await using exports = await exported();
  await exports.write('year=2024/month=01/a.parquet', 'SELECT 1 AS id');
  await exports.write(
    'year=2025/month=__HIVE_DEFAULT_PARTITION__/a.parquet',
    'SELECT 2 AS id',
  );

  const result = await load(exports.pipeline());

  assert.deepEqual(result, { count: 2, deleted: 0, failures: [] });
  await using database = await new DuckDB().database();
  const answer = await database.connection.runAndReadAll(
    `SELECT id, "year", "month" FROM read_parquet('${exports.at('**/*.parquet')}', hive_partitioning = true, hive_types_autocast = false) ORDER BY id`,
  );
  const rows = exports.rows(
    'SELECT "id", "year", "month" FROM "orders" ORDER BY "id"',
  );
  assert.deepEqual(
    rows.map(({ id, year, month }) => [id, year, month]),
    answer.getRows(),
  );
  assert.deepEqual(rows, [
    { id: 1, year: '2024', month: '01' },
    { id: 2, year: '2025', month: null },
  ]);
});

// Breaks when a user cannot tell from the error which globs to look at.
test('a stream with no file fails by its name, its folder and its globs', async (t) => {
  await using exports = await exported();

  const { failures } = await firstPass(exports.pipeline(), t.signal);

  const [failure] = failures;
  assert.ok(failure?.error instanceof ParquetFolderUnavailableError);
  assert.equal(
    failure.error.message,
    `The folder of Parquet files at "${exports.root}" is unavailable: no file in it matched the globs ["**/*.parquet"] of the stream "orders". Check the globs, and that the disk of the folder is mounted`,
  );
  assert.equal(failure.failureType, 'config');
});

// Breaks when a host that compares the root of an error with that of another one
// gets the spelling of the options for this error only.
test('a stream with no file fails by the resolved path of its folder', async (t) => {
  await using exports = await exported();

  const { failures } = await firstPass(
    exports.pipeline({ root: `${exports.root}/` }),
    t.signal,
  );

  const error = failures[0]?.error;
  assert.ok(error instanceof ParquetFolderUnavailableError);
  assert.equal(error.root, exports.root);
  assert.match(error.message, /matched the globs/);
});

// Breaks when options that no compiler checked fail as a defect of the source, or
// take a text for a list of its characters.
void test.each(
  [
    [
      'globs that are a text',
      '{"name":"shop","root":"/exports","streams":{"orders":{"globs":"*.parquet"}}}',
      'The globs of the stream "orders" are "*.parquet", and have to be a list of one or more strings, such as ["*.parquet"]',
    ],
    [
      'globs that are not given',
      '{"name":"shop","root":"/exports","streams":{"orders":{}}}',
      'The globs of the stream "orders" are undefined, and have to be a list of one or more strings, such as ["*.parquet"]',
    ],
    [
      'an empty list of globs',
      '{"name":"shop","root":"/exports","streams":{"items":{"globs":["*"]},"orders":{"globs":[]}}}',
      'The globs of the stream "orders" are [], and have to be a list of one or more strings, such as ["*.parquet"]',
    ],
    [
      'a glob that is a number',
      '{"name":"shop","root":"/exports","streams":{"orders":{"globs":["*",1]}}}',
      'The globs of the stream "orders" are ["*",1], and have to be a list of one or more strings, such as ["*.parquet"]',
    ],
    [
      'a root that is a list',
      '{"name":"shop","root":["/exports"],"streams":{"orders":{"globs":["*"]}}}',
      'The root of the source "shop" is ["/exports"], and has to be the absolute path of a folder, as a string',
    ],
  ] as const,
  ([name, options, message]) =>
    test(`${name} from a file of JSON is refused by name`, () => {
      assert.throws(
        () => Reflect.construct(ParquetFilesSource, [JSON.parse(options)]),
        { name: 'TypeError', message },
      );
    }),
);

// Breaks when a column or a folder with the name of another field is refused, is
// lost, or takes the value of that field, and when it takes the name of a column
// that the files have.
void test.each<[string, string, string, Record<string, unknown>]>(
  [
    [
      'a column with the name of a partition folder',
      'year=2024/a.parquet',
      'SELECT 1999 AS "year"',
      { year: '2024', year_1: 1999 },
    ],
    [
      'a column with the name of a field of the key',
      'a.parquet',
      'SELECT 7 AS "row", 8 AS "row_1"',
      { row: 0, row_1: 8, row_2: 7 },
    ],
    [
      'a partition folder with the name of a field of the key',
      'file=x/a.parquet',
      'SELECT 7 AS "id"',
      { file: 'file=x/a.parquet', file_1: 'x', id: 7 },
    ],
    [
      'a column and a partition folder with the name of a field of the key',
      'file=x/a.parquet',
      'SELECT 7 AS "file"',
      { file: 'file=x/a.parquet', file_1: 'x', file_2: 7 },
    ],
  ],
  ([name, file, query, row]) =>
    test(`${name} loads under the next free name`, async () => {
      await using exports = await exported();
      await exports.write(file, query);

      const result = await load(exports.pipeline());

      assert.deepEqual(result, { count: 1, deleted: 0, failures: [] });
      const columns = Object.keys(row).map((column) => `"${column}"`);
      assert.deepEqual(exports.rows(`SELECT ${columns.join()} FROM "orders"`), [
        row,
      ]);
    }),
);

// Breaks when the fingerprint of a file has no names of its fields: the rows of
// a.parquet then keep their value in the column that b.parquet brings.
test('a new file that has the free name of a column moves that column in every row', async () => {
  await using exports = await exported();
  await exports.write('a.parquet', 'SELECT 7 AS "row"');
  const pipeline = exports.pipeline();
  await load(pipeline);
  await exports.write('b.parquet', 'SELECT 8 AS "row_1"');

  const result = await load(pipeline);

  assert.deepEqual(result, { count: 2, deleted: 0, failures: [] });
  assert.deepEqual(
    exports.rows(
      'SELECT "file", "row_1", "row_2" FROM "orders" ORDER BY "file"',
    ),
    [
      { file: 'a.parquet', row_1: null, row_2: 7 },
      { file: 'b.parquet', row_1: 8, row_2: null },
    ],
  );
});

const minute = 60_000;

// A clock that moves only from one check of a watch to the next, once the check
// before it ended. A read of the file system takes real time, so a clock that
// moved meanwhile would end it with a timeout.
//
// It depends on how the watch of elt uses its clock: each wait between two
// checks is one timer of exactly the interval of the source, a minute, and no
// other timer is so long. A wait that is another one is an error here at the
// limit of the test.
class MinuteClock {
  readonly clock = createClock();
  // The waits between two checks that the watch began.
  #waits = 0;
  #minutes = 0;

  constructor() {
    const { setTimeout } = this.clock;
    this.clock.setTimeout = Object.assign(
      (...[callback, delay, ...values]: Parameters<typeof setTimeout>) => {
        // The limit of a check is also a minute, and runs in shorter parts.
        if (delay === minute) this.#waits += 1;
        return setTimeout(callback, delay, ...values);
      },
      setTimeout,
    );
  }

  // Returns once the check that the minute starts ended.
  async pass(signal: AbortSignal): Promise<void> {
    await this.#checked(signal);
    await this.clock.tickAsync(minute);
    this.#minutes += 1;
    await this.#checked(signal);
  }

  async #checked(signal: AbortSignal): Promise<void> {
    await waitFor(
      () =>
        assert.ok(
          this.#waits > this.#minutes,
          'the watch began no wait of a minute',
        ),
      { signal, interval: 1 },
    );
  }
}

// A watch of the exports, whose minutes the test starts.
class Watch implements AsyncDisposable {
  readonly #minutes = new MinuteClock();
  readonly #stop = new AbortController();
  readonly #signal: AbortSignal;
  readonly #passes: ReturnType<Pipeline<SQLiteTable>['watch']>;

  constructor(
    exports: Exports,
    signal: AbortSignal,
    modes: typeof incremental | typeof fullRefresh = incremental,
  ) {
    this.#signal = signal;
    this.#passes = exports
      .pipeline({ clock: this.#minutes.clock, modes })
      .watch({ signal: AbortSignal.any([this.#stop.signal, signal]) });
  }

  async [Symbol.asyncDispose](): Promise<void> {
    this.#stop.abort();
    await this.#passes.return(undefined);
  }

  async first() {
    return outcomeIn(await this.#passes.next());
  }

  // The next pass, which the change starts. A minute with no change comes before
  // it, and a pass that this minute starts is the next one.
  async after(change: () => Promise<void>) {
    const next = this.#passes.next();
    await this.#minutes.pass(this.#signal);
    await change();
    await this.#minutes.pass(this.#signal);
    return outcomeIn(await next);
  }
}

// Breaks when the signal misses a file that is added, rewritten or removed, and
// when it fires with no change: the pass of that shows as one that wrote
// nothing.
test('a watch loads a file that is added, rewritten or removed, and starts no pass in a minute with no change', async (t) => {
  await using exports = await exported();
  await exports.write('a.parquet', 'SELECT 1 AS id');
  await using watch = new Watch(exports, t.signal);

  const passes = [
    await watch.first(),
    await watch.after(() =>
      exports.write('b.parquet', 'SELECT 1 AS id FROM range(3)'),
    ),
    await watch.after(() =>
      exports.write('b.parquet', 'SELECT 2 AS id FROM range(2)'),
    ),
  ];
  const rewritten = exports.loaded();
  passes.push(await watch.after(() => rm(exports.at('b.parquet'))));

  assert.deepEqual(
    passes.map(({ count, deleted, failures }) => [
      count,
      deleted,
      failures.length,
    ]),
    [
      [1, 0, 0],
      [3, 0, 0],
      [2, 1, 0],
      [0, 2, 0],
    ],
  );
  assert.deepEqual(rewritten, { 'a.parquet': [1], 'b.parquet': [2, 2] });
  assert.deepEqual(exports.loaded(), { 'a.parquet': [1] });
});

// Breaks when a watch drops a column that its discovery did not see, with no
// error, or when a pass that cannot read each file deletes the rows of a file
// that went away.
test('a file with a new column fails a watch by name and deletes nothing, and a new run loads it', async (t) => {
  await using exports = await exported();
  await exports.write('a.parquet', 'SELECT 1 AS id');
  await exports.write('gone.parquet', 'SELECT 9 AS id');
  {
    await using watch = new Watch(exports, t.signal);
    await watch.first();

    const { count, deleted, failures } = await watch.after(async () => {
      await rm(exports.at('gone.parquet'));
      await exports.write('b.parquet', `SELECT 2 AS id, 'new' AS note`);
    });

    assert.deepEqual([count, deleted], [0, 0]);
    const [failure] = failures;
    assert.ok(failure?.error instanceof ParquetFilesChangedError);
    assert.match(failure.error.message, /"b\.parquet"/);
    assert.equal(failure.failureType, 'transient');
    assert.deepEqual(exports.loaded(), {
      'a.parquet': [1],
      'gone.parquet': [9],
    });
  }

  const again = await load(exports.pipeline());

  assert.deepEqual(again, { count: 1, deleted: 1, failures: [] });
});

// Breaks when an empty folder in the place of the root, such as the mount point
// of a disk that is not mounted, is a folder whose files were deleted. A run
// fails at its discovery, and a watch discovers only as it starts.
void test.each(
  [
    ['a folder with a file of its own', 'a.parquet', incremental],
    ['a folder of links only', 'train/a.parquet', incremental],
    ['a folder that is read whole each time', 'a.parquet', fullRefresh],
  ] as const,
  ([name, file, modes]) =>
    test(`an empty folder in the place of ${name} fails a watch by name and keeps the rows`, async (t) => {
      await using exports = await exported();
      await mkdir(exports.beside('disk'));
      await symlink('../disk', exports.at('train'));
      await exports.write(file, 'SELECT range AS id FROM range(3)');
      await using watch = new Watch(exports, t.signal, modes);
      await watch.first();

      const { count, deleted, failures } = await watch.after(async () => {
        await rename(exports.root, exports.beside('away'));
        await mkdir(exports.root);
      });

      assert.deepEqual([count, deleted], [0, 0]);
      const [failure] = failures;
      assert.ok(failure?.error instanceof ParquetFolderUnavailableError);
      assert.equal(failure.failureType, 'config');
      assert.deepEqual(exports.loaded(), { [file]: [0, 1, 2] });
    }),
);

// Breaks when a folder that is away ends the change signal of the watch: the
// folder then comes back, and nothing loads any more.
test('a watch after an outage of its folder loads again', async (t) => {
  await using exports = await exported();
  await exports.write('a.parquet', 'SELECT 1 AS id');
  await using watch = new Watch(exports, t.signal);
  await watch.first();

  const away = await watch.after(() =>
    rename(exports.root, exports.beside('away')),
  );
  const back = await watch.after(async () => {
    await exports.write('../away/b.parquet', 'SELECT 2 AS id');
    await rename(exports.beside('away'), exports.root);
  });
  const later = await watch.after(() =>
    exports.write('c.parquet', 'SELECT 3 AS id'),
  );

  assert.deepEqual([away.count, away.deleted], [0, 0]);
  assert.ok(away.failures[0]?.error instanceof ParquetFolderUnavailableError);
  assert.deepEqual([back.count, back.deleted, back.failures], [1, 0, []]);
  assert.deepEqual([later.count, later.deleted, later.failures], [1, 0, []]);
  assert.deepEqual(exports.loaded(), {
    'a.parquet': [1],
    'b.parquet': [2],
    'c.parquet': [3],
  });
});

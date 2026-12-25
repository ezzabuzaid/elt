# Recipe: Copy a folder of Parquet files into SQLite and load only what changed

**Use case.** Another program, such as the export of a shop, writes a folder of Parquet files, one file for each month. You want the rows in one SQLite file, and you want to run the copy again after each export. Some files then stay the same, some are written again, and some are gone. A program that adds every row again gives duplicates. A program that loads only new files misses a corrected month, and it keeps the rows of a deleted one.

**What you need.** The absolute path of the folder, and the globs that match its files. Install these packages:

```sh
npm install @eltjs/source-parquet-files @eltjs/elt @eltjs/elt-sqlite @zukhruf/async @zukhruf/sqlite-open hyparquet-writer
```

The program uses `hyparquet-writer` only to make the example files. You do not need it to load your own folder.

## The steps

1. Make a `ParquetFilesSource`. Give it a `name`, the absolute path of the folder in `root`, and the globs of each stream in `streams`.
2. Make a `SQLiteDestination`, and apply the `warehouse` declaration to its file.
3. Declare a `Copy` of the stream with an `id`, the sync mode `incremental` and the destination sync mode `append_dedup`. The checkpoint of this copy is what lets the next run find the changes.
4. Run the pipeline after each export. Read `count` and `deleted` in the result of each run.

## The program

The program makes a folder with three Parquet files, and runs the same pipeline three times: for the first load, with no change, and after one file is written again and one is deleted. After each run it prints the counts from the result of the run, and the rows that SQLite has.

```ts title="load-parquet-folder.ts"
import { mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { SemaphoreSlim } from '@zukhruf/async';
import { open } from '@zukhruf/sqlite-open';
import { parquetWriteBuffer } from 'hyparquet-writer';

import { Connection, Copy, Pipeline } from '@eltjs/elt';
import {
  SQLiteDestination,
  SQLiteSyncHistory,
  warehouse,
} from '@eltjs/elt-sqlite';
import { ParquetFilesSource } from '@eltjs/source-parquet-files/parquet-files-source';

const scratch = await mkdtemp(join(tmpdir(), 'load-parquet-folder-'));
const root = join(scratch, 'exports');

// The shop writes one file for each month.
async function exportMonth(file: string, ids: number[], totals: number[]) {
  const bytes = parquetWriteBuffer({
    columnData: [
      { name: 'id', type: 'INT32', data: ids, nullable: false },
      { name: 'total', type: 'DOUBLE', data: totals, nullable: false },
    ],
  });
  await writeFile(join(root, file), new Uint8Array(bytes));
}

try {
  await mkdir(root);
  await exportMonth('2026-01.parquet', [1, 2], [12.5, 40]);
  await exportMonth('2026-02.parquet', [3, 4, 5], [8.25, 19.9, 3]);
  await exportMonth('2026-03.parquet', [6], [27]);

  const source = new ParquetFilesSource({
    name: 'shop',
    root,
    streams: { orders: { globs: ['*.parquet'] } },
  });
  const sqlite = new SQLiteDestination({ path: join(scratch, 'shop.sqlite') });
  // The host applies the warehouse declaration before the first run.
  {
    using database = open(sqlite.path);
    warehouse.apply(database, { rows: 'keep' });
  }
  const pipeline = new Pipeline({
    history: new SQLiteSyncHistory(),
    clock: globalThis,
    admission: new SemaphoreSlim(1),
    connections: [
      new Connection({
        name: 'shop',
        source,
        destination: sqlite,
        steps: [
          new Copy({ name: 'orders' }, sqlite.table('orders'), {
            id: 'orders',
            syncMode: 'incremental',
            destinationSyncMode: 'append_dedup',
          }),
        ],
      }),
    ],
  });

  const load = async (title: string) => {
    console.log(title);
    for (const { count, deleted } of await pipeline.run())
      console.log({ written: count, deleted });
    using database = open(sqlite.path, { readOnly: true });
    console.table(
      database
        .prepare(
          'SELECT "file", "row", id, total FROM orders ORDER BY "file", "row"',
        )
        .all(),
    );
  };

  await load('Run 1: three new files');
  await load('Run 2: no change');

  // The total of order 4 is corrected, and order 7 is new.
  await exportMonth('2026-02.parquet', [3, 4, 5, 7], [8.25, 21.5, 3, 14]);
  await rm(join(root, '2026-01.parquet'));
  await load('Run 3: February is written again, and January is deleted');
} finally {
  await rm(scratch, { recursive: true });
}
```

Output:

```
Run 1: three new files
{ written: 6, deleted: 0 }
┌─────────┬───────────────────┬─────┬────┬───────┐
│ (index) │ file              │ row │ id │ total │
├─────────┼───────────────────┼─────┼────┼───────┤
│ 0       │ '2026-01.parquet' │ 0   │ 1  │ 12.5  │
│ 1       │ '2026-01.parquet' │ 1   │ 2  │ 40    │
│ 2       │ '2026-02.parquet' │ 0   │ 3  │ 8.25  │
│ 3       │ '2026-02.parquet' │ 1   │ 4  │ 19.9  │
│ 4       │ '2026-02.parquet' │ 2   │ 5  │ 3     │
│ 5       │ '2026-03.parquet' │ 0   │ 6  │ 27    │
└─────────┴───────────────────┴─────┴────┴───────┘
Run 2: no change
{ written: 0, deleted: 0 }
┌─────────┬───────────────────┬─────┬────┬───────┐
│ (index) │ file              │ row │ id │ total │
├─────────┼───────────────────┼─────┼────┼───────┤
│ 0       │ '2026-01.parquet' │ 0   │ 1  │ 12.5  │
│ 1       │ '2026-01.parquet' │ 1   │ 2  │ 40    │
│ 2       │ '2026-02.parquet' │ 0   │ 3  │ 8.25  │
│ 3       │ '2026-02.parquet' │ 1   │ 4  │ 19.9  │
│ 4       │ '2026-02.parquet' │ 2   │ 5  │ 3     │
│ 5       │ '2026-03.parquet' │ 0   │ 6  │ 27    │
└─────────┴───────────────────┴─────┴────┴───────┘
Run 3: February is written again, and January is deleted
{ written: 2, deleted: 2 }
┌─────────┬───────────────────┬─────┬────┬───────┐
│ (index) │ file              │ row │ id │ total │
├─────────┼───────────────────┼─────┼────┼───────┤
│ 0       │ '2026-02.parquet' │ 0   │ 3  │ 8.25  │
│ 1       │ '2026-02.parquet' │ 1   │ 4  │ 21.5  │
│ 2       │ '2026-02.parquet' │ 2   │ 5  │ 3     │
│ 3       │ '2026-02.parquet' │ 3   │ 7  │ 14    │
│ 4       │ '2026-03.parquet' │ 0   │ 6  │ 27    │
└─────────┴───────────────────┴─────┴────┴───────┘
```

## What the output shows

- **Run 1 loads each row of each file.** The columns `file` and `row` are the key of a row: the path of its file below the root, and its place in that file, from 0.
- **Run 2 writes nothing.** No file changed, so no row is written and none is deleted.
- **Run 3 writes two rows, not the four rows of the new file.** The source reads the rows of `2026-02.parquet` again, and compares each one with the snapshot in the checkpoint. Only the corrected order 4 and the new order 7 are different.
- **Run 3 deletes the two rows of `2026-01.parquet`,** because that file is not in the folder any more.
- **Run 3 does not read the rows of `2026-03.parquet`.** Its [row fingerprint](../../CONTEXT.md) is the same. The output cannot show this, but the test "a rewritten file is read alone" in [parquet-files-source.test.ts](../../src/parquet-files-source.test.ts) does: it damages the rows of the file that did not change, and the run still succeeds.

## Things to know

- **Keep at least one file in the folder.** A run that finds no file for a stream fails with a `ParquetFolderUnavailableError`, and the rows stay. An empty folder can be a disk that is not mounted. So a run never deletes the rows of the last file (#10391).
- **The folder must hold the full current set of files.** A program that moves each file away after the load makes the next run delete its rows.
- **A row that moves inside its file is written again.** The key is the place, not the `id` of the order. When a rewrite puts a new row first, each row after it gets another place. A renamed file loses its old rows and gets new ones.
- **Each run reads the footer of every file.** The footer, the size, the modification time and the partition values make the fingerprint that the SDK gives a file. The partition values come from the `key=value` folders in the path of the file, and are in the fingerprint with the keys sorted. This example has no such folders. A rewrite that keeps all four parts is not found, even when a value in a row is another. See the [glossary of sdk-parquet-files](../../../../../sdks/parquet/files/CONTEXT.md).
- **Keep the `name` of the source, the `name` of the connection and the `id` of the copy.** The checkpoint belongs to them, not to the path of the folder. A folder that moves keeps its rows and its checkpoint when you give the new path in `root`.
- **A file that is still being written is a transient failure.** The run tries again by itself, until 5 failures in a row ([ADR 0043 of elt](../../../../../elt/docs/adr/0043-a-transient-failure-is-retried-by-run-and-by-a-watch-and-a-system-failure-fails-at-once.md)), and loads the file when a later try finds it whole. What a reader of the table sees until then depends on when the try failed:
  - When the file is not whole at the start of the run, the run writes no row until it finds the file whole. The rows of the last load stay.
  - When the file is written again after the run started to load rows, the try can commit some rows before it fails. The table then has these rows beside rows of the last load, also after a run that failed 5 times. The next try or run that succeeds loads each file as it is then, and deletes the rows that the files no longer have.

The [README](../../README.md) describes the package, and the [glossary](../../CONTEXT.md) gives the meaning of each word.

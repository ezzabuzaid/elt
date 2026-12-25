# @eltjs/source-parquet-files

Another program writes Parquet files into a folder, and you want their rows in a database. This package is the elt source for such a folder. You give each stream a name and its globs, and each row of each file becomes one row of the stream. The files give the fields, so you declare no schema.

An incremental copy loads what changed since the last run. It reads again only the files that changed, and it writes only the rows that differ. **The folder must hold the full current set of files: when a file goes away, its rows are deleted.** When the folder itself is away, the source fails and deletes nothing.

The words in these documents have one meaning each. See the glossary in [CONTEXT.md](./CONTEXT.md).

## Use it

```sh
npm install @eltjs/source-parquet-files @eltjs/elt @eltjs/elt-sqlite @zukhruf/async @zukhruf/sqlite-open
```

The package has ES modules only. Its one entry is `@eltjs/source-parquet-files/parquet-files-source`. The code uses `Temporal`, and this repository runs it on Node.js 26.

The example loads a folder `exports` with two files. This program writes them with [hyparquet-writer](https://www.npmjs.com/package/hyparquet-writer) (`npm install hyparquet-writer`):

```ts title="write-exports.ts"
import { mkdir, writeFile } from 'node:fs/promises';

import { parquetWriteBuffer } from 'hyparquet-writer';

await mkdir('exports', { recursive: true });
await writeFile(
  'exports/orders-2025.parquet',
  new Uint8Array(
    parquetWriteBuffer({
      columnData: [
        { name: 'id', type: 'INT32', data: [1, 2] },
        { name: 'total', type: 'DOUBLE', data: [19.99, 5] },
      ],
    }),
  ),
);
await writeFile(
  'exports/orders-2026.parquet',
  new Uint8Array(
    parquetWriteBuffer({
      columnData: [
        { name: 'id', type: 'INT32', data: [3] },
        { name: 'total', type: 'DOUBLE', data: [42.5] },
        { name: 'city', type: 'STRING', data: ['Amman'] },
      ],
    }),
  ),
);
```

This program loads the folder into a SQLite file and prints the rows:

```ts title="load-exports.ts"
import { resolve } from 'node:path';

import { SemaphoreSlim } from '@zukhruf/async';
import { open } from '@zukhruf/sqlite-open';

import { Connection, Copy, Pipeline } from '@eltjs/elt';
import {
  SQLiteDestination,
  SQLiteSyncHistory,
  warehouse,
} from '@eltjs/elt-sqlite';
import { ParquetFilesSource } from '@eltjs/source-parquet-files/parquet-files-source';

const folder = new ParquetFilesSource({
  name: 'shop',
  root: resolve('exports'),
  streams: { orders: { globs: ['orders-*.parquet'] } },
});
const sqlite = new SQLiteDestination({ path: './shop.sqlite' });
{
  // The tables that elt keeps in the file.
  using database = open(sqlite.path);
  warehouse.apply(database, { rows: 'keep' });
}
const pipeline = new Pipeline({
  history: new SQLiteSyncHistory(),
  clock: globalThis,
  admission: new SemaphoreSlim(1),
  connections: [
    new Connection({
      name: 'exports',
      source: folder,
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

for (const { count, deleted } of await pipeline.run())
  console.log({ count, deleted });

using database = open(sqlite.path, { readOnly: true });
const rows = database
  .prepare('SELECT file, "row", id, total, city FROM orders ORDER BY id')
  .all();
for (const row of rows) console.log({ ...row });
```

Output of the first run:

```
{ count: 3, deleted: 0 }
{
  file: 'orders-2025.parquet',
  row: 0,
  id: 1,
  total: 19.99,
  city: null
}
{ file: 'orders-2025.parquet', row: 1, id: 2, total: 5, city: null }
{
  file: 'orders-2026.parquet',
  row: 0,
  id: 3,
  total: 42.5,
  city: 'Amman'
}
```

- `count` is the number of rows that the run wrote. A second run with the same files prints `{ count: 0, deleted: 0 }`, and then the same rows.
- The host applies `warehouse` before the first load. See [the warehouse](../../../destinations/sqlite/README.md#the-warehouse) of the SQLite destination.
- A `Copy` names its stream as `{ name: 'orders' }`. The name is a key of `streams`.
- Use `incremental` with `append_dedup`. The source also takes `full_refresh`, which reads every file on each run and protects less against [a disk that is away](#know-which-rows-a-run-deletes).

## Choose the folder and the files of each stream

| Option    | Takes                                                                                                                                                                                                |
| --------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `name`    | Your name for the folder. The checkpoints are kept under it, so a folder that moves keeps its rows and loads nothing again ([src/parquet-files-source.test.ts](./src/parquet-files-source.test.ts)). |
| `root`    | The absolute path of the folder.                                                                                                                                                                     |
| `streams` | One key for each stream, with its `globs`: a list of one or more globs. Each glob is relative to `root`. A file is in the stream when one of the globs matches it.                                   |

```ts
new ParquetFilesSource({
  name: 'shop',
  root: '/data/shop',
  streams: {
    orders: { globs: ['orders/**/*.parquet'] },
    customers: { globs: ['customers.parquet', 'archive/customers-*.parquet'] },
  },
});
```

- **A glob only includes.** A glob with a `!` at the start, such as `!full/**`, is refused with a `TypeError`. List the folders that you want. The [glob section of the SDK](../../../sdks/parquet/files/README.md#select-the-files-with-globs) has the forms and the other globs that are refused.
- **Every file that a glob matches must be a Parquet file.** Write `**/*.parquet`, not `**/*`. One `README.md` in the stream fails it.
- **The source follows symbolic links.** Thus a snapshot folder of the Hugging Face cache, whose files are links, works as a `root`. Load it only when its download is complete: while `hf download` runs, or after it stopped early, the folder holds only a part of the files, and the source reads a folder as the full current set, so it deletes the rows of each file that is not there.
- **A stream with no file is an error.** When only one of several globs matches nothing, there is no error. Check a changed glob before you run it: the rows of the files that it now misses are deleted.

## Read the columns

Each stream has these fields, in this order ([src/stream-fields.ts](./src/stream-fields.ts)):

| Field                | Holds                                                                                                           |
| -------------------- | --------------------------------------------------------------------------------------------------------------- |
| `file`               | The path of the file that has the row, relative to `root`, with `/` between the names.                          |
| `row`                | The place of the row in its file, from 0.                                                                       |
| each merged column   | The value in the file. It is null in the rows of a file that does not have the column.                          |
| each partition field | The text after `year=` for a folder such as `year=2024`. It is always text or null, so `month=01` gives `'01'`. |

`file` and `row` are the primary key, because a Parquet file enforces no key of its own. `row` says where a row is, and not which record it is.

The source reads the footer of every file, and unites the columns by name. The SDK has the rules for [types that differ](../../../sdks/parquet/files/README.md#unite-the-columns-of-all-files) and for [folder names](../../../sdks/parquet/files/README.md#read-the-values-in-the-folder-names).

The Parquet type decides the field ([src/declared-member.ts](./src/declared-member.ts)). The [SQLite destination](../../../destinations/sqlite/README.md#columns) says which column each field gives:

| Parquet type                     | Field of the stream                                                                                                         |
| -------------------------------- | --------------------------------------------------------------------------------------------------------------------------- |
| boolean                          | `boolean`                                                                                                                   |
| integer of up to 32 bits         | `integer`                                                                                                                   |
| INT64                            | `string` with the format `int64`, so no digit is lost                                                                       |
| UINT64                           | `string` with the format `decimal`, of 20 digits                                                                            |
| FLOAT16, FLOAT, DOUBLE           | `number`                                                                                                                    |
| DECIMAL                          | `string` with the format `decimal`, with the precision and the scale of the merged column                                   |
| DATE                             | `string` with the format `date`                                                                                             |
| TIME                             | `string` with the format `time-local`. For a TIME in UTC, only the description of the field says that it is in UTC (#10102) |
| TIMESTAMP in UTC                 | `string` with the format `date-time`, with 3, 6 or 9 digits after the second                                                |
| TIMESTAMP with no zone           | `string` with the format `date-time-local`, with 3, 6 or 9 digits after the second                                          |
| INT96                            | `string` with the format `date-time-local`, with 9 digits after the second. The file does not say a zone                    |
| STRING, ENUM, UUID               | `string`                                                                                                                    |
| bytes, BSON, GEOMETRY, GEOGRAPHY | `string` in base64. SQLite stores such a column as the bytes                                                                |
| LIST                             | `array`                                                                                                                     |
| group                            | `object` with its fields                                                                                                    |
| MAP                              | `array` of objects `{ key, value }`, in the order of the file. A key can be of any type, and a key that repeats stays       |
| JSON                             | `object`. Only a JSON object loads                                                                                          |
| VARIANT                          | `object` with the raw parts: `metadata`, `value`, and `typed_value` when the file is shredded                               |
| INTERVAL                         | `object` with `months`, `days` and `milliseconds`                                                                           |
| a column with no type            | `string` that is always null                                                                                                |

A type with an annotation that the codec does not know loads as the type that the file stores.

The source never rounds an unstorable value and never makes it null. It fails the copy with an `UnstorableParquetValueError` ([src/values.test.ts](./src/values.test.ts)). These values are unstorable, also inside a list, a map or a group:

- `NaN`, an infinity or `-0` (#10101)
- a date or a timestamp outside the years 0000 to 9999
- a time of day of 24:00 or later, or before 00:00
- a decimal with more digits than its column declares
- JSON that is not an object (#10389)
- a JSON object that has one name two times, a number that 64 bits round, a lone surrogate, or more than 1,000 levels

## Load only what changed

This section is about an incremental copy. On each run, the source lists the files and reads the footer of each one. Then it compares the row fingerprint of each file with the one of the last run. It compares for equality, not for a later time ([src/parquet-files-source.test.ts](./src/parquet-files-source.test.ts)):

| Change                                                 | What the run does                                                                                |
| ------------------------------------------------------ | ------------------------------------------------------------------------------------------------ |
| No change                                              | Reads no rows of a file and writes nothing.                                                      |
| A new file, also with an old modification time         | Loads its rows.                                                                                  |
| A file with only another modification time             | Reads the whole file and writes nothing.                                                         |
| A rewritten file, also with an older modification time | Reads the whole file, writes the rows that differ, and deletes the places that it no longer has. |
| A new file with one more column                        | Loads the new file. The other files are not read again, and their rows have null in the column.  |
| A new file that widens the type of a column            | Loads the new file, and reads again each other file that has the column.                         |

- **A row that is put before others moves them.** Each row after it gets another place, so the run compares it with another row and writes it when the two differ. Append rows at the end, or write a new file.
- **The source holds the rows of one row group at a time.** Two passes over a file of 200,000 rows run in a JavaScript heap of 64 MB ([src/heap.test.ts](./src/heap.test.ts)). A file with larger row groups needs more memory.
- **One kind of rewrite is not seen.** It keeps the size, the modification time and the footer of the file. See [the SDK](../../../sdks/parquet/files/README.md#what-the-package-does-not-do).

## Know which rows a run deletes

A file that is not in the folder can be deleted, or it can be away with its disk. An incremental copy saves the folder state, so the next pass can tell the two apart ([src/folder-state.ts](./src/folder-state.ts), [src/parquet-files-source.test.ts](./src/parquet-files-source.test.ts)):

| What happened                                                               | What the pass does                                                                                    |
| --------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------- |
| A file was deleted, and other files stay                                    | Deletes its rows.                                                                                     |
| A file was renamed or moved in the folder                                   | Deletes its rows and loads them under the new `file`.                                                 |
| A symbolic link to a folder was deleted                                     | Deletes the rows of the files behind it.                                                              |
| The root is missing, or an empty folder is in its place                     | Fails and deletes nothing.                                                                            |
| A link leads to nothing, or to an empty folder in the place of the last one | Fails and deletes nothing.                                                                            |
| A disk that was mounted below the root is away                              | Fails and deletes nothing. It can still [lose the values of a column](#what-the-package-does-not-do). |
| The system does not let the process read a folder or a file                 | Fails and deletes nothing.                                                                            |

The failure is a `ParquetFolderUnavailableError`, or the `EACCES` error of the system for a file. To continue, bring the folder back. When its files are gone for good, clear the copy with `pipeline.clear([copy])` and run again.

Two cases are not protected:

- **A full refresh saves no folder state.** It fails when the stream has no file at all. When only a linked folder or a disk below the root is empty, the rows of its files go.
- **A mount point that has a Parquet file of its own looks like a new folder.** When the disk is away and a glob matches a file in the mount point, the rows of the disk are deleted.

## Watch the folder

`pipeline.watch()` checks each stream every 60 seconds ([src/selected-files.ts](./src/selected-files.ts)). A check lists the files and opens none. After the first pass, a pass starts when a file was added, removed, renamed or written, and elt also tries a pass with a transient failure again. [src/parquet-files-source.test.ts](./src/parquet-files-source.test.ts) tests these cases:

- **When the folder goes away, the watch reports the failure and deletes nothing.** When the folder is back, the watch loads again.
- **A watch finds the columns only when it starts.** A file with a new column, or with a type that the columns cannot hold, fails each pass with a `ParquetFilesChangedError`. Nothing is deleted. Start a new watch, or do a run, to load it (#10387).

## Errors

The [failure type](../../../elt/README.md#failure-types) says what helps. elt tries a `transient` failure again, until 5 failures in a row ([ADR 0043 of elt](../../../elt/docs/adr/0043-a-transient-failure-is-retried-by-run-and-by-a-watch-and-a-system-failure-fails-at-once.md)). Only you can fix a `config` failure.

| Error                                                                                                                          | When                                                                                                                                                                        | Type                           |
| ------------------------------------------------------------------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------ |
| `ParquetFilesChangedError`                                                                                                     | A file does not have the columns that the start of the run or the watch found, or its writer wrote it again while the pass read it. It has the `stream`.                    | `transient`                    |
| `TakenParquetNameError`                                                                                                        | Two fields of a stream want one name: a column and a partition key, or one of them and `file` or `row`. It has the `stream` and the `field`.                                | `config`                       |
| `UnstorableParquetValueError`                                                                                                  | A file has an unstorable value. It has the `file`, the `row` and the `column`.                                                                                              | `config`                       |
| `ParquetFolderUnavailableError` of the SDK                                                                                     | The folder cannot be read whole, a replaced folder had files, or no file matches the globs of a stream.                                                                     | `config`                       |
| `ParquetColumnConflictError` of the SDK                                                                                        | Two files give one column two types, and no type holds every value of both. The message names both files.                                                                   | `config`                       |
| `RepeatedParquetColumnError` of the SDK                                                                                        | One file has two columns of one name.                                                                                                                                       | `config`                       |
| `UnfinishedParquetError` of the codec                                                                                          | A file has no whole footer: its writer has not finished it, or it was cut short. An empty file is one too.                                                                  | `transient`                    |
| `NotParquetError`, `EncryptedParquetError`, `UnsupportedParquetError`, `DamagedParquetError`, `ParquetValueError` of the codec | A file is not Parquet, is encrypted, uses a part of the format that the codec does not read, is damaged, or has a value with no exact form, such as text that is not UTF-8. | `config`                       |
| `ENOENT` of Node.js                                                                                                            | A file went away between the listing and its read.                                                                                                                          | `transient`                    |
| `EACCES`, `EPERM` of Node.js                                                                                                   | The process may not read a file.                                                                                                                                            | `config`                       |
| `TypeError`                                                                                                                    | `root` is not an absolute path or has a `..` part, `globs` is not a list of one or more strings, or a glob is refused.                                                      | thrown when the source is made |

- This package exports the first three classes. The others come from [@eltjs/sdk-parquet-files](../../../sdks/parquet/files/README.md#errors) and [@eltjs/codec-parquet](../../../codecs/parquet/README.md#errors).
- `pipeline.run()` rejects with a `PipelineError`, whose `results` have the `failures` of each copy.
- A full refresh that fails keeps the last complete load. An incremental copy can commit some rows before it fails, and the next run goes on from them ([src/parquet-files-source.test.ts](./src/parquet-files-source.test.ts)).

## What the package does not do

- **It can lose the values of a column when a disk below the root is away for one run.** This occurs when only the files on that disk have the column. The run does not find the column, so the destination drops it, and then the source fails the pass. No row is deleted. When the disk is back, its files did not change, so no run reads them again, and the column is null in their rows with no error. The same occurs when an empty folder is in the place that a link leads to. To get the values back, clear the copy with `pipeline.clear([copy])` and run again (#10386).
- **A run does not delete the rows of the last file.** With no file there is no footer, so the run finds no columns. It fails with a `ParquetFolderUnavailableError`, and the rows stay. A watch of an incremental copy does delete them, when the last file is deleted while it runs. To delete them yourself, clear the copy (#10391).
- **It does not load a column or a partition key named `file` or `row`.** The primary key has these names, so the stream stops with a `TakenParquetNameError`. Rename the column or the folders, or select only files without the name (#10390).
- **It does not unite an INT64 column with a DOUBLE column.** A DOUBLE cannot hold each INT64, and there is no option for a cast. Give the files of each type a stream of their own.
- **It does not load a stream that has one `NaN`, infinity or `-0` in it.** There is no option to load null in its place (#10101).
- **It does not exclude files.** A glob only includes, and one with a `!` at the start is refused.
- **An unchanged pass is not free.** It reads no rows of the files, but it goes through the saved entry of each stored row, so millions of rows cost time and memory. One run with no change over 9,554,778 rows took 139 seconds, with 3.3 GB of memory at its peak (2026-12-25). Other programs loaded the machine heavily, so these numbers are no benchmark.
- **It does not keep the other streams going when one stream fails at the start of a run.** One type conflict, one taken name or one stream with no file stops every stream of the source. To keep a stream apart, give it a source of its own with another `name` (#10606).
- **It cannot tell that new globs leave out a disk on purpose.** When the last pass loaded files of a disk that is mounted below the root, and the new globs match none of them, the copy fails until you clear it ([docs/copied-code.md](./docs/copied-code.md)).
- **It does not unite columns whose names differ only in case.** `Fee` and `fee` are two columns, each null in the rows of the files that have the other. SQLite compares names without case, so the second one is `fee_1` there.
- **It does not read a remote store.** `root` is a path of the file system.

## The same concepts in other systems

Airbyte, Estuary and Fivetran find a changed file by its modification time, and Airbyte's S3 source and Fivetran keep the rows of a deleted file. This source differs in both.

| Concept                             | Other systems                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| ----------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| A stream is a name with globs       | Airbyte's file-based sources have [`name` and `globs`](https://github.com/airbytehq/airbyte-python-cdk/blob/e47853c69dda434e0e0e398dd79705aed3b4cbd4/airbyte_cdk/sources/file_based/config/file_based_stream_config.py#L28-L35). dlt's `filesystem` has [one `file_glob`](https://github.com/dlt-hub/dlt/blob/75950668a83fcacd60f03bf5d0cd7654f155199b/dlt/sources/filesystem/__init__.py#L96-L107). An Estuary stream is [a path prefix](https://github.com/estuary/connectors/blob/4c3b5f3652d67df0dde50d722acad31e09a4d648/filesource/filesource.go#L284-L290) |
| `file` and `row` as the primary key | Estuary has [`/_meta/file` and `/_meta/offset`](https://github.com/estuary/connectors/blob/4c3b5f3652d67df0dde50d722acad31e09a4d648/filesource/filesource.go#L233-L238). Fivetran has [`_file` and `_line`](https://fivetran.com/docs/connectors/files)                                                                                                                                                                                                                                                                                                           |
| How a changed file is found         | Airbyte compares the modification time with [a history of the files](https://github.com/airbytehq/airbyte-python-cdk/blob/e47853c69dda434e0e0e398dd79705aed3b4cbd4/airbyte_cdk/sources/file_based/stream/cursor/default_file_based_cursor.py#L82-L111), and Estuary with [a lower bound](https://github.com/estuary/connectors/blob/4c3b5f3652d67df0dde50d722acad31e09a4d648/filesource/state.go#L91-L115). This source compares a row fingerprint for equality, so a rewrite with an older time also loads                                                       |
| The rows of a deleted file          | Fivetran: ["the data from the deleted file remains in your destination"](https://fivetran.com/docs/connectors/files). Airbyte's S3 source [replicates no deletes](https://github.com/airbytehq/airbyte/blob/ab668d2438f7cbf1a170860bb70e6c143c0c05ff/docs/integrations/sources/s3.md#L140). This source deletes them                                                                                                                                                                                                                                              |
| Files with other columns            | Airbyte takes the columns of [the newest files](https://github.com/airbytehq/airbyte-python-cdk/blob/e47853c69dda434e0e0e398dd79705aed3b4cbd4/airbyte_cdk/sources/file_based/stream/default_file_based_stream.py#L301-L314), up to a limit. DuckDB unites all files with [`union_by_name`](https://duckdb.org/docs/stable/data/multiple_files/combining_schemas). This source reads the footer of every file                                                                                                                                                      |
| Folders such as `year=2024`         | Airbyte adds [text columns](https://github.com/airbytehq/airbyte-python-cdk/blob/e47853c69dda434e0e0e398dd79705aed3b4cbd4/airbyte_cdk/sources/file_based/file_types/parquet_parser.py#L62-L69). DuckDB adds columns when [every file has the same keys](https://github.com/duckdb/duckdb/blob/0a7e8df597f639b8e9d582962b9ae329a76e38e9/src/common/multi_file/multi_file_reader.cpp#L1383-L1406)                                                                                                                                                                   |

## API

`Source` is a class of `@eltjs/elt`, and `ParquetFolderOptions` is a type of `@eltjs/sdk-parquet-files`, whose `globs` is `readonly [string, ...string[]]`. A program only catches the errors, so the block leaves out their constructors.

```ts
class ParquetFilesSource extends Source {
  constructor(options: ParquetFilesSourceOptions);
  readonly identity: string; // parquet:<name>
}

interface ParquetFilesSourceOptions {
  readonly name: string;
  readonly root: string;
  readonly streams: Readonly<
    Record<string, Pick<ParquetFolderOptions, 'globs'>>
  >;
}

class ParquetFilesChangedError extends Error {
  readonly stream: string;
}

class TakenParquetNameError extends Error {
  readonly stream: string;
  readonly field: string;
}

class UnstorableParquetValueError extends Error {
  readonly file: string; // relative to the root
  readonly row: number; // from 0
  readonly column: string;
}
```

## Documentation

**Recipes**

- [Copy a folder of Parquet files into SQLite and load only what changed](./docs/recipes/copy-a-folder-of-parquet-files-into-sqlite-and-load-only-what-changed.md)
- [Read a nested column and a partition field with SQL](./docs/recipes/read-a-nested-column-and-a-partition-column-with-sql.md)

**Copied code**

- [Code copied between packages](./docs/copied-code.md): whether files are away with their disk, and the years that a date-time can have.

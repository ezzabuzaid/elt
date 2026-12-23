# @eltjs/elt-parquet

The Parquet destination of elt. It keeps the stream of each copy as plain Parquet files in one folder, so any tool that reads Parquet can read the table, for example DuckDB, with no driver and no server. It appends to a table or replaces it. It does not update or delete a row by key: a Parquet file is written once.

The words in these documents have one meaning each. See the glossary in [CONTEXT.md](./CONTEXT.md), and the glossary of [elt](../../elt/CONTEXT.md) for the words of all of elt.

## Use it

The package is private: it is not on npm. In this workspace, ask for `"@eltjs/elt-parquet": "*"`. `shop` is a source of elt; the [recipe](./docs/recipes/keep-the-current-orders-and-every-state-they-had.md) has a whole program that runs.

```ts
import { SemaphoreSlim } from '@zukhruf/async';

import { Connection, Copy, Pipeline } from '@eltjs/elt';
import { ParquetDestination, ParquetSyncHistory } from '@eltjs/elt-parquet';

const lake = new ParquetDestination({ url: './lake' });
const pipeline = new Pipeline({
  history: new ParquetSyncHistory(),
  clock: globalThis,
  admission: new SemaphoreSlim(1),
  connections: [
    new Connection({
      name: 'shop',
      source: shop,
      destination: lake,
      steps: [
        new Copy(shop.products, lake.table('products'), {
          syncMode: 'full_refresh',
          destinationSyncMode: 'overwrite',
        }),
        new Copy(shop.events, lake.table('events'), {
          syncMode: 'incremental',
          destinationSyncMode: 'append',
        }),
      ],
    }),
  ],
});
await pipeline.run();
```

The folder after two runs:

```
lake/
  products/data.parquet          replaced by each run
  events/000000000001.parquet    one file for each commit
  events/000000000002.parquet
  _elt/state.sqlite              checkpoints, file log, sync history
  _elt/drafts, _elt/passes       files of the loads and passes that run now
```

## Read a table

```sql
SELECT * FROM read_parquet('lake/events/*.parquet', union_by_name = true);
```

Give `union_by_name`. Without it, DuckDB takes the columns of the first file, and a column that a later file added is lost or fails the read ([ADR 0005](./docs/adr/0005-each-file-keeps-the-columns-it-was-written-with.md)).

## Choose how a table loads

| Extraction     | Loading     | Files                                       | A reader during a load              |
| -------------- | ----------- | ------------------------------------------- | ----------------------------------- |
| `full_refresh` | `overwrite` | One file, replaced with one rename.         | Sees the old rows or the new rows.  |
| `full_refresh` | `append`    | One new file for each run.                  | Sees the new file whole or not yet. |
| `incremental`  | `append`    | One new file for each commit that has rows. | Sees the new file whole or not yet. |

One rare load changes several files, so a reader can fail or see old and new rows for a moment: the first overwrite of a table that an append wrote ([ADR 0001](./docs/adr/0001-an-overwritten-table-is-one-file-that-a-rename-replaces.md)). A crash there is repaired by the next load of the table.

`append_dedup` and `overwrite_dedup` are refused when the pipeline runs, before the source is read ([ADR 0004](./docs/adr/0004-the-destination-appends-and-overwrites-and-refuses-to-deduplicate.md)).

## Columns

The destination infers the columns from the JSON Schema of the stream.

| elt                                 | Parquet                             | DuckDB                     |
| ----------------------------------- | ----------------------------------- | -------------------------- |
| `text`                              | `BYTE_ARRAY`, UTF8                  | `VARCHAR`                  |
| `integer`, `int64`                  | `INT64`                             | `BIGINT`                   |
| `real`                              | `DOUBLE`                            | `DOUBLE`                   |
| `boolean`                           | `BOOLEAN`                           | `BOOLEAN`                  |
| `date`                              | `INT32`, DATE                       | `DATE`                     |
| `date-time`                         | `INT64`, TIMESTAMP, UTC             | `TIMESTAMP WITH TIME ZONE` |
| `date-time-local`                   | `INT64`, TIMESTAMP, no zone         | `TIMESTAMP`                |
| `time-local`                        | `INT64`, TIME                       | `TIME`                     |
| `decimal` with a precision up to 38 | DECIMAL of that precision and scale | `DECIMAL(p,s)`             |
| any other `decimal`                 | `BYTE_ARRAY`, UTF8: the exact text  | `VARCHAR`                  |
| `base64`                            | `BYTE_ARRAY`                        | `BLOB`                     |
| an array                            | LIST                                | `VARCHAR[]`, for example   |
| an array of objects                 | LIST of a group                     | `STRUCT(…)[]`              |

A time is in microseconds. A field that declares 7 to 9 digits for the fraction of a second is in nanoseconds, so no digit is lost; DuckDB then gives its `_NS` type. Nanoseconds reach only from the year 1677 to 2262, and a value outside fails the copy. DuckDB 2.0.1 shows two instants at those limits as `infinity` and `-infinity`: `2262-04-11T23:47:16.854775807Z` and `1677-09-21T00:12:43.145224193Z`. The file holds them exactly, and pyarrow reads them.

A Parquet DECIMAL needs a precision and a scale, so a decimal that declares none is its exact text, as in elt-sqlite.

## Read the sync history

The passes are in the state file, under the same names as in the other destinations of elt: the views `sync_attempts`, `extraction_coverage`, `sync_status` and `stream_status`.

```sh
sqlite3 -readonly lake/_elt/state.sqlite "SELECT * FROM sync_status"
```

DuckDB reads them beside the tables, with its SQLite extension, which it downloads at the first use:

```sql
ATTACH 'lake/_elt/state.sqlite' AS state (TYPE sqlite, READ_ONLY);
SELECT * FROM sqlite_query('state', 'SELECT * FROM sync_status');
```

Use `sqlite_query`. A plain `SELECT * FROM state.sync_status` fails in DuckDB 2.0.1 with `no such function: count_star`, because DuckDB parses the view itself.

A pass whose process was killed shows as `running` until the next pass of its connection starts, which records it as `failed`. The history knows by itself: each pass holds a lock that the operating system frees when its process dies. A pass that still runs in another process stays `running`.

`extraction_coverage.target_exists` says whether the commits gave the table files. It reads the state and not the folder: files that a person removed count until the next load of the table. There is no `derived_status`, because this destination has no derived datasets.

## Errors

| Error                    | When                                                                                                                       |
| ------------------------ | -------------------------------------------------------------------------------------------------------------------------- |
| `TypeError`              | The copy asks for a dedup mode, the `url` is not a local folder, or a table is named `_elt`, the folder of the state.      |
| `TargetOwnedError`       | Another copy writes the table. Clear that copy to free it. The class is elt's.                                             |
| `StoredRowsRefusedError` | A column of an appended table changed its type. Clear the copy to load it again, or change the stream. The class is elt's. |
| `Error`                  | A person removed the files of a table while a copy appended rows to it. The next run loads the table again.                |

## What the package does not do

- **It does not update or delete by key.** That needs a table format, such as Iceberg or DuckLake, which is a package of its own.
- **It does not write to an object store yet.** `url` refuses `s3:`, `gs:` and `az:` until a host needs one.
- **It does not merge small files.** No leader does on plain Parquet. A copy that commits often makes many files.
- **It has no derived datasets.** A view or a computed dataset needs a SQL engine.
- **It does not write a Hugging Face dataset folder.** That layout is backlog #9310.
- **It is not tested on Windows.** Its tests run on Linux and macOS.

## The same concepts in other systems

| Concept                                                            | Other systems                                                |
| ------------------------------------------------------------------ | ------------------------------------------------------------ |
| A folder of files as a table                                       | Airbyte's S3 destination and dlt's `filesystem` destination  |
| `url` picks the store                                              | dlt's `bucket_url`                                           |
| The file is staged, the checkpoint is saved, then the file appears | Estuary's S3 file sink                                       |
| The refused dedup modes                                            | Airbyte's S3 destination; dlt appends with a warning instead |

## API

```ts
class ParquetDestination extends Destination<ParquetTable, 'sqlite'> {
  constructor(options: { url: string | URL });
  readonly supportedDestinationSyncModes: readonly ['overwrite', 'append'];
  table(name: string): ParquetTable;
}

class ParquetTable extends Target {
  readonly name: string;
}

class ParquetSyncHistory extends SyncHistory<ParquetTable> {
  constructor();
}
```

## Documentation

**Recipes**

- [Keep the current orders, and every state that they had](./docs/recipes/keep-the-current-orders-and-every-state-they-had.md)

**Decisions**

- [ADR 0001](./docs/adr/0001-an-overwritten-table-is-one-file-that-a-rename-replaces.md): an overwritten table is one file that a rename replaces.
- [ADR 0002](./docs/adr/0002-a-commit-saves-its-checkpoint-and-the-name-of-its-file-before-the-file-appears.md): a commit saves its checkpoint and the name of its file before the file appears.
- [ADR 0003](./docs/adr/0003-the-state-of-the-folder-is-a-sqlite-file-beside-the-tables.md): the state of the folder is a SQLite file beside the tables.
- [ADR 0004](./docs/adr/0004-the-destination-appends-and-overwrites-and-refuses-to-deduplicate.md): the destination appends and overwrites, and refuses to deduplicate.
- [ADR 0005](./docs/adr/0005-each-file-keeps-the-columns-it-was-written-with.md): each file keeps the columns it was written with.

**Copies**

- [Code copied from elt-sqlite](./docs/copied-from-elt-sqlite.md)

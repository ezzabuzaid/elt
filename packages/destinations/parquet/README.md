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

A list, a struct, a map and an open object are each one column, whole, with all that they nest. DuckDB reads each part with plain SQL. This query reads the table `products` when it has such fields (`src/overwrite.test.ts` runs each form):

```sql
SELECT
  address.city AS city,                               -- a field of a struct
  variants[2].prices[2] AS price,                     -- the second item of a list, which is a struct with a list
  [variant.gtin FOR variant IN variants] AS gtins,    -- one field of each item
  map_from_entries(attributes)['height'] AS height,   -- the value of a key of a map
  extra ->> '$.owner.name' AS owner                   -- a value of an open object, as text
FROM read_parquet('lake/products/*.parquet', union_by_name = true);
```

`unnest` gives one row for each item of a list:

```sql
SELECT attribute.key, attribute.value
FROM (
  SELECT unnest(attributes) AS attribute
  FROM read_parquet('lake/products/*.parquet', union_by_name = true)
);
```

The recipe [Read the lists and objects of a stream with DuckDB](./docs/recipes/read-the-lists-and-objects-of-a-stream-with-duckdb.md) has a whole program that runs.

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

| elt                                 | Parquet                                | DuckDB                                   |
| ----------------------------------- | -------------------------------------- | ---------------------------------------- |
| `text`                              | `BYTE_ARRAY`, UTF8                     | `VARCHAR`                                |
| `integer`, `int64`                  | `INT64`                                | `BIGINT`                                 |
| `real`                              | `DOUBLE`                               | `DOUBLE`                                 |
| `boolean`                           | `BOOLEAN`                              | `BOOLEAN`                                |
| `date`                              | `INT32`, DATE                          | `DATE`                                   |
| `date-time`                         | `INT64`, TIMESTAMP, UTC                | `TIMESTAMP WITH TIME ZONE`               |
| `date-time-local`                   | `INT64`, TIMESTAMP, no zone            | `TIMESTAMP`                              |
| `time-local`                        | `INT64`, TIME                          | `TIME`                                   |
| `decimal` with a precision up to 38 | DECIMAL of that precision and scale    | `DECIMAL(p,s)`                           |
| any other `decimal`                 | `BYTE_ARRAY`, UTF8: the exact text     | `VARCHAR`                                |
| `base64`                            | `BYTE_ARRAY`                           | `BLOB`                                   |
| a list                              | LIST of its item                       | `VARCHAR[]` or `BIGINT[][]`, for example |
| a struct                            | a group                                | `STRUCT(…)`                              |
| a list of structs                   | LIST of a group                        | `STRUCT(…)[]`                            |
| a map                               | LIST of a group with a key and a value | `STRUCT("key" …, "value" …)[]`           |
| an open object                      | `BYTE_ARRAY`, JSON                     | `JSON`                                   |

A time is in microseconds. A field that declares 7 to 9 digits for the fraction of a second is in nanoseconds, so no digit is lost; DuckDB then gives its `_NS` type. Nanoseconds reach only from the year 1677 to 2262, and a value outside fails the copy. DuckDB 2.0.1 shows two instants at those limits as `infinity` and `-infinity`: `2262-04-11T23:47:16.854775807Z` and `1677-09-21T00:12:43.145224193Z`. The file holds them exactly, and pyarrow reads them.

A Parquet DECIMAL needs a precision and a scale, so a decimal that declares none is its exact text, as in elt-sqlite.

The [glossary of elt](../../elt/CONTEXT.md) defines a list, a struct, a map and an open object. Three facts about them (#10098):

- **They nest.** The item of a list and the field of a struct can have any type of the table. Each is null only where its schema says so: a null item of a list is a null `element` in the file.
- **A map is a list.** The file does not use the MAP type of Parquet, so DuckDB gives a list of structs, and `map_from_entries` makes a `MAP` of it (`src/values/list-value.ts`).
- **An open object is JSON text with sorted keys, so equal objects are equal text.** It is not always the [canonical JSON text](../../elt/CONTEXT.md) of elt: the keys `9` and `10` stay in this order, and the canonical text puts `10` first (`src/values/open-value.ts`).

A column takes the name of its field under the [naming rule](../../elt/README.md#names) of elt, and so does a field inside a struct. `Unit price` becomes `Unit_price`. DuckDB does not tell the case of column names apart, so two names that differ only in case are one name: the field that the stream declares first takes it, and the next one gets a suffix. When the stream declares `name` and then `Name`, the columns are `name` and `Name_1` (`src/overwrite.test.ts`).

Keep the order of two such fields in the stream of an appended table. When it changes, the suffix goes to the other field. Inside a list or a struct, the append is refused (see [Errors](#errors)). Two columns that the file holds in the same way, such as two `text` columns, are not refused, and their values swap with no error (#10350).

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

| Error                             | When                                                                                                                                                                                                                                  |
| --------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `TypeError`                       | The copy asks for a dedup mode, the `url` is not a local folder, or a table is named `_elt`, the folder of the state.                                                                                                                 |
| `TypeError`                       | A field nests too deep for DuckDB: `Field "deep" nests lists and objects deeper than DuckDB reads`. The copy is refused before the source is read.                                                                                    |
| `TypeError`                       | A value does not fit its field: `Field "lines" requires struct(sku int64)[] (not null)`. The copy fails, and an overwritten table keeps its old rows.                                                                                 |
| `TargetOwnedError`                | Another copy writes the table. Clear that copy to free it. The class is elt's.                                                                                                                                                        |
| `TypeError` of `pipeline.retired` | The state of a lake does not record which connection loaded a table, so it cannot list [retired copies](../../elt/README.md#target-ownership). Delete the folder of the table.                                                        |
| `StoredRowsRefusedError`          | A column of an appended table changed its type, also inside a list or a struct, and the files cannot take the change (see **A type that changed**, below). Clear the copy to load it again, or change the stream. The class is elt's. |
| `Error`                           | A person removed the files of a table while a copy appended rows to it. The next run loads the table again.                                                                                                                           |

**A type that changed.** An append compares how the file holds each column with how the files of the table hold it, before the source is read. The Parquet column of the table in [Columns](#columns) gives this for a scalar. The message gives both types: `column Value is integer[] in the table, and is text[] in the stream`. In a type, `?` marks an item or a field that may be null. These rules decide (`src/column-types.ts`, `src/append.test.ts`):

- Refused: a scalar that the file holds in another way, such as `integer` to `real`, `decimal(9,2)` to `decimal(9,3)`, or `date-time(6)` to `date-time(9)`, which goes from microseconds to nanoseconds.
- Refused: a scalar that becomes a list, a struct or an open object, or the reverse, and one of these three that becomes another.
- Refused, inside a list or a struct: a field that a struct gains or loses, an item or a field that may now be null, or that may no longer be null, each change of an inner type, also from `integer` to `int64`, and a field that gets another name in the file. For the last one, the message also gives the name: `struct(Name text, name integer)[] ("name" as name_1)`.
- Taken: a scalar that the file holds in the same way. `integer` and `int64` are both `INT64`. `text` and a `decimal` that is its exact text are both `BYTE_ARRAY`, UTF8. Two times of one kind that are both in microseconds, such as `date-time(3)` and `date-time(6)`, or both in nanoseconds, are the same too (`src/values/decimal-text-value.ts`, `src/values/time-unit.ts`).
- Taken: a column that the stream adds or removes, a column that may now be null, and the fields of a struct in another order when each keeps its name in the file.

An overwrite takes each change, since it keeps no old file.

**A field that nests too deep.** DuckDB 2.0.1 reads a column with at most 500 elements of the file on one path, and a definition level of at most 255 (`src/nesting-limit.ts`). A list is two elements, and a struct is one. So 249 lists in lists load, but only 127 when each list may be null. One more list is refused in both cases (`src/overwrite.test.ts`).

**A value that does not fit.** In a list or a struct, a missing key, a key that the schema does not declare, a null that the schema does not allow, and a `-0` each fail the copy. The error gives the name of the field in the stream, such as `Unit price`, and not the name of its column, `Unit_price`. Then it gives the whole type that the stream declares, without the names that the file gives to inner fields. For a scalar, it says in words what the value must be, such as `an integer of 64 bits`. A time inside a list or a struct that nanoseconds do not reach also gets words, and in a struct the error names the inner field (`src/parquet-column.ts`, `src/overwrite.test.ts`).

## What the package does not do

- **It does not update or delete by key.** That needs a table format, such as Iceberg or DuckLake, which is a package of its own.
- **It does not write to an object store yet.** `url` refuses `s3:`, `gs:` and `az:` until a host needs one.
- **It does not merge small files.** No leader does on plain Parquet. A copy that commits often makes many files.
- **It has no derived datasets.** A view or a computed dataset needs a SQL engine.
- **It does not write a Hugging Face dataset folder.** That layout is backlog #9310.
- **It is not tested on Windows.** Its tests run on Linux and macOS.

## The same concepts in other systems

| Concept                                                            | Other systems                                                                                                                                                                                                                                                                                                                                                                                 |
| ------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| A folder of files as a table                                       | Airbyte's S3 destination ([s3.md](https://github.com/airbytehq/airbyte/blob/36be773d005497ffed634180486791a4be5c9fa2/docs/integrations/destinations/s3.md?plain=1#L316-L318)) and dlt's `filesystem` destination ([filesystem.md](https://github.com/dlt-hub/dlt/blob/75950668a83fcacd60f03bf5d0cd7654f155199b/docs/website/docs/dlt-ecosystem/destinations/filesystem.md?plain=1#L470-L476)) |
| `url` picks the store                                              | dlt's `bucket_url` ([filesystem.md](https://github.com/dlt-hub/dlt/blob/75950668a83fcacd60f03bf5d0cd7654f155199b/docs/website/docs/dlt-ecosystem/destinations/filesystem.md?plain=1#L285-L292))                                                                                                                                                                                               |
| The file is staged, the checkpoint is saved, then the file appears | Estuary's S3 file sink ([filesink.go](https://github.com/estuary/connectors/blob/8e1ea1bb5fa5267fb09d0f46993090839287f388/filesink/filesink.go#L41-L59))                                                                                                                                                                                                                                      |
| The refused dedup modes                                            | Airbyte's S3 destination ([s3.md](https://github.com/airbytehq/airbyte/blob/36be773d005497ffed634180486791a4be5c9fa2/docs/integrations/destinations/s3.md#L298-L302)); dlt appends with a warning instead ([filesystem.py](https://github.com/dlt-hub/dlt/blob/75950668a83fcacd60f03bf5d0cd7654f155199b/dlt/destinations/impl/filesystem/filesystem.py#L879-L883))                            |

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
- [Read the lists and objects of a stream with DuckDB](./docs/recipes/read-the-lists-and-objects-of-a-stream-with-duckdb.md)

**Decisions**

- [ADR 0001](./docs/adr/0001-an-overwritten-table-is-one-file-that-a-rename-replaces.md): an overwritten table is one file that a rename replaces.
- [ADR 0002](./docs/adr/0002-a-commit-saves-its-checkpoint-and-the-name-of-its-file-before-the-file-appears.md): a commit saves its checkpoint and the name of its file before the file appears.
- [ADR 0003](./docs/adr/0003-the-state-of-the-folder-is-a-sqlite-file-beside-the-tables.md): the state of the folder is a SQLite file beside the tables.
- [ADR 0004](./docs/adr/0004-the-destination-appends-and-overwrites-and-refuses-to-deduplicate.md): the destination appends and overwrites, and refuses to deduplicate.
- [ADR 0005](./docs/adr/0005-each-file-keeps-the-columns-it-was-written-with.md): each file keeps the columns it was written with.

**Copies**

- [Code copied from elt](./docs/copied-from-elt.md)
- [Code copied from elt-sqlite](./docs/copied-from-elt-sqlite.md)

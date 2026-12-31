# @eltjs/elt-sqlite

The SQLite destination of elt. It keeps the stream of each copy in one SQLite file: a reader view, which the host names, over a raw table, and a catalog that describes each view and column. A reader queries the file with SQL, for example with `node:sqlite` and `readOnly: true`, or with `sqlite3 -readonly` of a current SQLite, such as Homebrew's. The `sqlite3` that macOS ships (3.54.0) cannot open the file after the last writer closed it. The SQLite destination also has two kinds of derived dataset: a `View`, which SQLite computes on each read, and a `ComputedDataset`, which a rule computes on write. A dbt model has the same two kinds: it is materialized as a view or as a table.

This README tells how the SQLite destination keeps columns, commits, checkpoints and the sync history, and how it keeps derived datasets. The pipeline itself is in [elt](../../elt/README.md).

The words in these documents have one meaning each. See the glossary in [CONTEXT.md](./CONTEXT.md), and the glossary of [elt](../../elt/CONTEXT.md) for the words of all of elt.

## Use it

Install the package with the pipeline of elt:

```sh
npm install @eltjs/elt @eltjs/elt-sqlite @zukhruf/async @zukhruf/sqlite-open
```

The smallest program loads the rows that the host holds into a SQLite file, through an `IterableSource` of elt, and then reads them with SQL:

```ts title="load.ts"
import { DatabaseSync } from 'node:sqlite';

import { SemaphoreSlim } from '@zukhruf/async';
import { open } from '@zukhruf/sqlite-open';

import { Connection, Copy, IterableSource, Pipeline } from '@eltjs/elt';
import {
  SQLiteDestination,
  SQLiteSyncHistory,
  warehouse,
} from '@eltjs/elt-sqlite';

const path = 'tasks.sqlite';
{
  // The host applies the warehouse declaration before the first load.
  using database = open(path);
  warehouse.apply(database, { rows: 'keep' });
}
const source = new IterableSource({
  identity: 'tasks',
  streams: {
    tasks: {
      description: 'The tasks that the host gives.',
      jsonSchema: {
        type: 'object',
        description: 'A task.',
        properties: {
          name: { type: 'string', description: 'Name of the task.' },
          text: { type: 'string', description: 'What the task asks.' },
        },
        required: ['name', 'text'],
      },
      primaryKey: ['name'],
      deletions: 'closed-world',
      snapshot: () => [
        { name: 'a', text: 'Buy milk' },
        { name: 'b', text: 'Call home' },
      ],
    },
  },
});
const destination = new SQLiteDestination({ path });

await new Pipeline({
  clock: globalThis,
  history: new SQLiteSyncHistory(),
  connections: [
    new Connection({
      name: 'tasks',
      source,
      destination,
      steps: [
        new Copy(source.streams.tasks, destination.table('tasks'), {
          syncMode: 'full_refresh',
          destinationSyncMode: 'overwrite_dedup',
        }),
      ],
    }),
  ],
  admission: new SemaphoreSlim(1),
}).run();

using reader = new DatabaseSync(path, { readOnly: true });
for (const { name, text } of reader
  .prepare('SELECT name, text FROM tasks ORDER BY name')
  .iterate())
  console.log(name, text);
```

Output:

```
a Buy milk
b Call home
```

The run loads the two rows into the raw table `raw_tasks`, and readers query them in the reader view `tasks`. A second run that gets the same rows writes no row (`src/iterable-source.test.ts`).

## Names

`sqlite.table('notes')` names the reader view `notes`. The destination keeps the rows of the target in the raw table `raw_notes`, in the same file, and makes the view in the first commit of the target. When the columns of the stream change later, a load makes the view again: an [evolve](#columns) does so before the load reads, and a swap does so when the stream ends. A reader queries the view, and the catalog lists it. See [ADR 0028 of elt](../../elt/docs/adr/0028-a-host-names-each-relation-that-readers-query-once.md) and [ADR 0010](./docs/adr/0010-the-raw-table-shares-the-file-with-its-reader-view.md).

- The stream of each copy, and each field that a column holds, must have a JSON Schema `description`. A copy that lacks one fails at declaration, before the pipeline reads. The error names the stream and each missing description.
- `sqlite.table(name)` refuses a name that the destination gives to a relation of its own: `catalog`, `sync_attempts`, `extraction_coverage`, `sync_status`, `stream_status`, `derived_status` and `derived_lineage`, which the servers publish. The [naming rule](../../elt/README.md#names) renames a name that starts with `_elt_`.
- A `View` or a `ComputedDataset` that has the name of a reader view or a raw table of a copy in the same file is refused before the pipeline reads.

## The warehouse

The file of a destination holds objects whose shape no stream decides: the numbering of the commits, the tables of the writers, the reloads, the recorded shapes, the files and the histories, the [catalog](#the-catalog), and the sync history with `_elt_derived_status`, `_elt_derived_lineage` and its views. `warehouse` is their declaration, a `SqliteDeclaration` of `@zukhruf/schema-drift/sqlite`. The host applies it to the file before the first load, and again after each upgrade of elt-sqlite. The destination makes none of these objects ([ADR 0012](./docs/adr/0012-the-host-applies-the-warehouse-declaration-that-the-destination-exports.md)):

```ts
import { open } from '@zukhruf/sqlite-open';

import { warehouse } from '@eltjs/elt-sqlite';

{
  using database = open(path);
  warehouse.apply(database, { rows: 'keep' });
}
```

- A load, a clear, the [file storage](#files), the install of the [sync history](#sync-history), `installSQLiteCatalog`, and the refresh of a [view](#declare-a-view) or a [computed dataset](#declare-a-computed-dataset) only check the declaration. When an object is missing or stale, they throw `SchemaDriftError`, which names each one, and they make nothing in the file. The failure type of `SchemaDriftError` is `config`: the host must apply the declaration, so a retry does not help.
- Give `rows: 'keep'`: the sync history, the numbering and the checkpoints are progress. With `'keep'`, `apply` rebuilds a stale table and keeps the rows of the columns that both shapes have. An object whose stored text is the declared one is not touched.
- The declaration also holds `_elt_shapes`, the table of the [recorded shapes](./CONTEXT.md). A file from a version of elt-sqlite without this table refuses each load with a `SchemaDriftError` that names `_elt_shapes`, until the host applies `warehouse` again. That apply, with `rows: 'keep'`, keeps the rows and the sync history (`src/warehouse.test.ts`, #10098).
- The apply records no shape for a list that such a file already stores. Thus each load of its copy fails with a `StoredRowsRefusedError` until you clear the copy, for example `column parts is TEXT with no recorded shape in the table, and is text[] in the stream`. No clear is necessary when the list is `NULL` in every row, when the copy overwrites its table, when an `append_dedup` load finds an open [reload](../../elt/README.md#resets), or when the stream declares `listsEveryRow` and the copy does not use `append`: see [a changed shape](#columns) (`src/nested-values.test.ts`; for the open reload, [a run](#kept-columns)).
- The columns `definition` and `claim` of `_elt_derived_lineage` are of the declaration too. A file without them refuses each pass with a `SchemaDriftError` that names `_elt_derived_lineage`. Stop the processes of the old version before you apply: see [ADR 0067 of @eltjs/elt](../../elt/docs/adr/0067-the-newest-definition-takes-a-derived-dataset-and-an-older-run-writes-nothing-more-to-it.md) in elt.
- The tables, views and indexes of each stream are not in the declaration. A load makes them, and a refresh makes the tables of a computed dataset.
- A `:memory:` destination cannot load, since each open is a new database that no host applied to.

## Columns

`sqlite.table(name)` infers the columns from the JSON Schema of the stream. `sqlite.table(name, (columns) => [...])` declares them. `SQLiteColumns.fromSchema(schema)` gives the inferred columns, so a declaration can add to them.

Each field of the stream is one inferred column. A list, a struct and an open object, at any depth, are each one [nested column](./CONTEXT.md) (#10098). The [field schemas](../../elt/README.md) of elt give the four kinds of field:

| JSON Schema                                                     | SQLite                                                                                        |
| --------------------------------------------------------------- | --------------------------------------------------------------------------------------------- |
| `string`                                                        | `TEXT`                                                                                        |
| `integer`                                                       | `INTEGER`                                                                                     |
| `number`                                                        | `REAL`                                                                                        |
| `boolean`                                                       | `INTEGER` with a 0/1 `CHECK`                                                                  |
| `array`                                                         | `TEXT` that holds a JSON array, with `CHECK (json_valid(...) AND json_type(...) = 'array')`   |
| `object`, with `properties` or with none                        | `TEXT` that holds a JSON object, with `CHECK (json_valid(...) AND json_type(...) = 'object')` |
| `string` + `format: 'int64'`                                    | `INTEGER`                                                                                     |
| `string` + `contentEncoding: 'base64'`                          | `BLOB`                                                                                        |
| `string` + `format: 'decimal'`                                  | `TEXT`                                                                                        |
| `string` + `date`, `date-time`, `date-time-local`, `time-local` | `TEXT`, with a `CHECK` that keeps the canonical form and its width                            |

- A nested column holds canonical JSON text ([RFC 8785](https://www.rfc-editor.org/rfc/rfc8785)), whose keys are sorted at each depth. Thus a record with the same values in a different key order writes no new version of its row.
- SQL reads each part of a nested column. The tests in `src/nested-values.test.ts` run each of these forms:
  - A list: `json_each(grid)` gives one row for each item, in `value`. For a list in a list, give the `value` of the outer list to a second `json_each`.
  - A struct or an open object: `address ->> '$.city'` gives one field.
  - A list of structs: `json_each(variants) AS v`, then `v.value ->> '$.gtin'`. For a list in each struct, use `json_each(v.value, '$.images')`.
  - A map, which is a list of structs with a key and a value: `json_each(attributes) AS a`, then `a.value ->> '$.key'` and `a.value ->> '$.value'`.
- A struct must have exactly its declared fields. A missing field, a field that the schema does not declare, or a value of a different type fails the copy, also inside a list. The error names the field of the stream: `Field "address" requires struct(city text) (not null)`.
- The `data_type` of the catalog names each [string format](../../elt/README.md#string-formats) with its precision and scale, such as `timestamp(7)` or `decimal(19,4)`. A millisecond `date-time` stays `timestamp`. The `data_type` of a nested column is the spelling of its shape, such as `integer?[][]` or `struct(city text, zip text?)`, where `?` marks a value that may be null. An open object is `json`.
- A scalar, a list, a struct and an open object can each be nullable. A missing optional field becomes SQL `NULL`.
- Explicit columns are `text`, `integer`, `int64`, `real`, `boolean`, `date`, `timestamp`, `localTimestamp(precision)` and `blob`. `int64` and `localTimestamp` keep the `int64` and `date-time-local` formats as an inferred column keeps them: the same value, `CHECK` and catalog `data_type`. A local timestamp has no default precision, so you give it. They permit null unless you mark them `.notNull()` or `.primaryKey()`. A missing or undefined explicit field fails. An explicit projection can leave out fields. It has no builder for a list or an object: take that column from `SQLiteColumns.fromSchema(schema)`. A nested column cannot be a primary key.
- Table and column names follow the [naming rule](../../elt/README.md#names). SQLite compares names without ASCII case, and it has no length limit.

Tables:

- SQLite makes strict tables. SQL constraints that exist stay in force, but a [kept column](#kept-columns) loses its key, `NOT NULL` and `CHECK` in the evolve that keeps it (`src/kept-columns.test.ts`).
- Each copy adds `loaded_at`, the UTC start time of the load that wrote the values of the row. A field with that name gets a different column name.
- Each copy also adds `committed_in`, the number of the [commit](#commit-numbers-and-positions) that last wrote the row, and `_elt_row_hash`, the SHA-256 of the values of its columns. A field with one of these names also gets a different column name. So does a field with the name `_rowid_`: SQLite reads that name as the id of each row, which an overwrite and a reload use.
- The external schema of a stream, which a reader sees, is its columns and `loaded_at`. A reader view, each view of a [reading](#commit-numbers-and-positions), `asOfSelect` and `asOfDefinitions` show exactly these columns. `committed_in`, `_elt_row_hash`, `replaced_in` and `_rowid_` are internal: only the SQL of the destination reads them, for the history, the retention, the readings and the difference. Thus a column that the destination adds for itself changes nothing that a reader sees, as SQL Server hides the period columns of a temporal table that it marks `HIDDEN`. SQLite cannot hide a column of a table, so a raw table itself shows `committed_in` and `_elt_row_hash`. It also shows each [kept column](#kept-columns) and each column that a host added. Readers query the reader view.
- When a deduplicating load, an overwrite or a reload brings a row with the same values as a stored row, it leaves the stored row as it is, with its `loaded_at` and its `committed_in`. A deduplicating load finds the stored row by its key. An overwrite and a reload find it by [difference](#commit-numbers-and-positions), also in a table with no key. A stored row with a value that a load wrote in a [kept column](#kept-columns) matches no record of a stream without that column, because its row hash counts the value. So an overwrite, a reload, and an `append_dedup` load with the dedup policy `replace` replace such a row, also when its other values are the same. With `cursor_newer`, an `append_dedup` load with no open reload replaces a row only when the cursor of the record is greater, so the same row leaves the stored row and the value as they are (runs).
- Deduplication upserts on a unique index that is named after the table and the key (`_elt_dedup_<hash>`). SQLite makes the index one time, and makes it again only when the key changes. It uses the native [UPSERT with a cursor comparison](https://www.sqlite.org/lang_upsert.html). A key of one column that is a host's `integer` primary key, the [alias of the rowid](https://www.sqlite.org/lang_createtable.html#rowid), also merges: the upsert conflicts on the rowid. A key of several columns that holds such a column is refused when the copy is declared: SQLite matches no upsert target that names the alias of the rowid beside other columns, and the table keeps one row per value of that column, a narrower key than the stream's. Key the stream on that column alone, or drop its primary key.
- Deduplication also checks the stored types of the key and cursor columns, and refuses null keys and cursors.
- A change to a normal `append` or `overwrite` removes the index of the mode. Explicit constraints stay on the columns that the copy still has.
- A table of append history with repeated keys must be replaced with `overwrite_dedup` before incremental deduplication can start.
- When the stored definition of a table does not agree with the columns of the stream, or its reader view shows other columns, a load with `append` or `append_dedup` [evolves it](../../elt/README.md#shape-changes) before it reads. An `append_dedup` load that finds an open [reload](../../elt/README.md#resets) evolves nothing. It continues the reload, or, when the hidden table does not agree with the stream, starts it again with no checkpoint. The evolve drops no column that the stream lost: see [Kept columns](#kept-columns). When only the reader view does not agree, for example because the stream lost a column with no `NOT NULL`, `CHECK` or key, the evolve makes only the reader view again, unless it must empty a [returning column](#kept-columns). In each other case it makes the table again, and the indexes and triggers that a host made on the table go (a run). SQLite cannot change the type or the constraints of a column in place. Thus, in one transaction, the rows move, column by name, into a table of the new definition. That table takes the name of the table, with its index and its reader view. The code of this rebuild is a copy: see [Code copied from schema-drift](./docs/copied-table-rebuild-from-schema-drift.md). A value that its type or a `CHECK` refuses fails the load with a `StoredRowsRefusedError`, and the table stays as it was. A stored value of a list or an object whose [shape changed](./CONTEXT.md) does the same. The old values of a [returning column](#kept-columns) with another type or shape refuse nothing. Clear the copy to load it again: the clear empties the table, so the next load evolves an empty table and the source sends every row. A view of a host that compiled before the evolve and does not compile after it fails the load with `The evolve breaks the view <name>.`, and the table and its views stay as they were. An example is a view over the reader view that selects a column the stream lost. A view over the raw table that selects that column still compiles. To load again, change the view so it reads only columns that the new reader view shows, or drop it. A clear does not help, since the next load makes the same reader view without the column (a run). A `View` of the pipeline is left out of that check: the pipeline publishes it again after the pass, so a stream and its `View` can change in the same deploy.
- A load with `append` or `append_dedup` does not check the stored values of a column that stays in the stream and changes between `text` and `decimal`, or to a `decimal` of another precision or scale. SQLite stores each of them as plain `TEXT`, so the stored definition still agrees. The change of type alone replaces no old value: a run showed `x` in a column whose `data_type` is now `decimal`.
- A stream that declares `listsEveryRow` ([ADR 0052](../../elt/docs/adr/0052-a-stream-whose-every-sync-lists-every-row-declares-it-so-a-destination-can-load-it-again-from-its-upstream.md)) does not fail there, unless its copy loads with `append`, whose table keeps the rows of past syncs that the upstream may no longer hold. The evolve runs in a savepoint, and when the new definition refuses a stored value, by its type (`SQLITE_CONSTRAINT_DATATYPE`, or `SQLITE_MISMATCH` in an `INTEGER` key column, which is the alias of the rowid and skips the STRICT check) or a `CHECK` (`SQLITE_CONSTRAINT_CHECK`), the savepoint undoes it and the load reloads the stream into a hidden table, as an overwrite does. The checkpoint of every partition resets, so the source sends every row again, and each file again. When the stream ends with no failure, the hidden table replaces the table. It has only the columns of the stream, so each [kept column](#kept-columns) and each column that a host added goes (a run). The history keeps every row of the old table, also the rows of a partition the source no longer lists, which leave the table. When the evolve finds stored rows that break another constraint of the new definition, such as the key that the host declares, it fails the copy of every stream, since a reload would meet them again. Any other error of the rebuild fails the copy as SQLite gives it. With no open reload, a stored table whose rows fit the new definition evolves in place and keeps its checkpoint, as for any stream. In an evolve, a [returning column](#kept-columns) of another type or shape causes no reload (a run).
- The evolve never converts a nested column whose shape changed, or a scalar that became a list or an object, or the reverse. The type and the `CHECK` of the column can be the same for both shapes, so the load compares the declared shape with the recorded shape in `_elt_shapes`. A column with no recorded shape there also counts as changed (`src/nested-values.test.ts`, #10098). In an evolve, a [returning column](#kept-columns) of another shape starts empty, with no refusal and no reload (`src/kept-columns.test.ts`). In a load that evolves its table, for a column that never left the stream:
  - When a row holds a value of that column, the load refuses the stored rows, also when the value would fit the new shape. The `StoredRowsRefusedError` has the `refusal` `'type'` and names both shapes: `column parts is integer[] in the table, and is text[] in the stream`. The rows and the checkpoint stay.
  - When the stream declares `listsEveryRow` and its copy does not use `append`, the load reloads the stream into a hidden table in place of the failure, and the history keeps the old rows.
  - When the column is `NULL` in every row, or the table has no rows, the column takes the new shape in place. The rows and the checkpoint stay.
- An evolve that changes the storage type of a column, or that empties a returning column, changes or removes the value of each row that has one. Thus the evolve takes a commit number of the load, the [history](#commit-numbers-and-positions) keeps each such row as it was, and the row gets the number in `committed_in`. Its `_elt_row_hash` counted the old value, so it becomes null: a null hash matches no record, and the next commit that writes the row gives it a new version. A column that the table adds is null in each row, and a null value does not count in `_elt_row_hash`. Thus it changes no row. In an evolve, a column that the stream lost keeps its values in the raw table, so its loss changes no row either: see [Kept columns](#kept-columns).
- An overwrite does not evolve. When the stored definition or the reader view does not agree with the stream, it reloads the stream into a hidden table `_elt_next_<hash>`. The hidden table replaces the table and its reader view when the stream ends ([resets](../../elt/README.md#resets)). This is the swap. The new table has only the columns of the stream, so the column that the stream lost, each [kept column](#kept-columns) and each column that a host added goes. An overwrite that fails before the swap leaves the old table whole (`src/kept-columns.test.ts`). A view that reads the reader view reads the new rows when the new shape keeps the columns it reads: the rename into the table's name runs with `legacy_alter_table` on, so it does not parse that view while the reader view is gone. Otherwise the swap fails with `The swap breaks the view <name>.`, and the table and its views stay as they were, as for a view that reads the raw table.
- The writer of each target is in the reserved table `_elt_writers` ([target ownership](../../elt/README.md#target-ownership)).

Counts:

- The `count` of a committed copy is the number of accepted input observations, also deduplication no-ops.
- `deleted` is the number of accepted deletions, also keys that were not there.
- Neither count is the final number of rows.

### Kept columns

A [kept column](./CONTEXT.md) is a column that the raw table stores and the stream no longer has. An evolve keeps it, and a swap leaves it behind. See [ADR 0006 of elt](../../elt/docs/adr/0006-a-stream-whose-fields-change-keeps-its-rows-and-its-checkpoint.md). The tests are in `src/kept-columns.test.ts`, unless a bullet names another source. "A run" in this README is a run of the built package with Node.js 26.15.0 and SQLite 3.54.1 on 2026-12-25. The examples use the reader view `items`, its raw table `raw_items` and the column `note`.

These loads swap the table, so the lost column goes:

- **An overwrite whose table does not fit the stream**, for example because the reader view still shows the lost column. The two overwrite modes are `overwrite` and `overwrite_dedup`.
- **An `append_dedup` load that finds an open reload**, of the whole stream or of a partition. A run failed during the reload, and then the stream lost the column, so the hidden table no longer fits. The next run reloads the whole stream with no checkpoint, and swaps when the stream ends (a run).
- **An `append_dedup` load of a stream that declares `listsEveryRow`**, when a stored value refuses the evolve (a run).

An overwrite whose table and reader view fit the stream does not swap, for example when an earlier `append_dedup` load kept the column. It changes the rows by [difference](./CONTEXT.md), and the kept column stays. It replaces each row that has a value that a load wrote there, so none of these values stays in the raw table, and the [history](#commit-numbers-and-positions) keeps them (a run).

The next bullets are about a load that evolves its table. Only a load with `append` or `append_dedup` does so, and an `append_dedup` load only when it finds no open reload:

- **While the column is away**, the raw table keeps it, and the reader view, the catalog and a [reading](#commit-numbers-and-positions) do not show it. A reader that names it in the reader view gets the error `no such column: note` (a run).
- **A view of a host** that reads the column from the raw table keeps working (a run). A view of a host that reads it from the reader view fails the copy before it reads, with `The evolve breaks the view <name>.` The reader view and the rows stay as they were (`src/exact-cast.test.ts`).
- **A row that a load writes while the column is away** holds `NULL` in it. An `append` load adds rows and changes none, so the old rows keep their values. When an `append_dedup` load replaces a row, the history keeps the value that the row had. A reload in place, such as after a `RESET` of an `append_dedup` copy, does the same for each row that it replaces.
- **A returning column** is a kept column that the stream has again. With the same type and shape, readers see its stored values again. With another type or shape, the column starts empty in the stored rows, and a position before it left still reads the old values. `text`, `date` and `decimal` are different types here, although SQLite stores each as `TEXT`. `integer` and `int64` are the same type.
- **When the table has no reader view**, for example because a person dropped it, the load cannot know that the column was away. It then treats the column as one that never left, so an old value that the new type refuses fails the copy with a `StoredRowsRefusedError`. An `append_dedup` copy of a stream that declares `listsEveryRow` [reloads](#columns) in place of the failure (runs).
- **The stored name tells a returning column**, not the field. For example, the field `unit price` leaves the stream, and later a new field `unit-price` arrives. Both have the stored name `unit_price`, so the new field shows the stored values of the old one (a run). SQLite compares names without ASCII case, so `note` that comes back as `Note` is the same column, and readers see the new name.

### Add a column to the raw table

A host can add a column of its own to a raw table with `ALTER TABLE`. The reader view does not show it. A swap leaves it behind.

- **An ordinary column** is a kept column. A load that evolves its table keeps the column and its values. When the column has a `DEFAULT` or `NOT NULL`, the evolve makes the table again with only the name and the type of the column, so these go (a run with `append_dedup`; [source](./src/sqlite-table.ts)). A row that a later load adds holds `NULL` in it. So does a row that an `append_dedup` load replaces, and the history keeps the value.
- **An overwrite** keeps an ordinary column only when the table fits. SQLite keeps the text of the column as the host wrote it, and the load compares that text. `ALTER TABLE raw_items ADD COLUMN "mine" TEXT`, with the name in double quotes and no constraint, fits. Then a row that the overwrite leaves as it is keeps its value, because the row hash does not count the column. `ADD COLUMN mine TEXT` does not fit, so the overwrite swaps in a table without the column. After an evolve made the table again with the column, the table fits (runs).
- **A generated column** is not a kept column, because SQLite computes its value. With no open reload, the next load makes the table without it, also when the source sends no new row (runs of a `VIRTUAL` column with `append`, `append_dedup` and `overwrite`). When a view of a host reads the generated column, each such load fails until the host changes or drops the view: with `The evolve breaks the view <name>.` for `append` and `append_dedup`, and with `The swap breaks the view <name>.` for `overwrite` (runs).
- **A stream field with the name of the host's column** takes its place. When an ordinary column has the same type as the field, readers of an `append_dedup` copy see the value that the host wrote in each row until a load replaces the row. For a generated column, readers see only values of the stream, and `NULL` in a row that no load wrote since (runs).

### Remove a kept column by hand

The raw table keeps a column until a swap leaves it behind or a person removes it. Remove it after a load has made the reader view without the column, and while no pass runs:

```sql
UPDATE raw_items SET _elt_row_hash = NULL WHERE note IS NOT NULL;
ALTER TABLE raw_items DROP COLUMN note;
```

The `UPDATE` is necessary because a row that no load wrote again keeps a [row hash](./CONTEXT.md) that counts the removed value. Without it, when the column comes back and the source sends the same rows, an `append_dedup` load with no open reload succeeds but skips them, and the column stays `NULL` in them. A later `RESET`, or a later overwrite of a table that fits, does not repair them either while the source sends the same values (runs, #11003).

A record with a changed value can repair its row, also without the `UPDATE` (runs):

- **An `append_dedup` load with `replace`** and no open reload repairs the row when any value of the record differs.
- **An `append_dedup` load with `cursor_newer`** and no open reload repairs the row when the record has a greater cursor. With the same cursor, the load skips the record, also when another value differs.
- **A `RESET` of the whole stream, or an overwrite of a table that fits**, repairs the row when any value of the record differs, with each dedup policy, also when the cursor is the same.

With the `UPDATE`, the load decides when the values come back (runs):

- **`append_dedup` with `replace`** and no open reload: when the source sends the same row again.
- **`append_dedup` with `cursor_newer`** and no open reload: when the source sends the row with a greater cursor. With the same cursor, the column stays `NULL` in the row, also when another value differs. `cursor_newer` is the default for a stream that does not define its own cursor.
- **A `RESET` of the whole stream, or an overwrite**, writes the value of each row that it sends, with each dedup policy.

Also know these facts:

- **SQLite refuses the `DROP COLUMN`** while a view, an index or a trigger reads the column, for example with `error in view items after drop column: no such column: "note" - should this be a string literal in single-quotes?`. This is also so for the reader view, before a load made it again. First drop each view, index and trigger of a host that reads the column (runs).
- **A [nested column](./CONTEXT.md)** needs no other step. The evolve that kept it removed its `CHECK`. It can come back with another shape (a run).
- **The values that only the raw table held are gone**, also for earlier positions. When the column is back, a position before the removal reads the old value from the history only in a row that a load replaced or deleted after that position and before the removal. In each other row it reads `NULL`: for example, in a row that no load replaced, in a row that a load replaced only after the removal, and at a position between the commit that replaced the row and the removal (runs with `append_dedup`, with each dedup policy, with and without the `UPDATE`).

## Files

SQLite takes the `text().from(file).parse(parser)` and `text().from(file.store(storage))` declarations. See [stored files](../../elt/README.md#stored-files-and-document-parsing) in elt. Parsed content is `TEXT`, and so is the ref of a stored file. A plain `blob()` column stores an inline `BLOB` value.

`destination.files()` gives a [database file storage](../../elt/README.md#files-in-the-database) in the file of the destination: a copy gives it to `.store()`, and a `DocumentText` reads each file from it. Make one and dispose it after the last run that uses it: `await using files = destination.files()`, then `.store(files)` and `new DocumentText({ parser, files, column })`. A destination of `:memory:` refuses it.

- The table is the reserved `_elt_files`, a `STRICT` rowid table: `"scope" TEXT`, the SHA-256 of the scope; `"name" TEXT`, the SHA-256 of the bytes and the short source extension; `"n" INTEGER`, the place of the chunk from 0; and `"bytes" BLOB`, at most 4 MiB. The key is `("scope", "name", "n")`. The table is in the warehouse declaration that the host applies; the storage checks it once, when it connects, and throws `SchemaDriftError` when it is missing or stale.
- The ref is `<scope hash>/<name>`. The description of the ref column in the catalog begins with the `reference` of the storage: "Name of a copy of the source file bytes in table _elt_files of this database: the SHA-256 of its scope, a slash, and the SHA-256 of the bytes with a short source extension. Kept only while a row references it. Not the source file name, a URL or extracted text."
- The storage holds one connection to the file from its first call to its dispose, opened as each writer of the file is. A connect that fails is not kept, so the next call connects again.
- A file of one chunk is one `INSERT … ON CONFLICT ("scope", "name", "n") DO NOTHING` under the name of its bytes. A longer file writes its chunks under a pending name, and one `UPDATE` renames them when the scope has no file of that name. Each statement commits on its own, before the rows that name the file commit. The reconcile keeps each file that a row of the target, of its history or of the hidden target of a reload names.
- A ref that the table does not hold fails the row of a `DocumentText` with `Table _elt_files has no stored file <ref>. Reload the copy that stored it to store the file again.`, unless the row has a text that the same parser made ([elt ADR 0053](../../elt/docs/adr/0053-a-computed-refresh-keeps-an-output-whose-input-its-rule-cannot-identify-now.md)).

## Locks and commits

- The SQLite file has a [write-ahead log](./CONTEXT.md). Each connection of the destination that writes the file opens it with `open` of `@zukhruf/sqlite-open`, whose journal is `WriteAheadLog`, and waits up to 30 seconds for the commit of another connection.
- A host opens the file with `open(path)`. An up-to-date `warehouse.apply` takes no write lock, and `open` waits 5 seconds by default. A host connection that writes while a load commits gives a longer timeout: [Write the file while a load writes it](./docs/recipes/write-the-file-while-a-load-writes-it.md).
- Readers never wait for a commit, and a commit never waits for readers.
- SQLite deletes the `-wal` and `-shm` files when the last connection closes, and a reader makes them again. Thus a reader opens the file only from a folder that it can write. A reader that cannot write the folder fails with `SQLITE_READONLY_DIRECTORY` (1544, "attempt to write a readonly database").
- The `sqlite3` that macOS ships in `/usr/bin` (3.54.0) cannot open the file with `-readonly` after the last writer closed it, even from a folder that it can write. It fails with "unable to open database file (14)". While a connection is open, it reads. Use `node:sqlite` with `readOnly: true`, or a current `sqlite3`, such as Homebrew's 3.54.1.
- The destination sets no file mode. The host makes the file, usually when it applies the warehouse, and decides its mode; SQLite gives the `-wal` and `-shm` files the mode of the file. The file holds the checkpoints of every copy beside its rows, so a host that wants it owner-only makes it with mode `0600` ([ADR 0014](./docs/adr/0014-each-connection-opens-the-file-with-a-plain-write-ahead-log.md)).
- A connection that stops during a commit leaves only the committed rows. The next reader reads them at once, with no recovery step.
- A connection waits up to 30 seconds for the commit of a different connection.
- SQLite takes no lock other than its transactions. Loads into one file run side by side. The [checkpoints](#checkpoints) fence the older of two runs of one copy.
- No transaction stays open between commits, as in Postgres.
- `prepare` refuses, evolves and stages. In each sync mode, it refuses the target of a different writer, and a relation with the name of the reader view that is not a view as a load makes it. It also refuses stored rows that a deduplicating load cannot keep. For a load with `append` or `append_dedup`, it [evolves](#columns) a table that does not agree with the stream, unless an `append_dedup` load finds an open reload.
- Each commit is one write transaction. The first commit also makes the table, the index of its mode, its reader view, its descriptions and its writer. An evolve makes the reader view again before the load reads, and a swap makes it again when the stream ends. A full refresh commits one time, when its stream ends. Thus an overwrite replaces the rows of the table in that one commit, and a reader never sees a part of it.
- Other writers of the file wait only for a commit. A stream that fails before its first commit leaves no row. An evolve stays, because its transaction commits before the load reads: after such a failure, the reader view has the columns that the stream had in the failed run (`src/kept-columns.test.ts`).
- Each stream stages its operations in a `TEMP` table that only its connection sees. The commit of a different stream never publishes them, and a crash leaves nothing.
- A commit merges the staged operations of one stream into its table, by the dedup policy of the copy. Under `replace`, the result is the same as when the operations apply one at a time: a staged `DELETE` removes its key, only the records after the last `DELETE` of a key count, and the last record wins. Under `cursor_newer`, the records and deletions of a key compete by cursor: the greatest cursor wins, and the first one staged on a tie. A deletion that wins removes the stored row only when its cursor is greater than the cursor of the row, as a record replaces the row only then ([ADR 0032 of elt](../../elt/docs/adr/0032-a-deletion-older-than-the-stored-row-deletes-nothing.md)).
- `:memory:` is possible only for a full refresh. The database of the run is gone when its handle closes, so it cannot keep incremental progress.

## Commit numbers and positions

Each commit in the SQLite file has a number. A reader that compares the file at two times can find the positions where no pass is half done, as a Kafka consumer reads up to the last stable offset.

- The table `_elt_commits` has one row for each commit: its `number`, its `load` and its `committed_at`. SQLite writes one transaction at a time, so the numbers follow the order of the commits, also across connections.
- The table `_elt_loads` has one row for each load: its `connector` (the name of the connection) or its `dataset` (the name of a [computed dataset](#declare-a-computed-dataset)), its `opened_at`, and its `closed_at`, which is null while the load is open. A load of a connection opens when a pass starts to load, and closes when the pass ends. A load of a computed dataset opens when a refresh starts, and closes when the refresh ends, also when a stop or a failure ends it.
- A connection runs one pass at a time, and a computed dataset runs one refresh at a time. Thus when a load opens, it closes each load of the same connection or dataset that is still open: the process of that pass or refresh ended first. A closed load cannot commit. A load with no commit changes no position.
- A commit into a [hidden table](./CONTEXT.md) shows nothing to readers. When the stream ends, one more commit gives its rows to the table, and readers see them from that commit on.
- An overwrite and a reload replace the rows of the table by [difference](./CONTEXT.md). The difference compares the rows as multisets, so it needs no key. On each side, each row gets a number k among the rows with the same `_elt_row_hash`, and the k-th copy of some values matches the k-th copy of the same values on the other side:
  - A row with a match stays as it is, with its commit and its `loaded_at`.
  - A row of the table with no match goes into the history and leaves the table.
  - A new row with no match enters the table with the number of the commit.
- An overwrite applies the difference in its one commit, to the records that it staged. A reload applies it, to the rows of its hidden table, in the commit at the end of the stream. The table keeps its indexes, its triggers and its reader view. When the table or its reader view does not agree with the stream, a reload of the whole stream puts the hidden table in its place, and every row of the table goes into the history. A [kept column](#kept-columns) that the reader view does not show causes no such swap: it stays in the table, and the rows that enter hold `NULL` in it.
- The table `_elt_epoch` keeps the epoch, an id that names the numbering. The first load writes it. A file that is made again, or a numbering that an apply with `rows: 'replace'` made again, starts a new epoch.
- `destination.positions(after?)` gives the positions after the position `after`, in ascending order, or all positions. A position is `<epoch>:<number>`. It names the last commit of a closed load, when no other load has commits before and after it. With no `after`, it gives each position from [min valid](#retention) on. When `after` is of a different epoch, is after the newest commit, or is older than min valid, `positions` gives `{ expired }` with the reason. It opens the file read-only.
- A clear that empties a table is a load of one commit. It does not close the open loads of its connection.
- Each table has a [history](./CONTEXT.md) `_elt_history_<hash>`, which the table `_elt_histories` names. Before a commit changes or removes a row, it copies the row into the history, with `replaced_in`, its own number. This occurs for a deduplicated row with different values, a `DELETE`, a row of a reset partition that its reload does not bring again, a row that an overwrite or a reload does not bring again, the rows of a table that a reload of a different shape replaces, a row with a value in a column whose storage type an evolve changes or that an evolve empties, and an output row of a computed dataset that a refresh changes or deletes. A commit into a hidden table copies nothing. Before the history keeps a row, it takes each column of the table that it does not have, also a [kept column](#kept-columns) and an ordinary column that a host added, but not a generated column. It does not drop a column. A field with the name `replaced_in` gets a different column name.
- A file that a row of the history refers to stays, in the SQLite file and in a [file storage](../../elt/README.md#local-files): the values that the destination gives the file storage to keep include the values of the history.
- The history gets the columns of the table when it is made. SQLite cannot add a column with the name `rowid` or `oid` to a table. Thus when a stream adds a field with one of these names later, a commit that keeps a row in the history fails. Delete the SQLite file to load it again.
- A reset of a partition reloads the partition into the hidden target (`_elt_reloads` names the partitions of an open reload). When the stream ends, the rows of the partition that the hidden target does not have go into the history, the rows that it has again stay with their commits, and its new rows enter. An overwrite replaces the whole table, so its reset of a partition empties the partition at the next commit, and the history keeps its rows.
- `destination.reading(position?)` gives a [reading](./CONTEXT.md) of the file as of the position, or as of the newest position: `{ sql, position, at }`, where `sql` is a read-only `DatabaseSync` in one read transaction and `at` is the time of the commit. Dispose the reading to close it. A position of a different epoch, after the newest commit, or older than [min valid](#retention), gives `{ expired }`. A commit number that `positions` does not list, for example a commit inside a pass, makes `reading` throw a `TypeError`, as a string that is not a position does: a reading there would show a part of a pass. A position that `positions` listed stays a position, because no later load can have commits before and after it.
- As of a position before the newest commit, each table, its reader view and each view of the file show the rows that the commit of the position left. A column that a later commit added is `NULL`. When a [returning column](#kept-columns) is back with the same type and shape, a position from while it was away shows the value that the raw table kept, and `NULL` in a row that a load wrote in that time (`src/kept-columns.test.ts`). The sync history keeps no versions, and a read of it fails. A stored view that names a table as `main.<table>` makes the reading fail, because that name shows the table as it is now.
- At each position, also the newest, each table of a reading shows the external schema of its stream: its columns and `loaded_at`, or the columns of a computed dataset. Thus a reading shows the same columns at each position. For a table that a copy loads, they are the columns that its reader view shows now. Thus a reading shows a [kept column](#kept-columns) only when the raw table has no reader view, for example because a person dropped it (a run). A stored view that reads `committed_in`, `_elt_row_hash` or a kept column of a table fails when it is read as of a position before the newest commit.

- `asOfSelect(database, name, position, { schema })` gives the `SELECT` that reads one target as of a position. `name` is the reader name, such as `prices`, and the `SELECT` reads its raw table `raw_prices`: the rows of the table with `committed_in ≤ P`, and the rows of its history with `committed_in ≤ P < replaced_in`, with the columns of the external schema. When the raw table has no reader view, for example because a person dropped it, the `SELECT` gives each column of the raw table but the internal ones, so also each [kept column](#kept-columns) (a run). A reading uses the same `SELECT` for its `TEMP` views. `schema` names the SQLite file where `database` attached it, `main` by default. Thus a reader can copy a table as of a position into a database of its own. It checks the position as `reading` does, so run the `SELECT` in the same read transaction. See [Read the file as of a position](./docs/recipes/read-the-file-as-of-a-position.md).
- `asOfDefinitions(database, { schema, position, prefix })` gives the `CREATE TEMP VIEW` statements of the [views of a position](./CONTEXT.md) of the file that `database` attached as `schema`, or `{ expired }` as `asOfSelect` does. Thus one connection reads several files as of a position each, with no copy. Each table, reader view, view and table of the sync history is the view `<prefix>_<name>`, for example `mail_messages`:
  - A table reads as `asOfSelect` reads it.
  - A stored view names the views of the position in place of its tables and views. SQLite's own `ALTER TABLE … RENAME` maps the names, in a database of its own with a table of the same columns for each name. A stored view that reads a table with no view of the position, for example `catalog`, fails when it is read.
  - A table of the sync history fails when it is read, and so does each view over it.
  - A view reads the file when it is read, so a later commit changes nothing in it. When the retention deletes history that the position reads, or the file is made again, each read of a table fails with the reason: in the same statement, the view compares the epoch and min valid of the file with the position.
  - The views fail through the SQL functions of `asOfFunctions`. Register each one on the connection: `database.function(name, implementation)`.

### Retention

The history keeps each position readable for the retention of the destination, as Delta Lake keeps its log:

```ts
new SQLiteDestination({
  path: 'import.sqlite',
  retention: Temporal.Duration.from({ days: 30 }), // the default
});
```

- In each commit, let W be the newest position whose commit is older than now minus the retention. The commit deletes each history row with `replaced_in ≤ W`. It sets min valid, the column `min_valid` of `_elt_epoch`, to W. This is the `MIN_VALID_VERSION` of SQL Server change tracking.
- Min valid is a position, and it never passes the newest position. Thus a pass that stays open longer than the retention does not expire the position before it.
- A position older than min valid is expired: `reading`, `positions` and `asOfSelect` give `{ expired }` with a reason that names the retention.
- A file in a [file storage](../../elt/README.md#local-files) that only the deleted history rows refer to goes when the stream of its table next commits.
- The same commit deletes each row of `_elt_commits` with a number less than W, and each closed load of `_elt_loads` that has no commit left. W is a position, so each load with a commit before W ends at or before W. The row of W stays, because a reading as of W gives its `committed_at`. A `committed_in` of a row is only compared with numbers, so it needs no row in `_elt_commits`. An open load stays, also when it has no commit yet.
- A retention that is less than zero throws a `RangeError`. A retention in months or years throws a `RangeError` of `Temporal`, because their length depends on the date.
- A clear forgets the rows that it removes. Its commit C sets min valid to C, and `expired_by` to `clear`: each history row with `replaced_in ≤ C` goes, so the history of the cleared table keeps none of its rows. The clear deletes rows, not columns, so a [kept column](#kept-columns) stays in the raw table (a run). A position before C gives `{ expired }` with a reason that names the clear. The same commit deletes the rows of `_elt_commits` and `_elt_loads` that the retention deletes.
- After the copies, a clear removes the rows and parts of a [computed dataset](#declare-a-computed-dataset) whose input is gone or changed, in one commit that expires each position before it, so its history keeps none of them. It asks the rule for nothing ([ADR 0063 of `@eltjs/elt`](../../elt/docs/adr/0063-a-clear-removes-what-the-derived-datasets-made-of-the-rows-it-removes.md)).

## Checkpoints

The destination keeps the [checkpoints](../../elt/README.md#checkpoints) of its incremental copies in its own file, in the tables `zukhruf_checkpoints` and `zukhruf_checkpoint_states` of a `CheckpointStore` of `@zukhruf/checkpoint` over a `SqliteDatabase` of `@zukhruf/database/sqlite`, on the connection of each load. See [ADR 0011](./docs/adr/0011-the-checkpoints-are-kept-in-the-file-of-the-destination-on-the-connection-of-the-load.md).

- A stage's merge runs in the store's `BEGIN IMMEDIATE`, as a savepoint, so its rows and its checkpoint commit together, exactly once.
- No lock keeps a copy. A second run of a copy claims its checkpoint, and the older run's next commit throws `CheckpointFencedError` and writes nothing.
- `isReserved` names the two tables, so a reader that follows the data of a file skips them, as it skips the tables of `_elt_`.
- The store makes the two tables at its first operation; the [warehouse](#the-warehouse) declaration does not hold them.

## Sync history

`SQLiteSyncHistory()` records each pass in the SQLite file that its connection loads, beside the data. See [sync history](../../elt/README.md#sync-history) in elt.

- It records only connections with a SQLite destination, and it refuses other connections when the pipeline validates. The destination must be a file, not `:memory:`.
- Its tables are `_elt_sync_attempts`, `_elt_extraction_coverage`, `_elt_stream_upstreams`, which holds for each stream the time that it is current as of and the last recorded [answer of its source](../../elt/README.md#how-current-a-stream-is), and `_elt_connection_streams`, which holds the streams that each connection copies.
- Those tables, `_elt_derived_status`, `_elt_derived_lineage` and the views `sync_attempts`, `extraction_coverage`, `sync_status`, `stream_status` and `derived_status` are in the [warehouse](#the-warehouse) declaration, which the host applies. `install()` checks it in each file, and throws `SchemaDriftError` when an object is missing or stale; then it writes the descriptions of those views and of the [catalog](#the-catalog), and records the streams that each connection copies now. `stream_status`, and the `current_as_of` of `sync_status`, regard only those streams ([ADR 0055 of elt](../../elt/docs/adr/0055-the-status-of-a-connection-regards-only-the-streams-that-it-copies-now.md)).
- `derived_status` has one row for each [view](#declare-a-view) and [computed dataset](#declare-a-computed-dataset) of the file: whether it waits for its inputs, refreshes, is current, failed or was skipped because the dataset `skipped_by` failed, its `as_of`, when its last refresh that ended began to read, and for a computed dataset how many inputs it read, computed, found empty, failed on or has still to compute (`pending`, which each commit of a refresh lowers), and the fingerprint of its `rule`. The rules are those of [elt-postgresql](../postgresql/README.md#derived-status). The pipeline calls `install()` before each run and watch. A table or view of another shape makes `install()` refuse the file until the host applies the declaration again; with `rows: 'keep'` the history stays.
- `new SQLiteSyncHistory({ soleWriter: true })` is for a host that knows that no other process runs a pass of its connections, such as the leader of the flight of a connection. Its install records as `failed` each pass of those connections that started and never ended, because the process that ran it ended first. Airbyte also fails the unfinished jobs of a connection before it starts the next. With no `soleWriter`, such a pass stays `running`, because a different process can still run it. See [ADR 0006](./docs/adr/0006-a-sole-writer-fails-the-passes-it-finds-unfinished.md).
- In `stream_status` and `extraction_coverage`, `target_table` is the reader name. In `extraction_coverage`, `target_exists` tells whether that view is in the file.
- `readPassStatus(path)` gives the latest pass of a SQLite file and the latest outcome of each stream of each connection, with the name of the connection. When several connections load the file, their latest passes show as one pass. It is `running` when one connection runs. Else it is `cancelled` when one pass stopped, `succeeded` when all passes succeeded, `failed` when all passes failed, and `partial` in all other cases. It starts with the first pass and completes with the last. Its error has the error of each pass that did not succeed, one on each line. Its failure type is `config` when one pass has a `config` failure. Its last success and its `current_as_of` are the earliest of the passes, or null when one pass has no value. Each stream has the error of its latest attempt when its copy failed or was partial in that attempt: the error of each failure, one on each line. A running, succeeded or cancelled stream has no error, so a later attempt that loads the stream clears it. Each stream has its `currency`: `live`, `periodic` or `stopped`, the time that it is current as of, and the app of a stopped one. It is null until the stream loaded once. When no file is at the path, it gives no pass and no streams. See [ADR 0008](./docs/adr/0008-a-file-that-several-connections-load-shows-one-pass.md).
- `readDerivedStatus(path)` gives a `DerivedStatuses` of @eltjs/elt from `derived_status`: `{ complete, datasets }`. `datasets` has a `DerivedDatasetStatus` for each view and computed dataset of the file, by name, and `complete` is true only when there is at least one dataset and each one is complete. The `complete` of a dataset answers whether every derived row is made: the `state` is `current`, and for a computed dataset no row `failed` and none is `pending`. A rule that fails on one row leaves the dataset `current`, so ask `complete`, not `state`. A computed dataset has its counts once a refresh counted its inputs, and `rule`, the `fingerprint()` of its rule in the last refresh that ended `current` and compared the rows, also when it has no rows. `rule` is null before such a refresh, and for a dataset that no rule makes, such as the keyword index of a vectorizer. A dataset whose view or table is gone is left out, unless it waits, failed or was skipped: a dataset that the pipeline no longer declares keeps its old row. When no file is at the path, no run used the warehouse yet, or another version made its history, it gives `{ complete: false, datasets: [] }`.
- `readDerivedStatus(path, { of: ['queries'] })` gives only the named datasets and all that they read, at any depth, each with the names that it `reads` and its `fingerprint`, and in `missing` each name that no refresh recorded or whose relation is gone. The pipeline keeps them in the table `_elt_derived_lineage`, which is not for readers. See [Derived datasets of a destination](../../elt/README.md#derived-datasets-of-a-destination) and [ADR 0065](../../elt/docs/adr/0065-the-pipeline-records-what-each-derived-dataset-is-made-from.md) of elt.

## Reserved names

The destination and its sync history own each table, index and view whose name starts with `_elt_`, in any case, the two tables of the [checkpoints](#checkpoints), `zukhruf_checkpoints` and `zukhruf_checkpoint_states`, and `zukhruf_schema_drift`, the ledger that `@zukhruf/schema-drift` keeps in each file it applies a declaration to. Examples are `_elt_writers`, `_elt_descriptions`, `_elt_commits` and the sync history's `_elt_sync_attempts`. A stream, a view or a computed dataset never has such a name, and `publishSQLiteViews` refuses one. A reader that follows the data of a file, such as a changefeed, skips these tables with `isReserved(name)`:

```ts
import { isReserved } from '@eltjs/elt-sqlite';

for (const event of batch) if (!isReserved(event.table)) await accept(event);
```

## The catalog

The view `catalog` lists each described view of the SQLite file and its described columns, with their descriptions. It lists no table, so a raw table and a [kept column](#kept-columns) are not in it. `catalog` is its declaration: the view and `_elt_descriptions`, the table of the descriptions. The [warehouse](#the-warehouse) declaration holds it, so a host that applies `warehouse` applies it too. The sync history writes the description of the view in each file that its connections load, and `installSQLiteCatalog({ path })` in a file that no pipeline loads; both check the declaration first.

A file that only takes views that the host publishes, and that no pipeline loads, needs only the catalog. Its host applies `catalog` alone, so the file holds no table of a load:

```ts
import { open } from '@zukhruf/sqlite-open';

import {
  catalog,
  installSQLiteCatalog,
  publishSQLiteViews,
} from '@eltjs/elt-sqlite';

{
  using database = open(path);
  catalog.apply(database, { rows: 'keep' });
  publishSQLiteViews(database, { views });
}
installSQLiteCatalog({ path });
```

## Declare a view

```ts
import { View } from '@eltjs/elt-sqlite';

const unread = new View({
  into: sqlite,
  name: 'unread_count',
  description: 'How many messages each chat has that the user did not read.',
  columns: {
    chat: 'The chat.',
    n: 'Number of messages that the user did not read.',
  },
  sql: 'SELECT chat, count(*) AS n FROM messages WHERE read = 0 GROUP BY chat',
});
```

Give the view to the pipeline in `derived`. `sqlite` is the `SQLiteDestination` of the copies.

- `view.columns` gives the name of each column with its description, as declared. The object is a frozen copy.
- A view names no inputs. Its SQL reads them. See [ADR 0001](./docs/adr/0001-a-view-names-no-inputs.md).
- The view refreshes after the derived datasets that its SQL reads, wherever they are in `derived` ([elt ADR 0060](../../elt/docs/adr/0060-the-pipeline-orders-its-derived-datasets-by-what-they-read.md)). SQLite tells which ones: the view prepares its SQL on a read-only connection, with a TEMP table in the place of each view and table that the other datasets make in the same file, and an authorizer hears each name that SQLite resolves (`src/sqlite-reads.ts`). So the name of a CTE is not a read, a name in another case is, and a dataset of another file is not, whatever its name. A read through a stored view that the pipeline does not declare counts too. A `View` and a `ComputedDataset` declare their columns, so a view tells that it reads them before they are in the file. Any other table that the SQL reads must be there: until then, the view refreshes after the dataset that makes the first missing one.
- elt cannot see that the view reads a dataset in the cases below. The view can then refresh before the dataset, and a computed dataset that reads the view can keep rows of an earlier refresh. Write the bare `<name>`, and give each CTE a name of its own: then the first three cases do not occur. A right order in `derived` helps too, but not while a dataset before the two cannot tell what it reads.
  - A CTE that has the name of another dataset reads `main.<name>`.
  - The SQL reads no column of the view `main.<name>`, as `SELECT count(*) FROM main.<name>`.
  - A column has its schema and the table does not, as `SELECT main.<name>.id FROM <name>`.
  - A stored view that the pipeline does not declare has a CTE with the name of a dataset, or reads no column of a `View`.
  - The host replaces a stored view that the pipeline does not declare while the process runs.
- A CTE with the name of a dataset, of which the SQL reads no column, counts as a read of that dataset. A list in a right order still refreshes in a right order.
- The view appears when its query compiles. Thus a reader never finds a view that fails.
- While the SQL reads a raw table or a reader view that a copy of the pipeline has not made yet, the view waits. It appears at the refresh after that copy loads.
- While the SQL reads a relation of a dataset of `derived` that still waits, the view waits too, as dbt skips a model whose upstream model was skipped. Such a relation is a view, a table or view of a computed dataset (`<name>`, `raw_<name>` and those of its parts), or one that another kind names in `relations`, such as the FTS5 table `docs_passages_fts` of a keyword index. Both appear at the refresh after the copy loads.
- While a view waits, the file has no view of its name: the refresh drops the view that an earlier declaration made, as dbt drops a model's relation. Thus a view that reads it waits too, and never reads the columns of the old declaration.
- Any other error of the query, for example a misspelled table, is a dataset failure. It fails the run with the error of SQLite.
- The columns must be the same as the columns that the query gives, and the catalog lists them with their descriptions.
- The SQL can read the view of a computed dataset.
- A refresh that changes nothing does not change the schema of the SQLite file.

## Declare a computed dataset

```ts
import { DocumentText } from '@eltjs/elt';
import { ComputedDataset } from '@eltjs/elt-sqlite';

const text = new ComputedDataset({
  into: sqlite,
  name: 'document_text',
  description: 'The text of each stored document.',
  from: [documents],
  compute: new DocumentText({
    parser: () => parser,
    files,
    column: 'documentRef',
  }),
});
```

`documents` is the target of a copy, and `from` can name more than one. The rule reads each row that those copies loaded. See [Write a rule](../../elt/README.md#write-a-rule) in elt.

`from` can also name a `View`, which refreshes before the computed dataset. Then the rule reads each row that the view gives, as a dbt model reads the model that it refs. For example, a view keeps the latest version of each record, and the computed dataset reads only those rows. While the view waits for its tables, the computed dataset waits too, and keeps the output rows that it made. A clear at that time removes them all ([elt ADR 0063](../../elt/docs/adr/0063-a-clear-removes-what-the-derived-datasets-made-of-the-rows-it-removes.md)).

A computed dataset keeps one output row for each key, in the table `raw_<name>`. Readers query the view `<name>`:

| Column       | Holds                                                                                                          |
| ------------ | -------------------------------------------------------------------------------------------------------------- |
| the key      | the key of the input, with the name that the rule gives, for example `ref`                                     |
| `input_hash` | the SHA-256 of the input                                                                                       |
| `rule`       | the rule identity, for example the parser of the format. `unsupported` when the rule does not handle the input |
| `status`     | `computed`, `empty` or `failed`                                                                                |
| `error`      | why the rule failed, or `NULL`                                                                                 |
| rule columns | the columns of the rule, for example `content`: `TEXT`, `BLOB`, `INTEGER`, or a vector as a `BLOB`             |

A vector column keeps the bytes of `toSql` of `@zukhruf/vectors/sqlite`: float32 values, little-endian, the form that sqlite-vec reads. `fromSql(Vector, bytes)` of the same package reads them back. An integer column keeps an `INTEGER`. See [Write a rule](../../elt/README.md#write-a-rule) in elt for the kinds of rule columns.

At each refresh, the computed dataset compares the inputs with the output rows. See [ADR 0002](./docs/adr/0002-a-computed-dataset-keeps-one-output-row-for-each-key.md):

- It computes each key that is new, or whose input or rule identity changed. A key that is due takes the stored `computed` or `empty` output of another key with the same input hash and rule identity, and the rule runs once for the keys that share them (elt [ADR 0039](../../elt/docs/adr/0039-a-stored-output-answers-every-key-of-its-input-hash-and-rule-identity.md)). The refresh after the passes also computes each key whose status is `failed`, once for each pass ([ADR 0007](./docs/adr/0007-each-pass-tries-an-input-at-most-once.md)).
- It deletes each output row whose key no input has any more.
- It keeps an output row when the rule stops handling its input.
- It keeps a `computed` or `empty` output row when the rule cannot identify its input now, the input is the same, the position below holds the rule's `fingerprint()` of now, and no later refresh wrote the row. So a text survives an unplugged disk. A new parser with a missing file, and each refresh of a dataset that reads a `View`, compute the input, which fails. See [elt ADR 0053](../../elt/docs/adr/0053-a-computed-refresh-keeps-an-output-whose-input-its-rule-cannot-identify-now.md).
- The calls of the rule run side by side. Each hands its rows to the refresh's writer, which commits the rows of every call that ended during its previous commit in one transaction, so readers see the output rows land in groups. See [ADR 0003](./docs/adr/0003-each-rule-call-commits-as-it-settles.md) and [elt ADR 0041](../../elt/docs/adr/0041-a-computed-refresh-frees-a-call-after-its-compute-and-one-writer-commits-the-rows-in-groups.md).
- When the declaration of the raw table changes, the refresh makes the table again. See [ADR 0004](./docs/adr/0004-a-changed-declaration-makes-the-table-again.md).
- The refresh gives the rule only the columns in its `reads` that each relation has.
- When `from` holds only tables, a refresh that ends `current` keeps its position in `zukhruf_checkpoints` of the dataset's file: the consumer group is the dataset's name, the stream is the SHA-256 of its declaration, and the partition is `'0'`. The position holds the rule's `fingerprint()` and its `reads`, the identity of each table, history and view of the dataset, and for each table of `from` its file, the epoch of that file, the newest commit of that file, taken before the read, and the identity of its raw table and history. It also holds the epoch of the dataset's file and the newest commit of that file after the last write, the mark of the outputs. The identity of a relation is the rowid of its row in `sqlite_schema`. The next refresh is `current` at once, with its counts as they were, when the fingerprint and the `reads` are the same, each of those relations has the same identity, each input's file has the same epoch and its mark is not before the file's `min_valid`, and so for the dataset's file, no input row has a `committed_in` after its mark, no history row of an input has a `replaced_in` after it, no refresh of the dataset, of any program, committed after the mark of the outputs, and the refresh is not the one after the passes while the dataset has `failed` rows. Otherwise it compares every input. A `View` in `from` keeps no log of its changes, so such a dataset compares every input at each refresh. See [ADR 0013](./docs/adr/0013-a-computed-refresh-keeps-its-position-and-skips-while-no-input-changed.md). The position, its claim and commit, and the skip rule are `refreshComputed`'s in @eltjs/elt ([elt ADR 0046](../../elt/docs/adr/0046-a-computed-refresh-keeps-a-consumer-position-over-the-change-log-of-its-inputs.md)); the destination gives it the change log of its inputs.

A refresh is a load in `_elt_loads`, so a [reading](#commit-numbers-and-positions) shows the computed dataset as of a position, as it shows a table that a copy loads:

- Each transaction of the refresh that changes a row takes one commit number. A transaction that changes no row takes none. No commit inside a refresh that is open is a position.
- The raw table has the columns `committed_in` and `_elt_row_hash` after the columns of the rule. A computed dataset has no `loaded_at`. Its external schema is the key, the engine columns and the columns of the rule: the view `<name>`, the views of a reading, `asOfSelect` and `asOfDefinitions` show only these. `_elt_row_hash` is the SHA-256 of the values of the other columns, as for a copy.
- A rule column cannot have the name of the key, of an engine column, of `committed_in`, of `_elt_row_hash` or of `replaced_in`, in any ASCII case, as SQLite compares column names. The constructor of `ComputedDataset` refuses such a rule with a `TypeError` that names the column and the dataset.
- When the rule makes a row again with the same values, for example a `failed` row that fails again with the same error, the row stays as it is, with its commit.
- Before a commit changes or deletes an output row, it copies the row into the [history](./CONTEXT.md) of the raw table. When the declaration changes, the commit that makes the table again copies each row of the old table into the history. A column that the old table did not have is `NULL` as of a position before.

### The parts table

A computed dataset whose rule is a `TableRule` keeps two tables. `raw_<name>` has one output row for each key, with the key, `input_hash`, `rule`, `status` and `error`, and no rule column. `raw_<name>_parts` has one row for each part, unique on the key and `seq`. Readers query the views `<name>` and `<name>_parts`. See [Write a table rule](../../elt/README.md#write-a-table-rule) in elt and [ADR 0026 of elt](../../elt/docs/adr/0026-a-rule-can-give-many-parts-for-one-input.md).

| Column of `<name>_parts` | Holds                                                                   |
| ------------------------ | ----------------------------------------------------------------------- |
| the key                  | the key of the input, with the name that the rule gives                 |
| `seq`                    | the order of the part in its input, from 0, as an `INTEGER`             |
| content columns          | the columns of the rule's `output`, each of the SQLite type of its kind |
| place columns            | the columns of the rule's `place`, each of the SQLite type of its kind  |

- The transaction that writes an output row writes its parts, in the same commit. It compares the new parts with the stored parts of the key by `seq`. A part with the same `_elt_row_hash` keeps its commit. A changed part is written; the row hash covers the place columns, so a part that only moved is written with its new place. A stored part with a `seq` past the new parts is deleted.
- An output row that is `empty` or `failed` has no parts. The deletion of an output row deletes its parts.
- The history keeps each part that a commit changes or deletes, as it keeps each output row. Thus a reading as of a position shows each output row with its own parts.
- The two tables are one declaration. When either table differs from its declaration, the refresh makes both again, and the history keeps the rows of both.
- `derived_status` counts the output rows, one for each key. `pending` counts the inputs, not the parts.
- `raw_<name>_parts` has the columns `committed_in` and `_elt_row_hash` after the place columns. Its external schema is the key, `seq`, the content columns and the place columns.
- A column of the rule, in `output` or in `place`, cannot have the name of the key, `seq`, an engine column, `committed_in`, `_elt_row_hash` or `replaced_in`, and a name cannot be in both `output` and `place`, in any ASCII case. The constructor of `ComputedDataset` refuses such a rule with a `TypeError` that names the column and the dataset. A pipeline whose copy makes `<name>_parts` or `raw_<name>_parts` in the same file is refused before it reads.

## Write a kind of derived dataset in another package

A package can declare its own kind of derived dataset for a SQLite file, for example the keyword index of [`@eltjs/vectorizer`](../../vectorizer/README.md). elt-sqlite gives it the parts that its own kinds use:

- `open(path, { timeout: 30_000 })` of `@zukhruf/sqlite-open` opens the file to write, with a write-ahead log. The timeout lets the refresh wait for the commit of a load, as each writer of the destination waits 30 seconds.
- `holdClaim(database, claim)` throws a `TakenError` once a run with another definition took the dataset. `claim` is the one of the `trigger` of `refresh`. Call it first in each `BEGIN IMMEDIATE` transaction that changes a relation of the dataset.
- `new SQLiteDerivedStatus(database, dataset, kind, clock, claim)` writes the row of the dataset in `derived_status`. `kind` is `'view'` or `'computed'`. Run the whole refresh in `record(refresh, { signal })`, as `View` and `ComputedDataset` do: when the refresh rejects, it writes `failed` with the error and rejects with that same error, and it records nothing for a stop. Inside it, call `refreshing(counts)`, `current({ ...counts, rule })` or `waiting()`. `rule` is the fingerprint of the rule that made the rows, or null when no rule makes them.
- `recordSkipped(into, { dataset, kind, by, claim, clock })` writes the row of a dataset that the pipeline skipped: it opens the file of `into` and calls `skipped(by)` of a `SQLiteDerivedStatus`. It is all that the `skip` of a kind does.
- `rawTable(name)` gives the name of the raw table of the relation `name` under the [naming rule](#names), for example `raw_docs_chunks_parts` for the parts of the computed dataset `docs_chunks`.
- `quoteIdentifier(name)` of `@zukhruf/sql/sqlite` quotes a name for SQL, as elt-sqlite quotes its own: in double quotes, with each double quote inside doubled. A name that holds a NUL throws a `RangeError`, as SQLite ends the SQL text at a NUL.
- `sameFile(destination, into)` tells whether a destination writes the file of `into`. Use it to find the copies whose tables are in the file, and as `sameStore` of `knownReads`.
- `sqliteFailureType(error)` gives the [failure type](../../elt/README.md#failure-types) of an error of a SQLite file as elt-sqlite gives it. A dataset that writes its own SQLite file classifies its errors with it.

The `into` of the kind is the `SQLiteDestination` of its file. Its `relations` name each table and view that it makes there, for example the table and the FTS5 table of the keyword index. A `View` that reads one refreshes after the kind, and waits while the relation is missing.

## When something fails

- **A rule failure** gives an output row with the status `failed` and the reason in `error`. The run continues, and the refresh after the next pass tries the input again.
- **A dataset failure**, for example a query that SQLite refuses, fails only its dataset: its row of `derived_status` has the state `failed` and the error, the datasets that read it are `skipped` and keep their data ([elt ADR 0061](../../elt/docs/adr/0061-a-dataset-that-reads-a-failed-one-is-skipped-and-keeps-its-data.md)), the other datasets still refresh, and the refresh after the next pass tries it again. When a later run with another definition [took the dataset](../../elt/README.md#when-a-derived-dataset-fails), its row and those of the datasets that read it stay as they are. A watch yields a failure as a `DatasetFailure`, and a run rejects with the `DerivedDatasetError` of the failed dataset, or a `DerivedDatasetsError` when more than one failed. See [elt ADR 0031](../../elt/docs/adr/0031-a-dataset-failure-fails-only-its-dataset-and-a-watch-gives-it-beside-its-passes.md).
- **An input that is not there** is no failure: a table that no pass loaded yet or that a person dropped by hand, or a view that waits. A computed dataset that reads it waits and keeps its output rows. When the input is back, the dataset asks the rule only for inputs that changed. A clear while the input is not there removes all of the output rows, because nothing tells what they were made of ([elt ADR 0063](../../elt/docs/adr/0063-a-clear-removes-what-the-derived-datasets-made-of-the-rows-it-removes.md)).
- **A copy that failed** keeps its last committed rows. The derived datasets read those rows.
- **Stored rows that do not fit the new shape of a stream** fail the copy with a `StoredRowsRefusedError` of `@eltjs/elt`, which names the table and the stream. Its `refusal` is `'type'` for a value that the new type or shape refuses, and `'conflict'` for rows that break a different constraint of the table. The old values of a [returning column](#kept-columns) with another type or shape are not refused, because the evolve empties the column. The table and the checkpoint stay as they were. Clear the copy to load it again, or change the stream so that the rows fit. See [Columns](#columns) for the streams that reload instead.
- **The [failure type](../../elt/README.md#failure-types)** of an error of the destination or of its checkpoints is `config` when the file must change: a file that cannot be opened, which `@zukhruf/sqlite-open` gives as an `UnavailableError` (a folder on the path is not there, or the system denies access), a file that the process cannot write (SQLite `READONLY`, 8), a file that is not a database (SQLite `NOTADB`, 26), a folder that the process cannot write (`fileSystemFailureType` of `@eltjs/elt`), and a `SchemaDriftError` of an object of the [warehouse](#the-warehouse) that the host did not apply, or of the [checkpoint tables](#checkpoints) at the first operation of the store. It is `transient` for a file that another writer keeps locked for longer than the busy timeout (SQLite `BUSY`, 5, with each extended code), which the pipeline tries again. Each other error, for example a table that a different copy writes, a commit that a newer run of the copy fenced, or SQLite `LOCKED` (6), which SQLite gives for a conflict inside one connection, is `system`. The sync history is in the same file, so it records a failure only when the file opens and takes writes. `SQLiteSyncHistory` types its own errors with the same classifier, and it also calls SQLite `ERROR` (1), such as a table or a column of the history that is not there, `config`: only its next install brings it back. A watch stops only at a `config` failure of the history ([elt ADR 0042](../../elt/docs/adr/0042-a-system-failure-of-the-sync-history-fails-the-pass-that-met-it-not-the-watch.md)).

## API

The public types, from `src/index.ts`. The members that only the pipeline calls are left out:

```ts
// @eltjs/elt-sqlite
class SQLiteDestination extends Destination<SQLiteTable, 'sqlite'> {
  constructor(options: {
    path: string;
    retention?: Temporal.Duration; // 30 days unless set; negative is a RangeError
  });
  readonly path: string;
  readonly retention: Temporal.Duration;
  table(
    name: string, // the reader name: the view <name> over raw_<name>
    configure?: (columns: SQLiteColumns) => readonly SQLiteColumn[],
  ): SQLiteTable;
  location(target: SQLiteTable): string;
  positions(after?: string): readonly string[] | { readonly expired: string };
  reading(position?: string): SQLiteReading | { readonly expired: string };
  files(): FileStorage; // of @eltjs/elt, in _elt_files; the caller disposes it
}

// The target of a copy, as table() gives it.
class SQLiteTable extends Target {
  constructor(name: string, columns?: readonly SQLiteColumn[]);
  readonly name: string; // the reader name
  readonly raw: string; // raw_<name>
  readonly columns: readonly SQLiteColumn[]; // empty: inferred from the stream
}

class SQLiteColumns {
  static fromSchema(schema: Stream['jsonSchema']): readonly SQLiteColumn[];
  text(field: string): SQLiteColumn;
  integer(field: string): SQLiteColumn;
  int64(field: string): SQLiteColumn;
  real(field: string): SQLiteColumn;
  boolean(field: string): SQLiteColumn;
  date(field: string): SQLiteColumn;
  timestamp(field: string): SQLiteColumn;
  localTimestamp(field: string, precision: number): SQLiteColumn;
  blob(field: string): SQLiteColumn;
}

class SQLiteColumn {
  readonly field: string; // the field of the record
  readonly name: string; // the name in the table
  // A plain kind, a string format, or the shape of a list or an object.
  // DeclaredFormat and NestedShape are of @eltjs/elt.
  readonly type:
    | 'text'
    | 'integer'
    | 'real'
    | 'blob'
    | 'boolean'
    | 'date'
    | 'timestamp'
    | DeclaredFormat
    | NestedShape;
  readonly nullable: boolean;
  readonly optional: boolean;
  readonly isPrimaryKey: boolean;
  get dataType(): string; // the data_type of the catalog
  primaryKey(): SQLiteColumn;
  notNull(): SQLiteColumn;
  from(file: FileReference): SQLiteColumn;
  parse(parser: DocumentParser): SQLiteColumn;
}

class View extends DerivedDataset<SQLiteTable> {
  constructor(options: {
    into: SQLiteDestination;
    name: string;
    description: string;
    columns: Readonly<Record<string, string>>;
    sql: string;
  });
  readonly columns: Readonly<Record<string, string>>;
}

class ComputedDataset<Input> extends DerivedDataset<SQLiteTable> {
  constructor(options: {
    into: SQLiteDestination;
    name: string;
    description: string;
    from: readonly (SQLiteTable | View)[];
    compute:
      | Rule<Input, RuleColumns, readonly string[]>
      | TableRule<Input, RuleColumns, RuleColumns, readonly string[]>;
  });
}

// Whether destination writes the file of into.
function sameFile(
  destination: Destinations<SQLiteTable>[Engine],
  into: SQLiteDestination,
): boolean;

class SQLiteSyncHistory extends SyncHistory<SQLiteTable> {
  constructor(options?: { readonly soleWriter?: boolean });
}

class SQLiteDerivedStatus extends DerivedStatus {
  constructor(
    database: DatabaseSync,
    dataset: string,
    kind: 'view' | 'computed',
    clock: PipelineClock,
    claim: Claim, // of @eltjs/elt
  );
}
function holdClaim(database: DatabaseSync, claim: Claim): void;
function recordSkipped(
  into: SQLiteDestination,
  skipped: {
    readonly dataset: string; // its view, such as lengths
    readonly kind: 'view' | 'computed';
    readonly by: string; // the name of the dataset that failed
    readonly claim: Claim;
    readonly clock: PipelineClock;
  },
): Promise<void>;

// The objects that the host applies before the first load (The warehouse).
const warehouse: SqliteDeclaration; // of @zukhruf/schema-drift/sqlite
const catalog: SqliteDeclaration; // the part for a file of published views only

type SQLiteView = {
  readonly name: string;
  readonly description: string;
  readonly columns: Readonly<Record<string, string>>; // each with its description
  readonly query: string; // a SELECT
};
function publishSQLiteViews(
  database: DatabaseSync,
  options: { views: readonly SQLiteView[] },
): void;
function installSQLiteCatalog(options: { path: string }): void;

type SQLiteReading = {
  readonly sql: DatabaseSync; // read-only, in one read transaction
  readonly position: string;
  readonly at: Temporal.Instant; // when the commit of the position was made
} & Disposable;
function asOfSelect(
  database: DatabaseSync,
  name: string,
  position: string,
  options?: { readonly schema?: string }, // main unless set
): string | { readonly expired: string };
function asOfDefinitions(
  database: DatabaseSync,
  options: {
    readonly schema: string;
    readonly position: string;
    readonly prefix: string;
  },
): readonly string[] | { readonly expired: string };
// Register each one on the connection that reads the views of asOfDefinitions.
const asOfFunctions: {
  _elt_unversioned(reason: SQLInputValue): never;
  _elt_readable(
    schema: SQLInputValue,
    position: SQLInputValue,
    epoch: SQLInputValue,
    minValid: SQLInputValue,
    expiredBy: SQLInputValue,
  ): 1;
};

// PassState, PassStatus, StreamPassStatus, DerivedDatasetStatus and
// DerivedStatuses are of @eltjs/elt, exported again here.
function readPassStatus(path: string): {
  readonly pass: PassStatus | null;
  readonly streams: readonly StreamPassStatus[];
};
function readDerivedStatus(path: string): DerivedStatuses;
function readDerivedStatus(
  path: string,
  options: { readonly of: readonly string[] },
): TracedDerivedStatuses;

function rawTable(name: string): string;
function isReserved(name: string): boolean;
function sqliteFailureType(error: unknown): FailureType;
```

## Recipes

One use case each, with a full program that you can run:

- [Search the text of stored files with SQL](./docs/recipes/search-the-text-of-stored-files.md)
- [Read the file as of a position](./docs/recipes/read-the-file-as-of-a-position.md)
- [Let a reader that cannot write the folder read the file](./docs/recipes/let-a-reader-that-cannot-write-the-folder-read-the-file.md)
- [Read the file while a load writes it or after it stopped](./docs/recipes/read-the-file-while-a-load-writes-it-or-after-it-stopped.md)
- [Write the file while a load writes it](./docs/recipes/write-the-file-while-a-load-writes-it.md)
- [Keep the file owner-only](./docs/recipes/keep-the-file-owner-only.md)
- [Read the lists and objects of a loaded file with SQL](./docs/recipes/read-the-lists-and-objects-of-a-loaded-file.md)

## Decisions

- [ADR 0001](./docs/adr/0001-a-view-names-no-inputs.md): a view names no inputs.
- [ADR 0002](./docs/adr/0002-a-computed-dataset-keeps-one-output-row-for-each-key.md): a computed dataset keeps one output row for each key (its premise superseded by ADR 0013).
- [ADR 0003](./docs/adr/0003-each-rule-call-commits-as-it-settles.md): each rule call commits as it settles.
- [ADR 0004](./docs/adr/0004-a-changed-declaration-makes-the-table-again.md): a changed declaration makes the table again.
- [ADR 0005](./docs/adr/0005-each-checkpointed-copy-has-its-own-lock.md): each checkpointed copy has its own lock (superseded by ADR 0011).
- [ADR 0006](./docs/adr/0006-a-sole-writer-fails-the-passes-it-finds-unfinished.md): a sole writer fails the passes that it finds unfinished.
- [ADR 0007](./docs/adr/0007-each-pass-tries-an-input-at-most-once.md): each pass tries an input at most once.
- [ADR 0008](./docs/adr/0008-a-file-that-several-connections-load-shows-one-pass.md): a file that several connections load shows one pass.
- [ADR 0009](./docs/adr/0009-the-sqlite-file-numbers-its-commits-and-keeps-a-history-of-each-row.md): the SQLite file numbers its commits and keeps a history of each row.
- [ADR 0010](./docs/adr/0010-the-raw-table-shares-the-file-with-its-reader-view.md): the raw table shares the file with its reader view.
- [ADR 0011](./docs/adr/0011-the-checkpoints-are-kept-in-the-file-of-the-destination-on-the-connection-of-the-load.md): the checkpoints are kept in the file of the destination, on the connection of the load (superseded in part: the checkpoint store makes the two tables at its first operation, [checkpoint ADR 0021](https://github.com/JanuaryLabs/zukhruf/blob/main/packages/checkpoint/docs/adr/0021-the-store-provisions-its-two-tables-at-its-first-operation-and-keeps-their-rows.md)).
- [ADR 0012](./docs/adr/0012-the-host-applies-the-warehouse-declaration-that-the-destination-exports.md): the host applies the warehouse declaration that the destination exports (superseded in part on 2026-12-18: the checkpoint store makes its two tables, [checkpoint ADR 0021](https://github.com/JanuaryLabs/zukhruf/blob/main/packages/checkpoint/docs/adr/0021-the-store-provisions-its-two-tables-at-its-first-operation-and-keeps-their-rows.md)).
- [ADR 0013](./docs/adr/0013-a-computed-refresh-keeps-its-position-and-skips-while-no-input-changed.md): a computed refresh keeps its position, and skips while no input changed.
- [ADR 0014](./docs/adr/0014-each-connection-opens-the-file-with-a-plain-write-ahead-log.md): each connection opens the file with a plain write-ahead log.
- [ADR 0015](./docs/adr/0015-the-file-records-the-shape-of-each-list-and-object-in-elt-shapes.md): the file records the shape of each list and object in `_elt_shapes`.

## Development

Run the commands from the workspace root.

```sh
npx nx run elt-sqlite:test        # builds, then runs src/*.test.ts
npx nx run elt-sqlite:typecheck   # formats, lints, then type checks
npx nx run elt-sqlite:build       # compiles src/ to dist/
```

The files of the destination:

```
src/
  sqlite-destination.ts      SQLiteDestination: tables and the load
  busy-timeout.ts            busyTimeout: how long a connection waits for the commit of another
  sqlite-writer.ts           the stage, the commit, evolve, reload and the difference of a table
  sqlite-shapes.ts           SQLiteShapes: the recorded shape of each list and object column, in _elt_shapes
  sqlite-loads.ts            SQLiteLoad: the loads and commit numbers of a file, its positions and its retention
  sqlite-history.ts          SQLiteHistory: the history of a table, and the rows that the retention deletes
  sqlite-as-of.ts            readings, asOfSelect and asOfFunctions: the file as of a position
  sqlite-as-of-definitions.ts asOfDefinitions: the views of a position of an attached file
  sqlite-sync-history.ts     SQLiteSyncHistory
  sqlite-catalog.ts          installSQLiteCatalog
  sqlite-warehouse.ts        warehouse: the statements of the fixed objects of a file, and the names of those objects
```

The files of derived datasets:

```
src/
  view.ts                    View: a view that SQLite computes on each read
  computed-dataset.ts        ComputedDataset: one output row for each key
  sqlite-views.ts            publishSQLiteViews: makes described views and checks their columns
  sqlite-reads.ts            directReads: the relations that a query reads; standIn: the TEMP table of one; declaredColumns: the columns that a declaration gives
  sqlite-lineage.ts          SQLiteLineage: what each derived dataset is made from; holdClaim: whether this run may still write one
  view.test.ts               the tests of View
  derived-order.test.ts      the tests of the order of the refreshes
  derived-lineage.test.ts    the tests of what each derived dataset is made from
  computed-dataset.test.ts   the tests of ComputedDataset, and of the refreshes of a run and a watch
  computed-as-of.test.ts     the tests of the commits, the positions and the history of a refresh
```

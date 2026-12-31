# @eltjs/elt

Copies the data of apps and services into stores that SQL can read. A source reads an upstream, for example the Mail store of a Mac. A destination keeps each stream as a table, for example in one SQLite file. The pipeline starts the copies, and it keeps derived datasets in step with what they load. A derived dataset is data that the pipeline can always make again from the loaded data, for example the text of each stored file, or a view that counts rows. Kleppmann calls it derived data, and Estuary calls it a derivation.

This README tells how a pipeline copies, resumes, watches, fails and records its passes, and how it keeps derived datasets. The SQLite destination is in [elt-sqlite](../destinations/sqlite/README.md), and the Postgres destination is in [elt-postgresql](../destinations/postgresql/README.md).

The words in these documents have one meaning each. See the glossary in [CONTEXT.md](./CONTEXT.md).

## Use it

```sh
npm install @eltjs/elt @eltjs/elt-sqlite @zukhruf/async
```

A pipeline needs a destination package: `@eltjs/elt-sqlite`, `@eltjs/elt-postgresql` or `@eltjs/elt-sqlserver`. The smallest program loads one row that the host holds into one SQLite file, with one run of the pipeline. It needs Node, `@eltjs/elt`, `@eltjs/elt-sqlite`, `@zukhruf/async` and `@zukhruf/sqlite-open`.

```ts
import { DatabaseSync } from 'node:sqlite';

import { SemaphoreSlim } from '@zukhruf/async';
import { open } from '@zukhruf/sqlite-open';

import { Connection, Copy, IterableSource, Pipeline } from '@eltjs/elt';
import {
  SQLiteDestination,
  SQLiteSyncHistory,
  warehouse,
} from '@eltjs/elt-sqlite';

const source = new IterableSource({
  identity: 'tasks',
  streams: {
    tasks: {
      description: 'Each task that the host holds now.',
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
      snapshot: () => [{ name: 'fix-git', text: 'Recover the lost commit.' }],
    },
  },
});
const sqlite = new SQLiteDestination({ path: './tasks.sqlite' });
// The host applies the warehouse declaration before the first pass.
{
  using database = open(sqlite.path);
  warehouse.apply(database, { rows: 'keep' });
}
const pipeline = new Pipeline({
  history: new SQLiteSyncHistory(),
  clock: globalThis,
  connections: [
    new Connection({
      name: 'tasks',
      source,
      destination: sqlite,
      steps: [
        new Copy(source.streams.tasks, sqlite.table('tasks'), {
          syncMode: 'full_refresh',
          destinationSyncMode: 'overwrite_dedup',
        }),
      ],
    }),
  ],
  admission: new SemaphoreSlim(1),
});

await pipeline.run();
const database = new DatabaseSync('./tasks.sqlite', { readOnly: true });
console.log(
  database
    .prepare('SELECT name, text, committed_in FROM raw_tasks')
    .all()
    .map((row) => ({ ...row })),
);
```

Output:

```
[
  {
    name: 'fix-git',
    text: 'Recover the lost commit.',
    committed_in: 1
  }
]
```

[Load rows that the host holds](#load-rows-that-the-host-holds) tells what `IterableSource` does with these rows. [Copy a stream](#copy-a-stream), the next section, copies the streams of a source package.

## Copy a stream

This example copies two streams of Apple Notes into one SQLite file. The pipeline types come from `elt`. The SQLite destination, which keeps the checkpoints, and its sync history come from `elt-sqlite`. Each Apple source has its own package, `@eltjs/source-apple-<name>` in `packages/sources/apple`. The later examples use `notes`, `sqlite` and `history` from this example.

```ts
import { homedir } from 'node:os';

import { SemaphoreSlim } from '@zukhruf/async';
import { open } from '@zukhruf/sqlite-open';

import { Connection, Copy, Pipeline } from '@eltjs/elt';
import {
  SQLiteDestination,
  SQLiteSyncHistory,
  warehouse,
} from '@eltjs/elt-sqlite';
import { noteStorePath } from '@eltjs/sdk-apple-notes';
import { AppleNotesSource } from '@eltjs/source-apple-notes/apple-notes-source';

const notes = new AppleNotesSource({ path: noteStorePath(homedir()) });
const sqlite = new SQLiteDestination({ path: './notes.sqlite' });
// The host applies the warehouse declaration before the first pass.
{
  using database = open(sqlite.path);
  warehouse.apply(database, { rows: 'keep' });
}
const history = new SQLiteSyncHistory();

const connection = new Connection({
  name: 'apple-notes',
  source: notes,
  destination: sqlite,
  steps: [
    new Copy(
      notes.accounts,
      sqlite.table('accounts', (columns) => [
        columns.text('id').primaryKey(),
        columns.text('name').notNull(),
      ]),
    ),
    new Copy(notes.notes, sqlite.table('notes'), {
      id: 'notes-to-sqlite',
      syncMode: 'incremental',
      destinationSyncMode: 'append_dedup',
    }),
  ],
});
const pipeline = new Pipeline({
  history,
  connections: [connection],
  clock: globalThis,
  admission: new SemaphoreSlim(1),
});

const results = await pipeline.run(); // [{ copy, count, deleted }, ...] in declaration order
```

- A `Connection` is the connection of Airbyte: the copies of one source into one destination. Readers of the sync history see its `name`, and it is the consumer group of its copies' checkpoints.
- A `Copy` is a declaration: the name of a stream, a target, and its modes. It keeps nothing that the stream's schema decides. A stream of the source names itself, as `notes.notes` does; a host can also name a stream with `{ name: 'notes' }`. See [ADR 0047](./docs/adr/0047-a-copy-is-a-declaration-and-the-pipeline-configures-it-at-the-start-of-each-run.md).
- At the start of each run and each watch, the pipeline asks each source to `discover({ signal })` its streams, within 10 minutes on its clock. `Connection.configure(catalog)` then makes a `CopyConfiguration` for each copy from the stream of its name, the configured stream of Airbyte, and refuses a copy that its source or its destination cannot take. The read and the load take these configurations, and `pipeline.reset()` and `pipeline.clear()` configure their copies in the same way. A discovery that fails, or takes longer, fails only its connection, as a read does: each of its copies gets the failure with its type, a run tries a transient one again with a new discovery, and a watch discovers again on the back-off of its retries while the other connections watch. A copy whose stream the source does not have fails alone, as config (`Unknown stream: <name>`), and so does a copy whose stream does not support its sync mode (`Stream <name> does not support <mode>`), such as an incremental copy of a table that lost its key upstream; the other copies read. The history records such copies by their declared names and modes. See [ADR 0048](./docs/adr/0048-a-copy-names-its-stream-and-the-pipeline-discovers-each-source-at-the-start-of-each-run-within-a-limit.md).
- A `Pipeline` is the orchestrator of one or more connections. See [Run and failures](#run-and-failures).
- The pipeline waits and reads the time on its `clock`. A host gives `globalThis`. See [Run a pipeline on a clock](#run-a-pipeline-on-a-clock).
- The host applies `warehouse` of elt-sqlite to the file before the first pass. It is the declaration of the file's fixed tables and views: the commit numbering, the sync history and the catalog. A load and the sync history only check them, and throw `SchemaDriftError` when one is missing or stale. The checkpoint store makes its own two tables at the first load. See [Checkpoints of elt-sqlite](../destinations/sqlite/README.md#checkpoints).
- The copy of `accounts` declares its columns. The copy of `notes` infers its columns from the stream, and it deduplicates on the `id` key of the stream.
- Apple Notes gives its streams as properties: `accounts`, `folders`, `notes`, `inlineAttachments` and `attachments`. `discover({ signal })` gives the same frozen streams to the pipeline and to code that lists streams.
- A declaration does not read Notes, and `discover({ signal })` does not read Notes. Neither opens a store.

## Sync modes

`syncMode` selects how the source extracts. `destinationSyncMode` selects how the destination loads. The SQLite, Postgres and SQL Server destinations have these five pairs, and the Parquet destination has the three with `append` and `overwrite`:

| Extraction     | Loading           | Result                                                                        |
| -------------- | ----------------- | ----------------------------------------------------------------------------- |
| `full_refresh` | `append`          | Keeps each observation, also an ID that repeats in one pass or across passes. |
| `full_refresh` | `overwrite`       | Replaces the target with this extraction. Repeated IDs stay.                  |
| `full_refresh` | `overwrite_dedup` | Replaces the target with one row for each key, by the dedup policy.           |
| `incremental`  | `append`          | Resumes from the last saved checkpoint, and keeps each emitted observation.   |
| `incremental`  | `append_dedup`    | Resumes from the last saved checkpoint, and keeps one row for each key.       |

- A `Copy` with no third argument is `full_refresh` with `overwrite`.
- An options object must give the two modes.
- The copy refuses `incremental` with `overwrite` or `overwrite_dedup`. It refuses `full_refresh` with `append_dedup`. Use `overwrite_dedup` for that result.
- The modes are immutable metadata of the stream and of the destination:

```ts
notes.notes.supportedSyncModes; // ['full_refresh', 'incremental']
sqlite.supportedDestinationSyncModes;
// ['overwrite', 'append', 'append_dedup', 'overwrite_dedup']
```

The pairs are the [sync modes of Airbyte](https://docs.airbyte.com/platform/using-airbyte/core-concepts/sync-modes). The platform of Airbyte [maps Full Refresh Overwrite + Deduped to `full_refresh` + `overwrite_dedup`](https://github.com/airbytehq/airbyte-platform/blob/main/airbyte-server/src/main/kotlin/io/airbyte/server/apis/publicapi/helpers/AirbyteCatalogHelper.kt). Its [serializer](https://github.com/airbytehq/airbyte-platform/blob/main/airbyte-commons-protocol/src/main/kotlin/io/airbyte/commons/protocol/DefaultProtocolSerializer.kt) maps `overwrite_dedup` to `append_dedup` with generation metadata for a destination that can refresh, and to `overwrite` for other destinations. The [wire protocol enum](https://github.com/airbytehq/airbyte-protocol/blob/main/protocol-models/src/main/resources/airbyte_protocol/v0/airbyte_protocol.yaml) of Airbyte does not have `overwrite_dedup`. elt uses the words of the platform and a protocol in the process. It is not compatible with the wire protocol of Airbyte. The default policy and the tie rule below are choices of elt.

### Dedup policy

`dedupPolicy` selects how `append_dedup` and `overwrite_dedup` resolve a conflict on the key:

| `dedupPolicy`  | Guard on the upsert                         | Use it when                                                                           |
| -------------- | ------------------------------------------- | ------------------------------------------------------------------------------------- |
| `cursor_newer` | `WHERE excluded.<cursor> > target.<cursor>` | The cursor moves forward apart from the key, so a lower cursor is an old replay.      |
| `replace`      | none                                        | The upstream restates facts that it gave before, so the newest extraction is correct. |

- A deduplicating copy with no `dedupPolicy` uses `cursor_newer`. For a stream with `sourceDefinedCursor`, it uses `replace`.
- Under `cursor_newer`, a [deletion](#deletions) has a guard too: `WHERE <deletion cursor> > target.<cursor>`. On a tie, the stored row stays, as it stays for a record.
- The three SQL destinations apply the policy. SQLite applies it as the guard of the upsert. Postgres and SQL Server apply it when they merge each staged commit into their table.
- The copy refuses `cursor_newer` when the cursor is a field of the key. A conflict on that key has an equal cursor, so the guard never applies, and a restated record loads as a no-op that counts but changes no row. The error names the field and tells you to use `replace`.

```ts
// A daily report keyed [account, date] whose upstream restates recent days.
new Copy(source.dailyTotals, destination.table('daily_totals'), {
  id: 'daily-totals',
  syncMode: 'incremental',
  destinationSyncMode: 'append_dedup',
  dedupPolicy: 'replace',
  cursorField: 'date',
});
```

### Deletions

A stream that declares `emitsDeletes` can send `DELETE` messages in an incremental read. The `key` of each `DELETE` holds the fields of the `primaryKey` of the stream, and no other field. Such a stream always declares its key. Its incremental copies must use `append_dedup`, which deduplicates on that key, so the destination can find the row.

The [dedup policy](#dedup-policy) of the copy sets the shape of a `DELETE` and the operation of a key that wins in one commit:

| `dedupPolicy`  | `DELETE`                                  | The operation of a key that wins in one commit                                                       |
| -------------- | ----------------------------------------- | ---------------------------------------------------------------------------------------------------- |
| `replace`      | `{ type: 'DELETE', stream, key }`         | The last record or deletion that the source emits.                                                   |
| `cursor_newer` | `{ type: 'DELETE', stream, key, cursor }` | The record or deletion with the greatest cursor. On a tie, the first one that the source emits wins. |

`cursor` is the value of the `cursorField` of the copy at which the upstream deleted the row, of the type of that field. Under `cursor_newer`, a deletion that wins removes the stored row only when its cursor is greater than the cursor of the row. On a tie, the row stays. Thus an old deletion that a replay sends again does not remove a newer row.

```ts
// The upstream deleted note n1 at version 7.
yield { type: 'DELETE', stream: 'notes', key: { id: 'n1' }, cursor: 7 };
```

| Destination                                     | What a `DELETE` that wins does                             |
| ----------------------------------------------- | ---------------------------------------------------------- |
| SQLite, Postgres and SQL Server, `append_dedup` | Deletes the row with that key in the commit of the stream. |

- A `DELETE` of a key that is not there does nothing. Thus a pass can run again safely.
- The copy refuses a deletion when the stream does not declare `emitsDeletes`, when the key is not correct, or when the load does not deduplicate.
- A `cursor_newer` copy refuses a deletion with no `cursor`, or with a `cursor` that is not a valid value of the `cursorField`. The error has the error of the value check as its `cause`. Every other copy refuses a deletion with a `cursor`, because no rule of that copy compares it. Each of these errors is a `TypeError` that names the stream.
- The results count the accepted deletions as `deleted`, apart from `count`. A deletion that loses to a newer row counts too, as a record that `cursor_newer` discards counts in `count`.
- No destination keeps a deletion after its commit. Thus a record that is older than a deletion of an earlier commit loads again, for example in a replay that starts after the commit of the deletion. See [ADR 0032](./docs/adr/0032-a-deletion-older-than-the-stored-row-deletes-nothing.md).

### Resets

A stream that emits deletions can also send `{ type: 'RESET', stream }`. It sends it when the upstream cannot tell what changed since the checkpoint, for example when its change history expired. The stream then starts again in a hidden target:

- What the stream emits after the reset commits into the hidden target. Its checkpoints also go there.
- Readers see the earlier rows until the stream ends with no failure. After a reset of the whole stream, the end depends on whether the target fits the stream. A target fits when it stores each field as the stream and the copy declare it, each [kept column](#shape-changes) can be NULL, and its reader view, if there is one, shows exactly the fields of the stream and `loaded_at` ([`StoredFit`](./src/core/reload-mode.ts)). In SQL Server, a target with a key also needs the index of the hash of that key ([source](../destinations/sqlserver/src/sql-server-fit.ts)).
  - A target that fits takes the rows of the hidden target by difference: a row that the reload has again stays, each other row goes, and each new row enters. The target keeps its kept columns. This is the usual end, because the `append_dedup` copy of such a stream evolves a target that does not fit before it reads, unless a reload is open.
  - When the target does not fit, or there is no target yet, the hidden target takes its place. It has only the columns of the stream, so no kept column stays. For example, a run fails during the reload, and then the stream loses a field: the next run starts the reload again, in a hidden target of the new shape.
- A reload that fails stays hidden. The engine saves with each checkpoint whether a reload is open, so the next run resumes the reload from its last checkpoint.
- The destination drops a hidden target that no checkpoint continues. A new reset starts the reload again.
- For a partitioned stream, a reset applies only to the partition that the source reads. The partition starts again in the hidden target, and the other partitions load into the target as before: readers see the earlier rows of the partition until the stream ends with no failure, and the new rows of the other partitions at each commit. Then the rows of the partition are replaced by difference, as Delta Lake's `replaceWhere` replaces only the rows that its condition selects. The destination records the partitions that a reload reloads, beside the hidden target, so a resumed reload continues them. A deletion whose key does not name its partition applies to the target and the hidden target. See [ADR 0024](./docs/adr/0024-a-reset-of-a-partition-reloads-it-into-a-hidden-target.md).
- A reset that no commit took is undone with the operations after it, when a failure discards them: the checkpoint of the source does not know it.
- A reset drops the operations that the stream staged before it, in its scope.
- `Source.read` gives each reset the scope of its partition.
- A full refresh ignores a reset, because a full refresh starts again in all cases. Thus an appending copy keeps its history.

A stream whose fields changed, or whose stored table does not agree with the stream, reloads in this way when its copy overwrites a table of a SQL destination. It also reloads in this way when it declares `listsEveryRow`, its copy does not append, and the stored values refuse the new type in the [evolve](#shape-changes) ([ADR 0052](./docs/adr/0052-a-stream-whose-every-sync-lists-every-row-declares-it-so-a-destination-can-load-it-again-from-its-upstream.md)). Other copies into a SQL destination evolve the target. The Parquet destination has no hidden target: see [shape changes](#shape-changes). See [ADR 0007](./docs/adr/0007-a-stream-that-starts-over-reloads-into-a-hidden-target.md).

### Shape changes

The shape of a stream is its fields and their types, and its declarations. The fields and types are its schema without the descriptions. The declarations are its name, primary key, partition key, sync modes, file transfer, source-defined cursor, deletions and expiry. A shape change keeps what the copies loaded. This is the rule of Airbyte: its [schema change management](https://github.com/airbytehq/airbyte/blob/f847ad015360face1837f5a77c64325f104157f0/docs/platform/using-airbyte/schema-change-management.md#L26-L31) never reads a source again by itself. See [ADR 0006](./docs/adr/0006-a-stream-whose-fields-change-keeps-its-rows-and-its-checkpoint.md).

- **Changed fields** (added, removed, a new type, nullable or required) keep the checkpoint and the rows of the copy. Before the copy reads, a SQL destination evolves the stored target to the new shape, in place, as the direct-load destinations of Airbyte [alter a table](https://github.com/airbytehq/airbyte/blob/f847ad015360face1837f5a77c64325f104157f0/airbyte-cdk/bulk/core/load/src/main/kotlin/io/airbyte/cdk/load/component/TableSchemaEvolutionClient.kt#L59-L111):
  - An added column is NULL on the rows that loaded before it.
  - A column that the stream no longer has stays in the raw table with its values, as a **kept column**, and the reader view shows only the columns of the stream (#10386). A row that a record replaces gets NULL in it. Four destinations of Airbyte stopped this drop in July and August 2026: [Snowflake](https://github.com/airbytehq/airbyte/pull/82272), [Postgres](https://github.com/airbytehq/airbyte/pull/82273), [Redshift](https://github.com/airbytehq/airbyte/pull/82274) and [Databricks](https://github.com/airbytehq/airbyte/pull/82275). Three still drop the column: [ClickHouse](https://github.com/airbytehq/airbyte/blob/ab668d2438f7cbf1a170860bb70e6c143c0c05ff/docs/integrations/destinations/clickhouse.md#schema-evolution), [BigQuery](https://github.com/airbytehq/airbyte/blob/ab668d2438f7cbf1a170860bb70e6c143c0c05ff/airbyte-integrations/connectors/destination-bigquery/src/main/kotlin/io/airbyte/integrations/destination/bigquery/write/typing_deduping/direct_load_tables/BigqueryDirectLoadNativeTableOperations.kt#L337) and [SQL Server](https://github.com/airbytehq/airbyte/blob/ab668d2438f7cbf1a170860bb70e6c143c0c05ff/airbyte-integrations/connectors/destination-mssql/src/main/kotlin/io/airbyte/integrations/destination/mssql/v2/MSSQLQueryBuilder.kt#L288-L298).
  - A **returning column** is a kept column that the stream declares again. With the same type and shape, readers see its stored values again, and it is NULL in the rows that a run wrote without it, until a run sends them again. With another type or shape, it is empty in each stored row: the destination converts none of its old values, and none of them fails the copy. The tests are in `kept-columns.test.ts` of [SQLite](../destinations/sqlite/src/kept-columns.test.ts), [Postgres](../destinations/postgresql/src/kept-columns.test.ts) and [SQL Server](../destinations/sqlserver/src/kept-columns.test.ts).
  - The destination knows a returning column by its stored [name](#names), not by its field. For example, the field `unit price` leaves the stream, and later a new field `unit-price` arrives. Both have the stored name `unit_price`. When the type and shape are the same, the new field shows the values of the old field in each row that no run sends again.
  - The destination converts a scalar column with a new scalar type.
  - A stored value that the new type cannot hold fails the copy with a `StoredRowsRefusedError` whose `refusal` is `'type'`. The error names the column. The table and the checkpoint stay as they were. Clear the copy to load it again, or change the stream so that the value fits. The exception is a stream that declares `listsEveryRow`, in a mode other than `append`: its upstream holds every row that the copy keeps, so the destination loads the stream again into a [hidden target](#resets) of the new shape. The checkpoint starts over, and the hidden target takes the place of the target when the stream ends ([ADR 0052](./docs/adr/0052-a-stream-whose-every-sync-lists-every-row-declares-it-so-a-destination-can-load-it-again-from-its-upstream.md)).
  - A SQL destination never converts a list, a struct or an open object whose shape changed, or a scalar that became one of them, or the reverse. Examples are a list whose items become text, a struct that gains a field, and a list whose items may now be null. When a stored row holds a value of that column, the copy fails with the same `StoredRowsRefusedError`, whose `refusal` is `'type'`, also when the value would fit the new shape. The message gives both sides, for example `column parts is integer[] in the table, and is text[] in the stream`. A stream that declares `listsEveryRow` loads again as above, in a mode other than `append`.
  - A column that is NULL in every stored row takes any new shape, and the rows and the checkpoint stay. The tests are in `nested-values.test.ts` of [SQLite](../destinations/sqlite/src/nested-values.test.ts), [Postgres](../destinations/postgresql/src/nested-values.test.ts) and [SQL Server](../destinations/sqlserver/src/nested-values.test.ts).
  - The Parquet destination changes no file that it wrote. An added or a removed column shows only in the files after it, and an `append` takes only some changes of the type of a column, such as `integer` to `int64`: [its README](../destinations/parquet/README.md#errors) lists them, and any other change fails with the same error ([its ADR 0005](../destinations/parquet/docs/adr/0005-each-file-keeps-the-columns-it-was-written-with.md)).
  - Rows that the upstream does not hold now stay. Examples are notifications that the upstream forgot, or activity that expired.
- **An overwrite** (`overwrite` or `overwrite_dedup`) that ends with no failure leaves only the rows of its extraction, in each destination. What happens to a kept column depends on the destination:
  - The Parquet destination, which takes only `overwrite`, writes a new file with the columns of the stream and renames it over the old one. It keeps no old file, so no old column stays ([its ADR 0001](../destinations/parquet/docs/adr/0001-an-overwritten-table-is-one-file-that-a-rename-replaces.md)).
  - In a SQL destination, a stored target that [fits the stream](#resets) stays, and the overwrite changes its rows by difference. A kept column stays too, for example one that an earlier `append_dedup` load kept.
  - In a SQL destination, a stored target that does not fit the stream, for example because its reader view still shows a field that the stream lost, reloads into a [hidden target](#resets) of the new shape. The hidden target takes the place of the target when the stream ends. It has only the columns of the stream, so no kept column stays. The truncate syncs of Airbyte also [load a new table](https://github.com/airbytehq/airbyte/blob/f847ad015360face1837f5a77c64325f104157f0/airbyte-cdk/bulk/core/load/src/main/kotlin/io/airbyte/cdk/load/table/directload/DirectLoadTableStreamLoader.kt#L222-L246), and they do not alter a table that holds the rows of an earlier sync.
- **A new field gets values from the source**, because the copy resumes from its checkpoint:
  - A snapshot diff emits again each record whose fields changed, because its fingerprint changed.
  - A cursor source whose cursor does not see a new column must record in its state the fields that it read. When a field is added, it reads all rows again, as the [SQL Server source](../sources/microsoft/sql-server/README.md) does. Airbyte leaves this to a [backfill](https://github.com/airbytehq/airbyte-platform/blob/090c5e993543735758a60184546fe87354af3d32/airbyte-commons-worker/src/main/kotlin/io/airbyte/workers/helper/BackfillHelper.kt#L100) setting that clears the state.
- **Changed declarations** stop the copy with `StreamChangeError`, which names them. Airbyte also pauses a connection when its primary key or cursor was [removed](https://github.com/airbytehq/airbyte-platform/blob/090c5e993543735758a60184546fe87354af3d32/airbyte-commons-protocol/src/main/kotlin/io/airbyte/commons/protocol/CatalogDiffHelpers.kt#L320-L350). The host selects one action:
  - `pipeline.reset([copy])` keeps the stored rows and loads again from no checkpoint. This is the refresh of Airbyte that keeps records.
  - `pipeline.clear()` drops the rows. This is the Clear of Airbyte.
- **A cursor field that the stream does not describe now** fails the copy before it reads. The copy must select a different cursor, which gives it a new checkpoint.
- **Stored nullability.** A stored table of a SQL destination is `NOT NULL` only on `loaded_at`, on `committed_in` and on the explicit primary key columns, because a field that is added later has no value on earlier rows. The Postgres destination of Airbyte also adds columns as nullable, because it does not "know what constitutes a reasonable default value for preexisting records" ([source](https://github.com/airbytehq/airbyte/blob/f847ad015360face1837f5a77c64325f104157f0/airbyte-integrations/connectors/destination-postgres/src/main/kotlin/io/airbyte/integrations/destination/postgres/sql/PostgresDirectLoadSqlGenerator.kt#L608-L615)). The destination still checks each record that it writes for its required fields, and a deduplicating load refuses a NULL key or cursor.

### Target ownership

A target has one writer. Airbyte has the same rule: one stream owns one table, and ["more than one Airbyte connection to sync to the same destination stream… isn't permitted"](https://github.com/airbytehq/airbyte/blob/65c1b23b53ca4929ff18adbc3a3ef92666a3fffe/docs/platform/using-airbyte/configuring-schema.md#L42-L54). An overwrite empties the full target, and a snapshot copy deletes keys that it saw before. Thus the rows of a second writer would be lost. See [ADR 0008](./docs/adr/0008-a-target-has-one-writer.md).

- The writer is the `id` of the copy. For a copy with no `id`, the writer is the source identity and the stream name.
- Each destination records the writer of each target in the reserved table `_elt_writers`. It stores the writer with the target, in the commit of its first load.
- Before a copy extracts or changes anything, the target refuses each other writer with `TargetOwnedError`. The error names the two writers.
- Two copies that load one new target at the same time both pass that check, because neither has committed yet. Thus the first commit of a load checks the writer again, in its own transaction. The commit that comes second fails its copy with `TargetOwnedError`, and it leaves neither its rows nor its checkpoint.
- The writer that owns the target can change its own mode or key.
- `location(target)` of a destination is the address of the target in the destination: `"schema"."table"` for Postgres, and the table name for SQLite. It has no path, host or credential. Thus a database that moves to a different folder, or that a host reaches through a different host name, keeps its checkpoints and its stored files. See [ADR 0009](./docs/adr/0009-a-target-is-named-by-its-address-inside-the-destination.md).

To reset or reassign a target, clear it with the copy that owns it, as the Clear of Airbyte does:

- `pipeline.clear()` clears every copy. `pipeline.clear([copy])` sends each copy to its connection, so `pipeline.clear(connection.steps)` clears the copies of one connection.
- A clear resets the checkpoint of the copy, which fences a live run of it, empties the target and releases its writer, all in one transaction. The next run loads again from the start. When a clear fails or its process stops before the commit, the rows and the checkpoint both stay, so the next run of an append adds no row a second time ([ADR 0054](./docs/adr/0054-a-clear-empties-the-target-in-the-transaction-that-resets-its-checkpoint.md)).
- A clear empties a table. It does not drop it. Thus views over the table, such as the [warehouse](../../infra/README.md) views, continue to work.
- A clear forgets the rows that it removes, as Delta Lake's `VACUUM` after a `DELETE` does: the history of the table keeps none of them, their stored files go, and each position before the clear expires, because no reading can read it exactly. Thus a host that must keep nothing of a scope, such as data that it no longer may hold, clears the copy and loads it again ([ADR 0023](./docs/adr/0023-a-clear-forgets-the-rows-it-removes.md)).
- After the copies, a clear removes from each derived dataset what it made of the rows that went, such as the text of an attachment or a vector, also from its history. It makes nothing and calls no model. The rows made of a copy that you did not clear stay, and the next run makes again a row whose input held both. When a dataset cannot remove its rows, the others still do, and the clear rejects with a `DerivedDatasetError`, or a `DerivedDatasetsError` for more than one. Run the same clear again to remove the rest ([ADR 0063](./docs/adr/0063-a-clear-removes-what-the-derived-datasets-made-of-the-rows-it-removes.md)).
- A clear refuses a target that a different writer owns, and then the checkpoint of the copy stays.
- A target that a person dropped by hand also releases its writer. Its copy loads it again from no checkpoint, because a resume would load only what changed since the checkpoint.

Several properties or accounts share tables through one [partitioned stream](#partitioned-streams), which is one writer.

## Keys, cursors and schemas

Three different things control identity:

- `Stream.primaryKey` is the identity of the source, as `sourceDefinedCursor` is its cursor (Airbyte calls the key `source_defined_primary_key`). A deduplicating copy of a stream that declares a key uses that key. The key alone does not make a SQL unique constraint, and it does not select deduplication. The key is an identity that the upstream enforces, and no source deduplicates rows ([ADR 0022](./docs/adr/0022-a-stream-s-key-is-an-identity-its-upstream-enforces.md)).
- The `Copy` option `primaryKey: ['id']` or `['tenantId', 'id']` selects the identity only for a stream that declares no key. A run refuses `primaryKey` for a stream with a key before it reads, when it configures the copy: `Stream <name> defines its own primary key; omit primaryKey`.
- `.primaryKey()` on a SQLite column is a physical constraint. An append that conflicts with it fails and rolls back that copy. It never becomes an update.

Rules for keys and cursors:

- The two deduplication modes need a key: the key of the stream, or the `primaryKey` of the copy for a stream with no key. Otherwise the copy fails with `Stream <name> declares no primary key; select primaryKey`.
- A load that does not deduplicate refuses `primaryKey` and `dedupPolicy`.
- `cursor_newer` needs `cursorField`. `replace` works with no cursor.
- A stream with `sourceDefinedCursor` has no cursor field. Its copies do not give `cursorField`. Its deduplicating loads use `replace`, and they refuse `cursor_newer`.
- A stream can declare `defaultCursorField: [field]`, as Airbyte's `default_cursor_field`. An incremental copy, or a `cursor_newer` copy, that gives no `cursorField` then compares that field. A stream with `sourceDefinedCursor` cannot declare it.
- An incremental copy of any other stream needs `cursorField`. A full refresh with `append` or `overwrite` refuses `cursorField`.
- The fields must be scalar properties at the top level, with one JSON Schema type that is not null.
- A key can be text, a finite number, a safe integer or a boolean. A cursor can be text or a number.
- A key or a cursor with a [string format](#string-formats) must have its canonical form. A `decimal` field and a base64 field can be keys. They cannot be cursors, because their text does not sort as their values do.
- A missing value or a null value fails. Composite keys are possible. Nested field paths and nullable keys or cursors are not possible.
- An explicit SQL projection must have all the key fields and the cursor, with types that agree.

The greatest cursor wins:

- After validation, the destination ignores a record with a lower cursor.
- With equal cursors, the record that the destination stored first stays, also across runs. Thus a replay gives the same rows. A source that changes the content of a record and does not change its cursor cannot show the two versions apart.
- Text compares by its UTF-8 bytes, as SQLite `BINARY` does. `int64` text compares as 64-bit integers.
- Each value of a `date`, `date-time`, `date-time-local` or `time-local` field has the same width, so its byte order is its time order.
- The destination validates each observation, also a version that loses.

Each property of a stream has one of four kinds of field schema, which nest in each other at any depth (#10098, [ADR 0057](./docs/adr/0057-a-field-schema-is-recursive-a-struct-has-exactly-its-declared-keys-and-a-changed-inner-shape-refuses-the-stored-rows.md)):

| Kind        | Field schema                                                                | Value                                                |
| ----------- | --------------------------------------------------------------------------- | ---------------------------------------------------- |
| Scalar      | `type` is `string`, `integer`, `number` or `boolean`                        | One value, with its [string format](#string-formats) |
| List        | `type: 'array'`, with `items`: a field schema of any kind                   | An array of items of that schema, also an empty one  |
| Struct      | `type: 'object'`, with `properties`, and `required` that names each of them | An object that has exactly those fields              |
| Open object | `type: 'object'`, with no `properties`                                      | An object with any keys and any JSON values          |

```ts
const properties = {
  id: { type: 'string' },
  // A struct, which may be null.
  address: {
    type: ['object', 'null'],
    properties: {
      city: { type: 'string' },
      floor: { type: ['integer', 'null'] },
    },
    required: ['city', 'floor'],
  },
  // A list of lists, whose numbers may be null.
  grid: {
    type: 'array',
    items: { type: 'array', items: { type: ['number', 'null'] } },
  },
  // A map: a list of key and value objects.
  attributes: {
    type: 'array',
    items: {
      type: 'object',
      properties: { key: { type: 'string' }, value: { type: 'integer' } },
      required: ['key', 'value'],
    },
  },
  // An open object.
  extra: { type: 'object' },
} as const;
```

- **Null.** A value may be null only where its own `type` has `'null'` beside its one type. This is true for a property, for an item of a list and for a field of a struct. Thus `items: { type: ['string', 'null'] }` is a list that can hold null items.
- **A map** is a list of structs with a key and a value. An open object is for keys that the source does not know before it reads, with values of any JSON type.
- **Constraints.** An `enum`, a range, a `minLength` and a format belong to a scalar, at any depth. A list, a struct and an open object take none of them.
- **`new Stream()` refuses a schema that is not one of these kinds**, before any read. Examples are a field with two types, a struct that does not require each of its properties, and a list with a `format`. The error is a `TypeError`, such as `Stream orders.field declares an unsupported type`, and its `cause` gives the reason. `validateRecords` and `schemaColumns` refuse the same schemas.
- **`validateRecords` checks each value at each depth.** It refuses a struct with a missing or an extra field. Inside a list, a struct or an open object it also refuses `-0`, because the value travels as JSON text, which drops the sign, and a hole in a list. An open object takes only values that JSON carries with no change, so it refuses a `Date`. The error names the property of the stream, not the value: `Test returned invalid orders.grid`.
- **Depth.** A value nests at most 1,000 levels of lists and objects. A field schema also nests at most 1,000 levels, and a struct takes two of them, one for itself and one for its `properties`. A destination can hold fewer: SQL Server reads JSON of at most 128 levels, so it refuses a field that declares more ([`sql-server-column.ts`](../destinations/sqlserver/src/sql-server-column.ts)).
- **A list or a different stream.** A list holds values of its record, such as keywords, counts for each day or a page's language copies. A collection whose members are records of their own, with a key and a lifetime, is a different stream of rows.
- **Keys and cursors.** A list, a struct and an open object cannot be a key or a cursor.

The tests are in [`src/nested-fields.test.ts`](./src/nested-fields.test.ts).

### String formats

A string property can declare its form. Thus a value that a JSON number or a JavaScript `Date` would round keeps its exact value. `validateRecords` accepts one form of each value:

| Schema                                                    | Value                                                                           | Example                        |
| --------------------------------------------------------- | ------------------------------------------------------------------------------- | ------------------------------ |
| `format: 'date-time'`, `precision` 0–9 (3 when not given) | A UTC instant that ends in `Z`, with `precision` fraction digits                | `2025-01-02T03:04:05.1234567Z` |
| `format: 'date-time-local'`, `precision` 0–9 (3)          | A date and a time of a wall clock, with no zone                                 | `9999-12-31T23:59:59.9999999`  |
| `format: 'time-local'`, `precision` 0–9 (3)               | A time of day with no zone                                                      | `23:59:59`                     |
| `format: 'date'`                                          | A calendar date                                                                 | `2024-02-29`                   |
| `format: 'int64'`                                         | A signed 64-bit integer with no leading zeros                                   | `-9223372036854775808`         |
| `format: 'decimal'`, optional `precision` and `scale`     | An exact decimal: `scale` fraction digits when declared, else no trailing zeros | `922337203685477.5807`         |
| `contentEncoding: 'base64'`                               | Bytes as padded RFC 4648 base64                                                 | `AAEC/w==`                     |

- `date-time-local`, `time-local`, `int64` and `decimal` are names from the OpenAPI format registry. The `time` format of JSON Schema requires an offset, so it cannot hold a time of day with no offset.
- `precision` and `scale` have the meaning that they have in SQL.
- elt refuses a declaration that combines these keywords in a different way, or that puts them on a type that is not a string.
- Each destination stores a format in a type that keeps it exact. See the mappings of [SQLite](../destinations/sqlite/README.md#columns) and [Postgres](../destinations/postgresql/README.md#columns).

### Names

A SQL destination gives each column, table and reader view a name that it can hold. It uses the rule of Airbyte, so a field with any name loads:

1. The compatibility decomposition of Unicode (NFKD) separates each mark, and the destination removes the mark (`spécial` becomes `special`).
2. Each sequence of whitespace becomes one `_`.
3. Each other character that is not in `[A-Za-z0-9_]` becomes `_` (`名前` becomes `__`). The case stays.
4. A name that starts with `_elt_`, in any case, loses its first `_` (`_elt_seq` becomes `elt_seq`), because elt names its own tables and columns with `_elt_`.
5. An empty name becomes `_`.
6. A name that starts with a digit gets a `_` in front (`1st` becomes `_1st`).

- Columns get their names in the order of the fields. When an earlier column has the name, the field gets `_1`, then `_2` and so on, after it (`a b` becomes `a_b`, and a later `a_b` becomes `a_b_1`).
- The names that the destination writes come first. In the three SQL destinations they are `loaded_at`, `committed_in`, `_elt_row_hash` and `replaced_in`. SQLite also has `_rowid_`, Postgres has the system column names `xmin`, `xmax`, `cmin`, `cmax`, `ctid` and `tableoid`, and SQL Server has `_elt_row` and `_elt_key_hash` (`packages/destinations/sqlserver/src/sql-server-identifiers.ts`). Thus a field `loaded_at` becomes `loaded_at_1`.
- Postgres compares names with their case. SQLite compares names without ASCII case, so `Foo` and `foo` become `Foo` and `foo_1`.
- A table or view does not see the names of other tables. When the rule changes its name, the name gets `_` and the first 8 hex digits of the SHA-256 of the requested name (`dbo.a b` becomes `dbo_a_b_<hash>`). Thus two requested names never share a table.
- Postgres keeps only 63 bytes of a name. A longer name keeps its first 54 bytes, then `_` and the first 8 hex digits of the SHA-256 of the field or the requested name. SQLite has no length limit.
- When the rule changes a column name, the column description ends with `Source field: "<field>".` The catalog shows that description, so a reader can find the field.
- The names come only from the fields of the stream, so each run gives the same names. A change of fields evolves the stored table ([shape changes](#shape-changes)).
- Schema names and the names of published views do not change, because the SQL of the caller uses them. A destination refuses such a name when it cannot hold it.

## Incremental copies and checkpoints

- An incremental copy needs a stable `id`. The destination keeps its checkpoints ([checkpoints](#checkpoints)).
- The IDs must be different across all connections of a pipeline. Each ID has its own progress.
- A connection copies each stream one time. To load one stream into two targets, use two connections with two IDs (see [read context](#read-context)).

The read:

- `Source.read(catalog, resumed, options)` gives each extract of an incremental stream its committed state, or `null` on its first run. `extract` gets it as `state`.
- `extract` emits records `{ stream, data }`, [deletions](#deletions) `{ type: 'DELETE', stream, key }` (with `cursor` for a `cursor_newer` copy), [resets](#resets) `{ type: 'RESET', stream }` and checkpoints `{ type: 'STATE', stream, state }`.
- Their text must be well-formed Unicode. A string or a field name with a lone surrogate fails its stream, because SQLite would store U+FFFD and Postgres refuses it.
- The state belongs to the source. It must go into JSON and come back with no change. Destinations do not read it.

Map states ([ADR 0038](./docs/adr/0038-a-copys-checkpoint-is-a-partition-of-a-consumer-group-kept-by-the-destination-and-a-commit-writes-the-stage-in-its-transaction.md)):

- A state that holds one record for each key, such as each URL that a crawl knows, keeps those records in map states of `@zukhruf/checkpoint`. A commit then writes only what changed, not every key again.
- `extract` gets the map states of its stream, or of its partition, as its last argument, `states: PartitionStates`. `states.state('crawl', format)` is the map state `crawl`, read and written with `format`, a `Format` with a version. `get`, `has` and `entries` read the committed values with the extract's changes over them; `set`, `delete` and `clear` change them.
- The next `STATE` commits the changes with its state. A `STATE` carries no keyed values.
- The map states belong to the partition: two partitions that set one key keep two values, and each partition's `extract` reads only its own. A partition that the stream no longer lists loses its checkpoint and its map states after the stream's first commit.
- A source that RESETs clears its own map states, as a Flink operator does. A reset of the copy, a new target and a reload that starts over leave no map state.
- A value of a map state of `diffGroupedSnapshot` or of the web source must go into JSON and come back with no change, or the stream fails with "Checkpoint state <name> value <key> must be losslessly JSON serializable". `lossless(value)` and `wellFormed(value, path)` of `@eltjs/elt` give the check.

Each checkpoint is a commit point, as in Airbyte:

- The stage commits all that came before the checkpoint in the transaction of the checkpoint commit, so the rows and the checkpoint commit together.
- A run that fails later keeps each checkpoint that it committed, and the next run resumes from the last one.
- With no commit there is no progress, also when the source changes its input state.
- When `extract` throws, `Source.read` does not throw. It reports a `FAILED` stream status for that partition or stream, as the error trace of Airbyte does. The stage of the stream discards what it staged after its last checkpoint, and it commits nothing more until the next checkpoint.
- A source tells of a failed read with a throw. It never yields nothing in place of a throw.
- A full refresh has no checkpoints. It commits one time, at the end, and a failure keeps the earlier target.

The key of a checkpoint:

- The consumer group is the name of the connection. Renaming a connection starts its checkpoints over.
- The stream of the checkpoint is the copy's `id`, the source identity, the `location` of the target and the selected configuration. A copy whose input changes any of them has a new checkpoint, and the old one stays until a reset.
- The partition is the scope of a partition of a partitioned stream, or `'0'`.
- The columns of a target are not part of the key. Thus a changed field keeps the checkpoint, also when the target declares its columns, and the destination evolves its target.
- The position of each partition holds the declarations of its stream. A changed declaration stops the copy with `StreamChangeError` until the host resets or clears it ([shape changes](#shape-changes)).
- A changed description only updates the comments of the target.

```ts
await pipeline.reset([copy]); // The next read starts from null; the destination data stays.
await pipeline.run();
```

- `pipeline.reset(steps)` keeps the loaded rows, as the refresh of Airbyte that keeps records. A reset of append progress can duplicate data. A reset of deduplicated progress reconciles the records that the source gives again.
- To drop the rows also, [clear the copy](#target-ownership).

Delivery is **exactly once** in the destinations of this repository:

- The SQLite, Postgres and SQL Server destinations commit a stage's rows in the transaction of the checkpoint commit. The Parquet destination commits the name of the file there, and puts the file in place after it, so each row also arrives exactly once ([its ADR 0002](../destinations/parquet/docs/adr/0002-a-commit-saves-its-checkpoint-and-the-name-of-its-file-before-the-file-appears.md)).
- A destination whose checkpoints are elsewhere than its rows commits the rows first and the checkpoint after. When the checkpoint commit then fails, the copy reports "Checkpoint <id> was not saved after the destination committed; the next run replays from the last saved checkpoint" with the committed counts: at least once.
- elt has no full refresh that resumes.

### Checkpoints

A copy's checkpoint is a partition of a consumer group of `@zukhruf/checkpoint`, and the destination keeps it on the connection of its load ([ADR 0038](./docs/adr/0038-a-copys-checkpoint-is-a-partition-of-a-consumer-group-kept-by-the-destination-and-a-commit-writes-the-stage-in-its-transaction.md)).

- `Load.checkpoints` is the destination's `CheckpointStore<E>` of `@zukhruf/checkpoint`, typed by the engine `E` of the database that keeps it, and `Destination.checkpoints()` opens it on a connection of its own for a reset or a clear.
- Each run claims every partition that it reads before it prepares the targets. The newest claim owns a partition: the older run's next commit throws `CheckpointFencedError` and writes nothing, and its copy ends cancelled with that failure. A watch does not load a fenced copy again under its retry.
- With each checkpoint, the position records whether a reload is open ([resets](#resets)). The completion of the reload commits it closed.
- A position that its format cannot read fails the copy with `IncompatibleCheckpointError`, and a stored row that does not parse with `CorruptCheckpointError`. A reset repairs both.
- The destination names the [failure type](#failure-types) of each error of its checkpoints.

| Destination            | Where the checkpoints are                                                 |
| ---------------------- | ------------------------------------------------------------------------- |
| `SQLiteDestination`    | [its file](../destinations/sqlite/README.md#checkpoints)                  |
| `PostgresDestination`  | [`_warehouse`](../destinations/postgresql/README.md#checkpoints)          |
| `SqlServerDestination` | [the warehouse's schema](../destinations/sqlserver/README.md#checkpoints) |

## Snapshot streams

A source with no change feed can still load incrementally with `diffSnapshot(configuration, records, states, { policy, signal })`. This is a [snapshot differential](https://github.com/JanuaryLabs/zukhruf/tree/main/packages/snapshot-differential#readme) (Labio and Garcia-Molina, VLDB 1996). The recipe [Write a source for an upstream with no change feed](./docs/recipes/write-a-source-for-an-upstream-with-no-change-feed.md) gives a full source that uses it.

`SnapshotDifferential` of `@zukhruf/snapshot-differential` compares one scan with the earlier snapshot, and gives the inserts, the updates, the deletions and the new state. It knows nothing of a copy. `diffSnapshot` and `diffGroupedSnapshot` of elt use it, and add what a copy needs (`src/core/snapshot.ts`):

- **The check of the copy.** The stream must declare `sourceDefinedCursor`. The key is the `primaryKey` of the stream, and each key value is checked as a deduplicating copy reads it. A stream that declares `listsEveryRow` gives no policy: the diff judges with `ClosedWorld`, and refuses `rereads`. Any other stream that declares `emitsDeletes` must give a policy. A stream that does not declare it gives no policy, and each vanished key leaves the snapshot with no `DELETE`. A declaration that breaks these rules fails with a `TypeError` that names the stream, and a key value that is not valid fails with a `TypeError` that names the field.
- **The full refresh.** A copy that is not incremental does not compare. The diff emits each record of the scan and saves no state.
- **The messages of a source.** Each change becomes a record of the stream, a `DELETE` with the fields of the `primaryKey`, or the `STATE` of the stream.
- **The stop.** The diff gives the event loop a turn and checks `signal`, so a cancelled run stops (see **Stop** below).

- The stream declares `sourceDefinedCursor`. It declares `emitsDeletes` when its upstream deletes records. A [forgetting upstream](#forgetting-upstreams) does not declare it.
- A stream whose every read lists every row that its upstream holds, or every row of each partition that it reads, also declares `listsEveryRow`: a key that the read does not list was deleted. The copy then holds no row that its upstream does not, so a destination can load the stream again from its upstream ([ADR 0052](./docs/adr/0052-a-stream-whose-every-sync-lists-every-row-declares-it-so-a-destination-can-load-it-again-from-its-upstream.md)). The constructor refuses it on a stream that does not declare `emitsDeletes` or that declares `expiresBy`.
- The source gives one complete scan, the map states of its extract, the deletion policy of a stream that does not declare `listsEveryRow`, and the signal of the run that its `extract` gets:

```ts
new Stream({
  name: 'tasks',
  jsonSchema,
  primaryKey: ['id'],
  supportedSyncModes: ['full_refresh', 'incremental'],
  sourceDefinedCursor: true,
  emitsDeletes: true,
  listsEveryRow: true,
});

protected override async *extract(configuration, state, partition, context, signal, states) {
  yield* diffSnapshot(configuration, this.scan(configuration.stream), states, {
    signal,
  });
}
```

- The snapshot is the map state `snapshot` of the stream, or of the partition: one value for each key, the SHA-256 of the record under the JSON of the key values.
- **Where the snapshot is during a pass.** When the extract starts, the diff fills a `SqliteSnapshotIndex` of `@zukhruf/snapshot-differential/sqlite` from the map state. The index keeps the snapshot in an anonymous temporary file of SQLite, which goes when the extract ends, also when the process dies. The diff asks it about one key at a time, so the heap of a pass does not grow with the keys of the stream ([ADR 0045](./docs/adr/0045-a-snapshot-pass-keeps-its-snapshot-in-a-sqlite-index-and-a-whole-scan-commits-a-state-every-10000-changes.md)). The passes of a connection in one run or one watch keep the index, and the next pass diffs against it with no read of the store, as long as no other claim or reset came between and the last commit is the one that the index equals. In every other case, such as the first pass or a pass after another process committed, the diff reads the whole map state from the store to fill a new index ([ADR 0049](./docs/adr/0049-a-connection-keeps-each-snapshot-index-from-one-pass-to-the-next-while-it-equals-the-checkpoint.md)).
- Each run emits new or changed records, a `DELETE` for each vanished key that the policy judges deleted, and then a `STATE`, whose state is `null`, or the `to` of `state` (below). Each `STATE` commits only the keys whose value changed, so the position of the checkpoint stays small.
- Records that did not change make no writes.
- The first run (an empty snapshot) loads all records and deletes nothing.
- **A large scan commits a `STATE` every 10,000 changes.** A scan in one call gives its diff `stateEvery: 10_000` of `@zukhruf/snapshot-differential`: after every 10,000 inserts and updates, the diff writes the entries that it put since the last `STATE` into the map state and yields a `STATE`, which commits them with the records before it. Thus no `STATE` holds the changes of a whole first load, and a pass that stops keeps what it committed. The next pass is a complete scan against those entries: it skips the keys that did not change, and judges the rest. The diff keeps one set of listed keys for the whole scan, and judges the vanished keys once, in the last `STATE`. A scan of fewer changes commits once. A call that gives `continues` is a part that the source cut itself by the pages of its upstream, and its diff yields one `STATE`, at its end.
- **A state of the source moves only with the last `STATE`.** A source that keeps a state of its own beside the snapshot, such as the day from which its next read starts, gives it to the diff as `state: { from, to }`: `from` is the state that the extract got, which the last `STATE` committed, and `to` is the state after this scan. Each `STATE` before the last carries `from`, and the last carries `to`. A `STATE` before the last commits only a part of the records of the scan, so a pass that stops after it resumes from the state before the scan and reads those records again. A source that wrote `to` into each `STATE` would lose them. The differential says which state ends the diff: it yields a flush for a state after which the diff goes on, and one finish, its last change ([ADR 0045](./docs/adr/0045-a-snapshot-pass-keeps-its-snapshot-in-a-sqlite-index-and-a-whole-scan-commits-a-state-every-10000-changes.md)). With no `state`, each `STATE` carries `null`.

The policy is a `DeletionPolicy`. It is a Strategy that gives each vanished key a verdict:

- `deleted`: the closed-world assumption. The diff emits a `DELETE`.
- `unknown`: the open-world assumption. The key stays in the snapshot, and the next run judges it again.
- `expired`: a time to live. The key leaves the snapshot with no `DELETE`.

`ClosedWorld` judges each vanished key deleted; the diff takes it from the `listsEveryRow` declaration of the stream. `Retention(horizon)` is for [expiring upstreams](#expiring-upstreams). `Coverage(covers)` is for [partly held upstreams](#partly-held-upstreams). A source with a different rule writes its own subclass. A stream that declares `emitsDeletes` and not `listsEveryRow` must give a policy. A stream that does not declare `emitsDeletes` gives no policy. A source still gives `ClosedWorld` to a stream whose scan spans runs (`continues`, see [scans in parts](#scans-in-parts)) or repeats only a window (`rereads`). Such a stream does not declare `listsEveryRow`, since one read does not list every row, and a destination treats its rows as rows that exist only in the copy.

- **Replay:** when the checkpoint save fails after the data committed, the next run compares with the older snapshot. It applies the same upserts and deletions again and gets the same rows.
- **Failures:** an empty scan deletes all rows. The source must throw on a failed read. It must never yield an empty collection in place of the read. The diff refuses a key that comes two times in one scan, so a source that reads windows that overlap must remove the duplicates first.
- **Cost:** the source still reads all records on each run. Only the writes of the destination become fewer. The map state holds one key and a fingerprint of 43 characters for each row, so it grows with the stream, and a run that changes one record writes one key.
- **Stop:** a scan that finds no change yields no message until its state. A scan that never waits for I/O would make all other tasks of the process wait until it ends, also the stop of the host. Thus the diff gives the event loop a turn (`setImmediate`) after each 1,000 items, and checks `signal` at each record or group. A count of items, not a time, sets the turns, so the diff reads no clock. An item diffs in microseconds, so a turn comes in a few milliseconds (5499b8cc). A cancelled run stops in moments. It never ends as a complete scan, which could delete the keys that it did not read. `signal` is required, so no source can leave it out.
- **Reset:** a reset of the checkpoint makes the next run load all records again, but it forgets which rows exist. Rows that the upstream deleted in that time stay. Reset and clear the target together, or run a full refresh with `overwrite`.
- **Full refresh:** the source calls `diffSnapshot` in the same way in the two sync modes. In a full refresh, the diff checks the declaration of the stream as an incremental copy does. Then it emits each record of the scan, one at a time, as the scan yields it, and it saves no state. The copy replaces its target, so it compares nothing. The CDK of Airbyte does the same: `Stream.read` selects its checkpoint reader by the sync mode, so the mode stays a concern of the framework and never gets to the code of the stream.

### Grouped snapshots

Some records come from inputs that the source can fingerprint and not read, such as files whose stat identifies their content. For them, `diffGroupedSnapshot(configuration, groups, snapshot, { policy, signal })`, with the snapshot that `resumeGroupedSnapshot(configuration, states)` gives, does not read the unchanged inputs:

```ts
protected override async *extract(configuration, state, partition, context, signal, states) {
  await using snapshot = await resumeGroupedSnapshot(configuration, states);
  yield* diffGroupedSnapshot(
    configuration,
    this.files(configuration.stream),
    snapshot,
    { signal }, // the stream declares listsEveryRow: the diff judges with ClosedWorld
  );
}
```

- Each group is `{ key, fingerprint, records() }`: one input, a fingerprint of it, and a function that reads its records.
- In an incremental copy, a group whose fingerprint is equal to the saved fingerprint of its key keeps its saved rows. The diff does not call its `records()`. The diff reads and compares each other group, and each group whose fingerprint is `null`, record by record.
- A source that knows that a group did not change can give a kept group, `{ key, kept: true }`, with no fingerprint. The group keeps its saved rows. A kept group that the snapshot does not have fails the diff. A full refresh reads each group, so it refuses a kept group.
- A source that could not read an input, such as a page that answered 503, can give a failed group, `{ key, failed: true }`. The group keeps its saved rows, so a failure deletes nothing, and a row that another group gives moved out of it. A failed group that the snapshot does not have keeps nothing. A full refresh gives no rows for a failed group: the failure fails the read, so the target keeps its last complete scan.
- **The snapshot is in map states** ([ADR 0038](./docs/adr/0038-a-copys-checkpoint-is-a-partition-of-a-consumer-group-kept-by-the-destination-and-a-commit-writes-the-stage-in-its-transaction.md)). It has three keyed collections, each in its own [map state](#incremental-copies-and-checkpoints) of the stream, and of the partition for a partitioned stream: `diff` has `<group key>: { fingerprint, snapshot }`, with `snapshot` as above; `diff:unknown` has `<key>: { saved, holder? }`, the keys that the policy judged unknown, the keys that wait for the last part of a scan in parts, and the keys that vanished from a group read before a `STATE` of a whole scan, with the group that held them; `diff:listed` has `<group key>: true`, the groups that the earlier parts of an open scan listed. `resumeGroupedSnapshot(configuration, states)` fills a `SqliteGroupedSnapshotIndex` from the three map states, which checks each value, and gives a `ResumedGroupedSnapshot` that holds the index with the map states it was resumed from. The diff asks the index about one group at a time, so a pass holds one group of the snapshot, not all of it ([ADR 0045](./docs/adr/0045-a-snapshot-pass-keeps-its-snapshot-in-a-sqlite-index-and-a-whole-scan-commits-a-state-every-10000-changes.md)). The caller disposes of it with `await using`, and passes it whole to `diffGroupedSnapshot(configuration, groups, snapshot, options)`, so a diff cannot pair an index with the map states of another snapshot. The snapshot is empty on the first run, and in a full refresh, which reads no map state. In a pipeline, the passes of a connection in one run or one watch keep the grouped index as they keep the index of `diffSnapshot`, and `resumeGroupedSnapshot` gives the kept one with no read of the store while it equals the checkpoint; the caller's disposal leaves that index open ([ADR 0049](./docs/adr/0049-a-connection-keeps-each-snapshot-index-from-one-pass-to-the-next-while-it-equals-the-checkpoint.md)).
- **A commit writes what changed.** The `STATE` of the diff has `state: null`, or the `from` or `to` of its `state` option, and the diff sets and deletes in the map states only the values that changed: each group that the diff read and that changed, a group that a record moved out of, the unknown keys that changed, and the groups that a part lists for the first time in its scan. The part that ends a scan removes every listed group. Thus a part that reads one page writes the value of that page and its listed value, not the whole snapshot.
- **A scan in several calls.** Each diff leaves in the index the snapshot of its scan. A source that diffs one scan in several calls of one `extract`, as the web source diffs each page of a crawl, gives the same index to each call, and yields `{ type: 'STATE', stream, state }` with a `state` of its own. A source that diffs once yields the messages as they are.
- **A large scan commits a `STATE` every 10,000 changes**, as for `diffSnapshot`. The `STATE` comes after the group that brings the changes to 10,000 or more, so a group of more records is in one `STATE`. Each `STATE` also puts the groups that a record moved out of, so the committed map states hold each key once.
- **Deletions:** the policy judges each key that no group gave in this run, kept or read. With `ClosedWorld`, a vanished input deletes its rows, and a changed input deletes the rows that it does not give now. The groups must still come from a complete list: the source lists each input on each run, and it skips only the read.
- **Fingerprints:** a fingerprint must change each time that the records of the group can change, also when the parse code of the source changes. A version constant in the fingerprint does this. A fingerprint that misses a change keeps old rows, and no error tells of it.
- **Moves:** a row that moves to a different group is compared with its earlier fingerprint, wherever it was. Thus it loads only when it changed. The diff refuses a key that comes two times in one run, also from a kept group, and a group key that comes two times in one run.
- **Airbyte:** the [file-based cursor](https://github.com/airbytehq/airbyte-python-cdk/blob/d5536bc78c261a5f7d89595cb811c8bad676e251/airbyte_cdk/sources/file_based/stream/cursor/default_file_based_cursor.py#L82-L111) also skips files that did not change. It uses only the modification time, keeps at most 10,000 files before it uses a time window, and never emits deletions. Groups keep each fingerprint, compare it for equality and not for recency, and delete from the complete list.

### Expiring upstreams

Some upstreams keep records only for a time, and then drop them with no deletion. For example, macOS keeps activity for 28 days, and Safari keeps history for the age that the user set. A snapshot diff would delete those rows also. A stream that declares `expiresBy` keeps them. `expiresBy` is the name of a millisecond `date-time` property that is not null. Its source gives each diff a retention from the horizon from which the upstream keeps records: `diffSnapshot(configuration, records, states, { policy: new Retention(horizon), signal })`, and the same for `diffGroupedSnapshot`. A diff of such a stream with no policy fails.

- **Expiry:** each snapshot entry also saves the `expiresBy` value of the record (`[fingerprint, expiresBy]`). The policy gets it as `{ key, expiresBy }`. A vanished key with a value before the horizon expired: it leaves the snapshot with no `DELETE`, and its row stays. A vanished key at or after the horizon is deleted. Thus a deletion that the upstream makes in its retention still gets to the destination. A source whose upstream also drops records early for another reason passes its own subclass of `Retention`, as `source-apple-activity` does for the records of other devices.
- **The horizon:** the source sets it on each read from the retention rule of the upstream. It never sets it from the oldest record that it finds, because a "clear all" leaves no old record and would make each deletion an expiry. An earlier horizon misses deletions of the oldest records. A later horizon deletes rows that the upstream only expired. Thus sources set it with a margin inside the retention.
- **Returns:** a key that comes back after it expired, such as an event that a different device synced late, loads as new.
- **Bounded state:** expired keys leave the state, so the state grows with what the upstream keeps, not with all that the copy loaded.
- **Rows outlive the upstream:** a clear of the copy, or a full refresh with overwrite, loses each expired row. No run can read it again. A reset keeps them, and a change of the fields of the stream also keeps them ([shape changes](#shape-changes)). Nothing marks a loaded row as expired.
- **Precedent:** the [`delete-insert` of dlt](https://github.com/dlt-hub/dlt/blob/1.30.0/dlt/destinations/sql_jobs.py#L200-L234) and [`scd2` with a `merge_key`](https://github.com/dlt-hub/dlt/blob/1.30.0/dlt/destinations/sql_jobs.py#L969-L990) also remove only rows in what a load loaded again. Airbyte deletes only on change data capture markers, and its [refreshes guide](https://github.com/airbytehq/airbyte/blob/0eef98ff7f266392e6d1e1077e80d66971f2a378/docs/platform/operator-guides/refreshes.md#L36-L96) names a source that "does not retain all of its records" as the case where a truncate loses data. In elt, the source limits deletions by time, because it knows the retention of the upstream.

### Partly held upstreams

Some upstreams hold only a part of their records, and they tell which part. For example, the Slack app keeps the parts of each conversation that it loaded, and it records their ranges. A message that vanished in a range that the cache still holds was deleted. A message out of all ranges only left the cache. The source gives the diff a `Coverage` with the vanished records that the read vouches for:

```ts
import { Coverage } from '@zukhruf/snapshot-differential';

protected override async *extract(configuration, state, partition, scan, signal, states) {
  // A vanished message is deleted only where the app still holds the history.
  yield* diffSnapshot(configuration, this.scan(configuration.stream), states, {
    policy: new Coverage(({ key }) => scan.holds(key.workspaceId, key.channelId, key.ts)),
    signal,
  });
}
```

- **What the predicate gets:** each key that the snapshot has and that the read does not list, as the fields of the primary key. For an [expiring](#expiring-upstreams) stream it also gets the saved `expiresBy`. It returns whether the read covers that record, which means that the record was deleted.
- **Keys with no cover:** a key that the read does not cover is unknown. It stays in the snapshot with no `DELETE`, and its row stays. A later read that covers it and does not list it deletes it, for example when the app loads a conversation again without a message that a person deleted in that time. A later read that lists it with no change writes nothing.
- **State:** the snapshot keeps each unknown key. Thus it grows with the rows that the upstream does not hold now and that no read can judge.
- **Who decides:** only the source knows what its upstream holds now. Thus the rule is an argument of each read, never a declaration of the stream: what a cache holds changes with each read.
- **Rows outlive the upstream**, as for expired rows: a clear of the copy, or a full refresh with overwrite, loses each row with no cover.
- **Precedent:** Airbyte deletes only on change data capture markers, and its Slack source never deletes. The Slack connector of Fivetran reads all history again to find deletes. A read that covers all records does the same.

### Re-read windows

Some reads ask for a window, and the next read asks for a part of it again. For example, Search Console reads each day from the last settled day, because Google can still restate those days. Without help, the snapshot would hold each record that the first read loaded, sixteen months of them, and a later read that starts after a day would see the rows of that day as vanished. The source tells the diff which records the next read reads again:

```ts
// The next read starts at the last settled day.
yield *
  diffSnapshot(configuration, rows, states, {
    policy: new ClosedWorld(),
    rereads: (record) => String(record.date) >= nextStart,
    state: { from: state, to: { date: nextStart } },
    signal,
  });
```

- **What stays:** only the records that `rereads` accepts stay in the saved snapshot. This is the lookback window. Thus the snapshot holds no more than what the next read compares. A record that is not in the snapshot cannot vanish from that read, so its row stays and is never deleted.
- **What is deleted:** a kept record that the next read does not give now. An example is a query that Google stopped to report for a day that the source reads again, or each row of a day that comes back empty.
- **Who decides:** the source sets where its next read starts, from its own checkpoint. Thus `rereads` and that start come from the same value. The source gives that start as the `to` of `state`, so a pass that stops before the last `STATE` reads again from the start before it. When the source keeps fewer records than the next read covers, rows that the read stopped to give stay. When it keeps more, the diff deletes rows that the read did not ask for.
- **Precedent:** the Search Console source of Airbyte reads only final data, and it says that its ["syncs do not delete rows"](https://github.com/airbytehq/airbyte/blob/4bc984c55bafae1fdf1f09d9dcc62fbea0a98241/docs/integrations/sources/google-search-console.md#L246-L247). Fivetran syncs a rollback window of seven days again and does not find deletes. The [`delete-insert` of dlt](https://github.com/dlt-hub/dlt/blob/5084786a456038fab4b4e05f50492a718430d0a6/docs/website/docs/general-usage/merge-loading.md#L22-L29) with a merge key replaces at the destination each day that a load brings. A day that comes back empty brings no merge key, so it keeps its rows.

### Scans in parts

Some upstreams cannot list all records in one run. For example, an API pages slowly and answers a client that reads too much with "Please wait a few minutes", as Instagram does. A profile of 3,479 posts is 106 pages, and a run reads 10. The source lists each page as one part of a scan that later runs continue. The diff deletes only when the scan ends:

```ts
for await (const page of profile.pages(after)) {
  yield *
    diffSnapshot(configuration, page.posts, states, {
      policy: new ClosedWorld(),
      continues: page.hasNext, // more parts follow: delete nothing yet
      signal,
    });
}
```

- **What a reader sees:** a new or changed record loads with the part that lists it. A record that no part of the scan listed is deleted when the part that ends the scan commits. Until then, each row stays.
- **State:** while a scan is open, the map state `snapshot:listed` also keeps the keys that its parts listed. A part is a commit: a run that fails keeps the parts before it, and the next run continues after them.
- **Lag:** a record that is deleted after a part listed it is deleted when the next scan ends. Two parts can list one key. One part cannot list it two times.
- **Precedent:** the resumable full refresh of Airbyte keeps its page token only between the attempts of one job, and its truncate refresh keeps each row hidden until the sync ends. Neither lets one scan continue through syncs that succeed. See [ADR 0002 of snapshot-differential](https://github.com/JanuaryLabs/zukhruf/blob/main/packages/snapshot-differential/docs/adr/0002-a-scan-can-be-listed-in-parts.md).

### Forgetting upstreams

Some upstreams drop records for reasons that they do not record, so nothing shows a deletion apart from the other reasons. For example, Notification Center deletes a notification when its app withdraws it, when the user clears it, when a newer one replaces it, or when it expires, and all of them are the same `DELETE`. A stream over such an upstream does not declare `emitsDeletes`. The diff then never emits a `DELETE`, and each row that it loaded stays.

```ts
// Notification Center forgets notifications: no emitsDeletes, so a vanished
// one keeps its row. Its source diffs each scan as any snapshot stream does.
const notifications = new Stream({
  ...declaration,
  sourceDefinedCursor: true,
});
```

- **What changes:** only deletions. New and changed records load as in each snapshot stream, and a record that did not change writes nothing.
- **Bounded state:** a vanished key leaves the state, so the state holds what the upstream keeps now. A key that comes back loads as new.
- **No policy:** such a stream takes no policy. `expiresBy` needs `emitsDeletes`: an expiring upstream deletes in its retention, a partly held upstream deletes in what it holds, and a forgetting upstream never deletes.
- **Rows outlive the upstream**, as for expired rows: a clear of the copy, or a full refresh with overwrite, loses them. A reset, or a change of the fields of the stream, keeps them. Nothing marks a loaded row as gone from the upstream.
- **Airbyte:** it deletes destination rows only "if your source supports emitting deleting records (e.g. an CDC database source)" ([incremental append + deduped](https://docs.airbyte.com/platform/using-airbyte/core-concepts/sync-modes/incremental-append-deduped)). An incremental stream with no deletions keeps each row that it loaded. In elt this is a declaration on the stream, not a property of the source.

## Load rows that the host holds

A host that holds rows in its own memory or store loads them with an `IterableSource`. It writes no `Source` subclass. It gives a schema, a key and the rows of each stream. dlt does the same with `pipeline.run(data)`, and LangChain with `index(docs)`. See [ADR 0033](./docs/adr/0033-a-host-loads-the-rows-it-holds-through-an-iterable-source.md).

This example loads the tasks that a host holds into one SQLite file. It runs three passes: the first loads two tasks, the second gives one changed task and stops giving the other, and the third gives the same rows again.

```ts
import { DatabaseSync } from 'node:sqlite';

import { SemaphoreSlim } from '@zukhruf/async';
import { open } from '@zukhruf/sqlite-open';

import { Connection, Copy, IterableSource, Pipeline } from '@eltjs/elt';
import {
  SQLiteDestination,
  SQLiteSyncHistory,
  warehouse,
} from '@eltjs/elt-sqlite';

// The rows that the host holds. A real host reads them from its own store.
let tasks = [
  { name: 'fix-git', text: 'Recover the lost commit.', difficulty: 'easy' },
  {
    name: 'build-pmars',
    text: 'Build pMARS from source.',
    difficulty: 'medium',
  },
];

const source = new IterableSource({
  identity: 'tasks',
  streams: {
    tasks: {
      description: 'Each task that the host holds now.',
      jsonSchema: {
        type: 'object',
        description: 'A task.',
        properties: {
          name: { type: 'string', description: 'Name of the task.' },
          text: { type: 'string', description: 'What the task asks.' },
          difficulty: {
            type: 'string',
            enum: ['easy', 'medium', 'hard'],
            description: 'How hard the task is.',
          },
        },
        required: ['name', 'text', 'difficulty'],
      },
      primaryKey: ['name'],
      deletions: 'closed-world',
      snapshot: () => tasks,
    },
  },
});
const sqlite = new SQLiteDestination({ path: './tasks.sqlite' });
// The host applies the warehouse declaration before the first pass.
{
  using database = open(sqlite.path);
  warehouse.apply(database, { rows: 'keep' });
}
const pipeline = new Pipeline({
  history: new SQLiteSyncHistory(),
  clock: globalThis,
  connections: [
    new Connection({
      name: 'tasks',
      source,
      destination: sqlite,
      steps: [
        new Copy(source.streams.tasks, sqlite.table('tasks'), {
          syncMode: 'full_refresh',
          destinationSyncMode: 'overwrite_dedup',
        }),
      ],
    }),
  ],
  admission: new SemaphoreSlim(1),
});

const rows = () =>
  new DatabaseSync('./tasks.sqlite', { readOnly: true })
    .prepare(
      'SELECT name, difficulty, committed_in FROM raw_tasks ORDER BY name',
    )
    .all()
    .map((row) => ({ ...row }));

await pipeline.run();
console.log('first', rows());

// The host changes one task and stops holding the other.
tasks = [
  { name: 'fix-git', text: 'Recover the lost commit.', difficulty: 'hard' },
];
await pipeline.run();
console.log('second', rows());

// The same rows again: no row is written.
await pipeline.run();
console.log('third', rows());
```

Output:

```
first [
  { name: 'build-pmars', difficulty: 'medium', committed_in: 1 },
  { name: 'fix-git', difficulty: 'easy', committed_in: 1 }
]
second [ { name: 'fix-git', difficulty: 'hard', committed_in: 2 } ]
third [ { name: 'fix-git', difficulty: 'hard', committed_in: 2 } ]
```

- **One stream for each key of `streams`.** `source.streams.tasks` is the frozen `Stream` for a `Copy`. It supports `full_refresh` and `incremental`, and it defines its own cursor. The host writes none of these flags.
- **The rows of a pass.** Each pass calls `snapshot({ signal })` one time and pulls the rows as the destination asks for them. The rows can be an `Iterable` or an `AsyncIterable`. elt keeps no buffer: a pass that fails reads the rows again from the host. `signal` is the signal of the run, so rows that wait on the host stop with the run.
- **Deletions.** With `deletions: 'closed-world'`, the host gives every row that it holds, and a row that it stops giving is deleted. The stream then emits deletions. Without it, a row that the host stops giving stays loaded, as in a [forgetting upstream](#forgetting-upstreams). The source has no cleanup option: the sync modes of the copy and `deletions` are the cleanup.
- **A key that comes two times** in one pass fails the read in both sync modes: `Snapshot tasks returned name a twice in one scan`. Two rows for one key show that the key of the host is wrong ([ADR 0022](./docs/adr/0022-a-stream-s-key-is-an-identity-its-upstream-enforces.md)). A key can have more than one field.
- **Rows that did not change write nothing.** A full refresh with `overwrite_dedup` replaces rows by difference in each SQL destination, so the third pass keeps `committed_in` 2. An incremental copy with `append_dedup` compares each row with the [snapshot](#snapshot-streams) in its checkpoint, and keeps that snapshot in the checkpoint of the copy.
- **Which mode.** `full_refresh` with `overwrite_dedup` needs no checkpoint and no copy `id`. Use `incremental` with `append_dedup` when the target is so large that a comparison of the whole target at each pass costs more than a snapshot of about 55 bytes for each row. For 5,500 rows, an unchanged pass took 156-270 ms in a full refresh and 105-199 ms in an incremental copy.
- **`rowVersion`** names a column whose value changes each time the host changes the row, such as a version counter. An incremental copy then compares that value in place of the hash of the row (dlt `row_version_column_name`). **Hazard:** a row whose content changed but whose version did not change keeps its old content. The column must be in `jsonSchema`; the constructor refuses another name with a `TypeError`. A full refresh reads every row and does not use it.
- **Watch.** `source.changed(stream)` tells a watch that the host's rows of the stream changed; the next check, at most one second later, starts a pass. A host whose rows are in a store that it can watch also gives `changeSignal: { gauge: (clock) => gauge, interval, timeout }`. The watch gets a new gauge for each watch, and `changed()` works beside it with the same interval.
- **Coverage** of each pass is `{ description, selection: {} }`, with the `description` of the stream. The [upstream](#how-current-a-stream-is) is `live`, unless the stream gives `upstream: () => Promise<Upstream>`. `configErrors` lists the error classes of the host that the user must fix; the failure type of other errors is `system`.

### Changes since a version

A host that keeps a version for each change, such as an `updated_at` or a sequence number, gives only the changes after the version that elt saved. Its stream has `changes` in place of `snapshot`, and names its `cursorField`. A change is a row, or a tombstone `{ deleted: key, version }` for a row that the host deleted. dlt does the same with `incremental("updated_at")` and `merge` with a `hard_delete` column.

This example runs two passes over the change log of a host. The second pass gives one changed task and a tombstone for the other.

```ts
import { DatabaseSync } from 'node:sqlite';

import { SemaphoreSlim } from '@zukhruf/async';
import { open } from '@zukhruf/sqlite-open';

import { Connection, Copy, IterableSource, Pipeline } from '@eltjs/elt';
import {
  SQLiteDestination,
  SQLiteSyncHistory,
  warehouse,
} from '@eltjs/elt-sqlite';

// The change log of the host: each change has the version that the host gave
// it. A real host reads it from its own store.
let log: (
  | { name: string; text: string; version: number }
  | { deleted: { name: string }; version: number }
)[] = [
  { name: 'fix-git', text: 'Recover the lost commit.', version: 1 },
  { name: 'build-pmars', text: 'Build pMARS from source.', version: 2 },
];

const source = new IterableSource({
  identity: 'tasks',
  streams: {
    tasks: {
      description: 'The tasks that changed after a version.',
      jsonSchema: {
        type: 'object',
        description: 'A task.',
        properties: {
          name: { type: 'string', description: 'Name of the task.' },
          text: { type: 'string', description: 'What the task asks.' },
          version: { type: 'integer', description: 'Version of the task.' },
        },
        required: ['name', 'text', 'version'],
      },
      primaryKey: ['name'],
      cursorField: 'version',
      ordered: true,
      changes: ({ since }) => {
        console.log('since', since);
        return log.filter(({ version }) => since === null || version > since);
      },
    },
  },
});
const sqlite = new SQLiteDestination({ path: './tasks.sqlite' });
// The host applies the warehouse declaration before the first pass.
{
  using database = open(sqlite.path);
  warehouse.apply(database, { rows: 'keep' });
}
const pipeline = new Pipeline({
  history: new SQLiteSyncHistory(),
  clock: globalThis,
  connections: [
    new Connection({
      name: 'tasks',
      source,
      destination: sqlite,
      steps: [
        new Copy(source.streams.tasks, sqlite.table('tasks'), {
          id: 'tasks',
          syncMode: 'incremental',
          destinationSyncMode: 'append_dedup',
        }),
      ],
    }),
  ],
  admission: new SemaphoreSlim(1),
});

const rows = () =>
  new DatabaseSync('./tasks.sqlite', { readOnly: true })
    .prepare('SELECT name, version FROM raw_tasks ORDER BY name')
    .all()
    .map((row) => ({ ...row }));

await pipeline.run();
console.log('first', rows());

// The host changes one task and deletes the other.
log = [
  ...log,
  { name: 'fix-git', text: 'Recover the two lost commits.', version: 3 },
  { deleted: { name: 'build-pmars' }, version: 4 },
];
await pipeline.run();
console.log('second', rows());
```

Output:

```
since null
first [
  { name: 'build-pmars', version: 2 },
  { name: 'fix-git', version: 1 }
]
since 2
second [ { name: 'fix-git', version: 3 } ]
```

- **The host names `cursorField` once.** `source.streams.tasks` supports `full_refresh` and `incremental`, emits deletions, and declares `defaultCursorField: ['version']`, so a copy that selects no `cursorField` compares `version`. Each copy deduplicates with `cursor_newer` on that field. A copy with another `cursorField` or `dedupPolicy` fails the run before a read, with a `TypeError`: `Stream tasks gives changes by version; a copy of it deduplicates with dedupPolicy cursor_newer on cursorField version`.
- **`since`.** Each pass calls `changes({ since, signal })` one time. `since` is the greatest version that the copy saved, or `null` before the first save and in a full refresh. A pass whose rows committed but whose checkpoint did not save gives the same `since` again, so the host gives the same changes again. The replay changes no row.
- **Old changes lose.** A row with a version below the version of the stored row changes nothing, and a tombstone with a version below it deletes nothing ([Deletions](#deletions), [ADR 0032](./docs/adr/0032-a-deletion-older-than-the-stored-row-deletes-nothing.md)). On a tie, the stored row stays.
- **When a pass saves.** Without `ordered`, a pass saves one checkpoint at its end, with the greatest version that it gave. With `ordered: true`, the host promises versions in order, and the pass saves each time the version rises, so a pass that fails halfway keeps what it loaded. Changes that share a version save together: a pass that stops between two changes at version 5 gives `since` 4 again. A version below the version before it fails the stream: `Stream tasks gives ordered changes, but version 7 came after version 9`.
- **A tombstone holds `deleted`**, so the `jsonSchema` of a changes stream cannot declare a property `deleted`; the constructor refuses it with a `TypeError`.
- **Versions** are text or numbers, in the order that the destinations compare them: numbers by value, `int64` text as integers, other text by byte order. `since` and the `version` of a tombstone have the type of the cursor field: a number for `version` above. A nullable or boolean field cannot be the `cursorField`.

## Partitioned streams

One source can read a stream as several partitions, for example one for each Search Console property or each account. The stream declares `partitionKey`, which is a subset of its `primaryKey`. The source lists the partitions from its configuration, and `extract` gets each partition:

```ts
protected override partitions(stream) {
  return this.siteUrls.map(siteUrl => ({ siteUrl }));
}

protected override async *extract(configuration, state, partition) {
  // state is the checkpoint of this partition, or null the first time.
}
```

`Source.read` calls `extract` one time for each partition, in the listed order, and keeps the state of each partition apart. Each partition has a [checkpoint](#checkpoints) of its own, whose key holds the scope of the partition. A `STATE` that `extract` yields for a partition commits the checkpoint of that partition only. Thus a partition that is not read yet, or that fails, keeps the checkpoint that it had ([test](./src/index.test.ts)).

- **New partition:** it gets `null` and starts from the normal start of the source, for example a backfill of the full history. The other partitions resume.
- **Removed partition:** it loses its checkpoint and its map states after the first checkpoint that the stream commits. Its rows stay. When a later read lists it again, it starts from `null`.
- **Identity:** the list of partitions is not part of the source identity or of the checkpoint stream. Thus a partition that you add or remove never invalidates the checkpoints of the others: each partition has its own.
- **Rows:** each record and each `DELETE` key must hold the values of its partition. A row that names a different partition, or no partition, fails that partition. The `partitionKey` fields are members of the `primaryKey` of the stream, so the key of a deduplicating copy always has them.
- **Failures:** as in Airbyte, a partition that fails does not stop the others in an incremental read. The rows of that partition after its last checkpoint are discarded, and it keeps its saved state. Thus the next run tries it again from there. The other partitions commit and move forward. The copy then reports the failed partitions, and the run fails and names each one. elt never skips a failed partition without a report.
- **Full refresh:** the partitions are read in the same way, with no state. An overwrite replaces the full target with all listed partitions. A partition that fails in a full refresh stops the read of the stream, because a full refresh commits nothing after a failure.

`Source.read` asks for the partitions at the start of each read, and a watch asks at its start. Thus a source whose host changes them, for example the inputs of a web stream, gives the list as it is then. The `partitionKey` fields must be different scalar members of the primary key that are not null. The list must have no repeated partition.

- **No partition:** the stream reads nothing. Its checkpoint stays as it is. An Airbyte partition router with no values also gives no slices.

## Read context

A pass is one read of one connection: one `Source.read(catalog, resumed, options)` over each stream that the connection selected, as `read(config, catalog, state)` of Airbyte. `Pipeline.run()` makes one pass for each connection. The source opens one context for the full read, so related streams tell of the same moment of the upstream. Separate reads would let a stream that joins refer to a row that its parent stream never saw.

```ts
class ChatSource extends Source<ChatDatabase> {
  protected override open(streams, signal, states) {
    return ChatDatabase.open(this.path); // AsyncDisposable, disposed when the read ends
  }

  protected override async *extract(configuration, state, partition, database) {
    // database is the read's context
  }
}
```

- **Contract:** each source implements `open(streams, signal, states, clock)`. It gets the streams that the read covers, the signal of the read, the saved states of the read and the clock of the pipeline. The states are a `ReadStates`: `get(stream)` gives the state of a stream with no partitions, or `null`, and `partitions(stream)` gives each saved state of a partitioned stream with its partition. A context whose streams depend on the checkpoint of another stream reads it there, as the web pages source reads the delivery number of each routes stream. An `open` that waits for its upstream gives the signal on, so a cancelled run stops it, as Calendar and Reminders stop their EventKit helper.
  - An upstream with a read transaction holds it (Messages; Notes; Contacts, one time for each account store).
  - An upstream without one reads each selected stream first, in one window with no change, and gives the streams from that snapshot (Calendar and Reminders; see [EventKit consistency](../sdks/apple/eventkit/README.md#consistent-reads)).
  - A source whose streams do not have to agree returns an empty `AsyncDisposableStack` (Search Console).
- **Stream status:** each stream reads as `STARTED`, then its messages, then `ENDED`. A partition or stream that failed adds `FAILED` with its error. Only `Source.read` makes a `StreamStatus`. A `StreamStatus` that `extract` yields fails its stream with a `TypeError`. So does a message that names a stream other than the stream that the source extracts. Thus a stream can never write into the target of a different stream.
- **Interleaving:** `protected concurrency` (1 when not set) sets how many streams read at the same time. Their messages interleave. The read asks a stream for its next message only after the consumer took its last message, so the file of a record stays valid until the consumer moves on. A source that sets a higher value reads its context from several extracts together. The partitions of one stream always read one after the other. The streams of a read are one task group: when one throws outside its extract, the signal that the others read with aborts, so a stream that waits for another ends with the read ([ADR 0018](./docs/adr/0018-the-streams-of-a-read-are-one-task-group.md)).
- **Lifetime:** the context opens when the read starts and closes when it ends, also when it fails. A watch reads one time in each pass and holds nothing between passes, because a long read can block the maintenance of the upstream.
- **Failures:** a context that cannot open (a refused permission, a missing store) fails each copy of that pass. `PipelineError.cause` is the error. The passes of other connections continue.
- **One copy for each stream:** a connection copies each stream one time (`Connection <name> copies each stream once`), as the configured catalog of Airbyte lists each stream one time. To load one stream into two targets, use two connections. A connection that copies a stream two times does not read: the run rejects with this `TypeError`, the sync history records a failed attempt with one coverage row for each stream (through its first copy), and `passChannels.failure` publishes the `PassFailed`.

## Stored files and document parsing

A stream that supports file transfer, such as `attachments` of Notes, gives a file with each record. A copy declares in its columns what it takes from the file: the parsed text, or a stored file.

```ts
import { SemaphoreSlim } from '@zukhruf/async';

import { Connection, Copy, LocalFiles, Pipeline } from '@eltjs/elt';
import { SQLiteSyncHistory } from '@eltjs/elt-sqlite';
import { MacOSDocumentParser } from '@eltjs/source-apple-macos/macos-document-parser';

const files = new LocalFiles({ directory: './outputs/attachments' });
const attachmentCopy = new Copy(
  notes.attachments,
  sqlite.table('attachments', (c) => [
    c.text('id'),
    c.text('noteId'),
    c
      .text('content')
      .from(notes.attachments.file)
      .parse(new MacOSDocumentParser()),
    c.text('attachmentRef').from(notes.attachments.file.store(files)),
  ]),
  {
    syncMode: 'full_refresh',
    destinationSyncMode: 'overwrite',
  },
);

await new Pipeline({
  history: new SQLiteSyncHistory(),
  clock: globalThis,
  connections: [
    new Connection({
      name: 'apple-notes-attachments',
      source: notes,
      destination: sqlite,
      steps: [attachmentCopy],
    }),
  ],
  admission: new SemaphoreSlim(1),
}).run();
```

This copy stores the selected metadata of the source, the parsed `content`, and an `attachmentRef` as `TEXT`. The ID of the attachment and the ID of its note stay available for joins.

### Declarations

- `notes.attachments.file` is an immutable reference to the file of the source, not a path. The other streams of Notes refuse file access.
- `.from(file)` selects the file of the source. `.parse(parser)` asks for its text.
- `.store(files)` on the file reference selects a file storage, apart from the connection and the destination. Two fields can use different storages, and copies can share one storage and still own their files apart.
- A stored file and parsed text must be separate fields. `.parse()` on a stored file field is refused.
- A file field is a `TEXT` column of parsed text, `.from(file).parse(parser)`, or of stored file references, `.from(file.store(files))`. A file field with neither fails before the copy extracts. `.notNull()` and `.primaryKey()` apply to these fields.
- A plain `c.blob('bytes')` reads the existing `bytes` field of a record into an inline value.
- Types that do not agree, the file reference of a different stream, and fields with the name of a field of the source metadata or of `loaded_at` fail before the copy extracts.
- A bare table still infers the metadata schema of the source. To keep all metadata beside the file columns, spread `SQLiteColumns.fromSchema(notes.attachments.jsonSchema)` into the columns.
- All declarations are immutable and do no I/O. A storage that you make and a field that you declare do no I/O either. The copy never writes the source schema again to describe the fields of the destination.
- One copy can take several named forms of one file. The copy reads each record one time. Fields with the same parser instance share one parse, and fields of stored files share one read. Separate copies keep separate extraction and checkpoint progress.
- To keep no original file, leave out the stored reference. To export no file, leave out all file columns.

```ts
// Text only, under a destination field name you choose.
new Copy(
  notes.attachments,
  sqlite.table('attachment_text', (c) => [
    c.text('id'),
    c
      .text('search_text')
      .from(notes.attachments.file)
      .parse(new MacOSDocumentParser()),
  ]),
);
```

### How a source gives files

- `Source.read()` is the shared template method. A source implements `extract(configuration, state, partition, context, signal, states)`, and yields metadata, an optional file path, and state.
- `Source.read()` resolves `configuration.fileReads` into parsed text or a `FileContent` before it yields the record. A `FileContent` is valid until the consumer takes the next record.
- A path must stay readable until the consumer moves past its record. It can be a staged copy that the source removes after, or the original file when a copy would cost too much. Notes and Messages give their original attachment files.
- The replication refuses a record that still holds a source file path (`Destinations cannot receive source file paths`).
- A source names a staged copy with `fileExtension` from `elt`: the extension of the file when it is 1 to 16 letters or digits, else none. The original file name stays in the source metadata.
- A source that must download a file, such as one that reads a cloud API, downloads it only when a field accepts its name: `configuration.fileReads.some((read) => read.accepts(name))`. A field with a parser accepts what its parser accepts. A field of stored files accepts every file, unless its reference is narrowed: `stream.file.accepting(parser).store(files)` stores only the files that `parser` accepts, so a [computed dataset](#attachment-text) that parses the stored copies with the same parser gets no file it cannot read. A record whose file no field accepts yields `file: null`, and a field that does not accept a yielded file loads null. Airbyte's file-based sources likewise choose files by name, with [globs](https://github.com/airbytehq/airbyte-python-cdk/blob/f77450f74def59598cda8e1e9a4e975031710c18/airbyte_cdk/sources/file_based/file_based_stream_reader.py), before they read one.

### Local files

`LocalFiles({ directory })` stores the original bytes, and returns their path relative to its folder: `.elt-files/<scope hash>/<content hash><extension>`. This path is the ref of the stored file.

- An import that moves with its files keeps each ref, because the identity of `LocalFiles` names no folder. See [ADR 0015](./docs/adr/0015-a-stored-file-s-ref-is-relative-to-its-folder.md).
- SQLite and Postgres get only that text value. They do not make paths or write files.
- `LocalFiles` resolves its folder when you make it.
- It streams each file in chunks of at most 4 MiB into a temporary file (owner-only, `0600`), syncs it, and then publishes it atomically.
- The scope is the target of the destination, the writer of the copy and the field. The content hash (SHA-256) makes a repeated save stable, and it never overwrites a stored file.
- The extension comes from `fileExtension`.
- An empty file is a real file of zero bytes. A source file that is not available gives a null ref.
- The replication flushes each declared scope one time before its rows commit. It does not flush the folder for each file. A flush of a scope with no files does nothing. New parent folders are synced when they are made.

### Files in the database

Each SQL destination gives a file storage in its own database: `sqlite.files()`, `postgres.files()` and `sqlServer.files()`. A copy and a rule use it as they use `LocalFiles`, and you dispose it after the last run that uses it:

```ts
await using files = postgres.files();
const attachments = postgres.table('attachments', (c) => [
  c.text('id'),
  c.text('attachmentRef').from(notes.attachments.file.store(files)),
]);
const attachmentCopy = new Copy(notes.attachments, attachments);
const attachmentText = new ComputedDataset({
  into: postgres,
  name: 'attachment_text',
  description: 'The text of each stored attachment.',
  from: [attachments],
  compute: new DocumentText({
    parser: () => new MacOSDocumentParser(),
    files,
    column: 'attachmentRef',
  }),
});
```

- Use it when the host of the writer gets a fresh disk, such as a container that a deploy or a restart makes again: a folder of `LocalFiles` is then empty, and the next reconcile fails the copy. The files of a database file storage stay with the rows that name them.
- The table keeps each file in chunks of at most 4 MiB: the SHA-256 of the scope, the name of the file, the place of the chunk from 0, and its bytes. An empty file is one empty chunk. The name is the SHA-256 of the bytes and the short source extension, as `LocalFiles` names its files. The ref is `<scope hash>/<name>`. See each destination for its table.
- The identity names the kind of database, not a server, a database or a folder. Thus a warehouse that moves keeps its refs and its checkpoints.
- The storage keeps one connection of its own, not the connection of the load. Its first call connects and checks the table, each later call uses that connection, and its dispose waits for the calls that run and closes it. A connect that fails is not kept, so the next call connects again. See [ADR 0040](./docs/adr/0040-a-database-file-storage-holds-one-connection-and-stores-a-file-of-one-chunk-in-one-insert.md).
- A file of one chunk, an empty file too, goes in with one insert under the name of its content, which does nothing when the scope has the file. A longer file writes its chunks under a pending name, and then renames them to the name of the content in one statement, only when the scope has no file of that name, so no reader sees a part of it. Thus a save again gives the same ref and never overwrites a file. Each statement commits on its own, so a save is durable when it resolves, before its rows commit, and `flush` has nothing to do. The pending chunks of a failed save are not referenced, so the next reconcile removes them.
- `open(ref)` writes a temporary copy, named as the file is stored, into a folder of its own (owner-only) in the temporary folder of the system. Its dispose removes the folder. `head(ref, length)` reads only the chunks that hold the first `length` bytes, and of those only the bytes it needs.
- A ref that the table does not hold throws a `StoredFileMissingError` that names the table and the ref, and tells you to reload the copy that stored the file.
- The storage calls its errors `config`, `system` or `transient` as its destination does: an error of a permission is `config`, and a lost connection is `transient`.

### Files and rows

- The transfer saves the files before it applies the records, and commits the rows before it removes files that are not used now.
- It asks each destination for the refs that its committed rows keep. Thus an update that the cursor refuses cannot delete the file of the row that won.
- Append keeps the files of each observation that it keeps. A replace, a delete, an empty overwrite and `pipeline.clear()` remove a file only when no row of this scope refers to it.
- A source failure discards the pending rows and reconciles with the rows that stay.
- Files and rows do not share a transaction. A failed save stops its rows and its checkpoint.
- A cleanup failure after a commit keeps the committed data, but the checkpoint does not move. A replay is safe.
- A failed write or a stopped run can leave files that no row refers to. The next run reconciles them, from the committed refs, before it extracts.
- A missing referenced file, a ref that is not a file, and a managed folder that is not valid fail with an error.
- Keep the stored files until you clear the copy and load it again.

### Write a file storage

For a different storage, extend the exported `FileStorage`:

| Member                              | Gives                                                                                                                                                                                                                                       |
| ----------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `identity`                          | A stable identity. It is part of the checkpoint stream of the copy.                                                                                                                                                                         |
| `reference`                         | A sentence that tells readers what a ref is. Postgres writes it as the comment of the ref column.                                                                                                                                           |
| `save(scope, content, signal)`      | Saves a `FileContent`, and returns a complete, immutable ref. Once `signal` aborts, it sends no more of the file and rejects. A save again of the same file returns the same ref. A storage that keeps the bytes gives equal files one ref. |
| `flush(scope)`                      | Makes the completed saves durable before their rows commit. It is safe to repeat, also for a scope with no saves.                                                                                                                           |
| `retain(scope, references, signal)` | Removes only the objects of this scope that no committed ref names. Once `signal` aborts, it rejects, and the next `retain` removes the rest. A clear gives no signal.                                                                      |
| `open(ref, signal?)`                | A `{ path }` that stays readable until it is disposed. A ref that the storage does not hold throws `StoredFileMissingError`.                                                                                                                |
| `head(ref, length, signal?)`        | The first `length` bytes of the stored file, or all of them when the file is shorter, with no copy of the file.                                                                                                                             |
| `failureType(error)`                | The [failure type](#failure-types) of each error that `save`, `flush` or `retain` raised.                                                                                                                                                   |
| `[Symbol.asyncDispose]()`           | Frees what the storage holds, such as a connection, once its calls have settled. `LocalFiles` holds nothing.                                                                                                                                |

- The transfer reads refs as text that it does not interpret. Thus an S3 storage can return its own form of ref, with no change to the destinations.
- Three kinds exist now: `LocalFiles`, the [database file storage](#files-in-the-database) of each SQL destination, and `OriginalFiles` of `source-local-directory`, which leaves each file where the user keeps it and removes none. The reconcile of the first two scans the kept refs and the files of the scope at each commit: the folder of the scope, or the names of its chunks, also of a pending chunk that has no chunk 0. None keeps a separate index of objects.
- For a storage in a database, extend `DatabaseFiles<Connection>`. It is a template class: it owns the content hash, the chunks, the one connection and its dispose, the pending name, the reconcile, the temporary copy and its dispose, and the missing ref. A subclass gives `identity`, `failureType`, `connect(signal)` (a connection of its own, which checks the table; the signal aborts when the storage closes, and a connect that still runs then ends soon and rejects) and the SQL of `insert` (the one chunk of a file, when the scope has no file of that name), `write`, `rename`, `remove`, `names` and `read`. `SQLiteFiles`, `PostgresFiles` and `SqlServerFiles` are the three subclasses.
- A rule reads a stored file only through its storage: `DocumentText` disposes each opened file after its parse. `LocalFiles` gives its own path, and its dispose does nothing. A database file storage gives a temporary copy, and its dispose removes it. A storage that leaves the originals in place gives the original. See [ADR 0030](./docs/adr/0030-a-rule-reads-a-stored-file-through-its-storage.md).
- A ref that `LocalFiles` does not hold throws a `StoredFileMissingError` that names the folder and the ref, and tells you to reload the copy that stored the file.
- `DocumentText` keeps the text of a file that its storage does not hold now, such as a file on an unplugged disk, while the parser is the same. With a new parser, or with no text to keep, the row fails with the message of the storage. A computed dataset over a `View` cannot tell that the parser is the same, so there the row fails when the parser reads `head` to identify the file. See [ADR 0053](./docs/adr/0053-a-computed-refresh-keeps-an-output-whose-input-its-rule-cannot-identify-now.md).
- `LocalFiles` calls an error of the file system `config` when a person must change the folder: `EACCES` and `EPERM` (this process may not write it) and `EROFS` (a read-only file system). Each other error is `system`. It asks the exported [`fileSystemFailureType`](#failure-types), which a file storage of your own can also call.

### Read plain text

`TextDocumentParser` reads each file whose bytes are UTF-8 text, whatever its name: `.md`, `.txt`, `.csv`, `.json`, `.ics`. It needs only Node, so it runs on each platform. Use it for a folder of notes or data files. On a Mac, `MacOSDocumentParser` reads these files too.

- It knows text by its content. The first 4100 bytes are valid UTF-8, after an optional byte order mark, and hold no NUL and no control byte other than tab, line feed, form feed and carriage return.
- A binary file, such as a photo, gives `null`, and the parser reads only its first 4100 bytes. A file of only white space gives `null` too.
- The parser does not guess an encoding. A text file in another one, such as UTF-16 or Latin-1, gives `null` when its first 4100 bytes show it, and fails when only a later part does. Convert it to UTF-8.
- The text is the whole file as it is. HTML and RTF come out with their marks.

A folder can hold notes and PDFs. `TextDocumentParser` reads the notes, and `OfficeDocumentParser` of `@eltjs/parser-office` reads the PDFs. Store each file in one column, and declare one `DocumentText` dataset for each parser:

```ts
const files = sqlite.table('files', (c) => [
  c.text('directory'),
  c.text('path'),
  c.text('ref').from(folders.files.file.store(folders.originals)),
]);
const plainText = new ComputedDataset({
  into: sqlite,
  name: 'plain_text',
  description: 'The text of each plain text file.',
  from: [files],
  compute: new DocumentText({
    parser: () => new TextDocumentParser(),
    files: folders.originals,
    column: 'ref',
  }),
});
const officeText = new ComputedDataset({
  into: sqlite,
  name: 'office_text',
  description: 'The text of each PDF and Office file.',
  from: [files],
  compute: new DocumentText({
    parser: () => new OfficeDocumentParser(),
    files: folders.originals,
    column: 'ref',
  }),
});
```

`folders` is the `DirectorySource` of [source-local-directory](../sources/local/directory/README.md#read-the-text-of-the-files). Each dataset has a row for each stored file. The row of a file that its parser does not read has the status `empty` and no content. A file with no ref, such as an iCloud file that is not on the Mac, is in neither dataset, so the query takes a left join:

```sql
SELECT f.path, p.status AS plain, o.status AS office,
  coalesce(o.content, p.content) AS content
FROM files f
LEFT JOIN plain_text p ON p.ref = f.ref
LEFT JOIN office_text o ON o.ref = f.ref
ORDER BY f.path;
```

```json
{"path":"lease.pdf","plain":"empty","office":"computed","content":"Lease contract"}
{"path":"memo.rtf","plain":"computed","office":"computed","content":"Rent memo"}
{"path":"note.md","plain":"computed","office":"empty","content":"# Rent\n\nDue on the 1st.\n"}
{"path":"page.html","plain":"computed","office":"empty","content":"<p>Rent is due</p>\n"}
{"path":"photo.png","plain":"empty","office":"empty","content":null}
```

Both parsers read `memo.rtf`, because RTF is also UTF-8 text. A PDF with no binary bytes is too. A PDF whose first binary byte comes after the first 4100 bytes has the status `failed` in `plain_text`. Thus take the text of `office_text` first, as the query does.

### Write a document parser

Extend `DocumentParser` with `parse(path, signal?): Promise<string | null>`.

- Return `null` when the file has no text that the parser can show. Throw only when the read failed.
- Throw an `EscalatedFailure` with the error as its `cause` when the error is the host's to act on, not the file's, for example a pool whose newer revision runs. See [When a failure escalates](#when-a-failure-escalates).
- Give it a stable identity that includes its version and the configuration that matters. Keep the parser and its configuration immutable, and do not change the file.
- `identityFor({ name, head })` gives the identity of the format that reads one stored file, or `null` when the parser does not handle it. A composite parser uses it, so that a new audio model does not invalidate the text of other formats. `name` is the file name of the ref, with its extension. `head(length)` reads the first bytes of the file through its storage, and only when the parser calls it. The default gives the identity of the parser and reads no bytes, so `OfficeDocumentParser` reads nothing at a refresh. The type of the argument is `DocumentFile`.
- `accepts(fileName)` tells a source, before it downloads a file, whether the parser can read a file of that name. It returns `true` by default: the parser then decides from the content, as `MacOSDocumentParser` does for a file with no extension.
- A parser does not depend on a source or a destination.
- The identity of the parser is part of the checkpoint stream of the copy, so a new identity gives the copy a new checkpoint.
- Keys and cursors stay metadata fields. A checkpoint is acknowledged only after the rows before it commit.
- `MacOSDocumentParser` is the parser of the Apple sources. See [source-apple-macos](../sources/apple/macos/README.md#parsing).

Airbyte has the same two concepts on the source side: its [file parser Strategy](https://github.com/airbytehq/airbyte-python-cdk/blob/f77450f74def59598cda8e1e9a4e975031710c18/airbyte_cdk/sources/file_based/file_types/file_type_parser.py) reads files, and its [file transfer](https://docs.airbyte.com/platform/using-airbyte/sync-files-and-records) moves the original content with its metadata. The parser of elt gives plain text, not the Markdown of Airbyte. elt does not claim the full format and OCR support of Airbyte, or wire compatibility.

### Attachment text

A copy can store files with no parse: an `attachmentRef` column and no `content` column. The import then never waits for a parse, and a file that the parser cannot read fails no copy. The text of the stored files is derived data, not a source, because its input is what the pipeline wrote. Declare it as a [computed dataset](../destinations/sqlite/README.md#declare-a-computed-dataset) with the `DocumentText` rule, and give the rule the file storage that keeps the files. The pipeline reads the files through that storage as the copies commit them. [Context Compiler](https://github.com/ezzabuzaid/context-compiler/blob/main/README.md) keeps a `<connector>_attachment_text` view in this way, which SQL joins on `attachmentRef = ref`:

```sql
SELECT a.id, t.content
FROM attachments a JOIN attachment_text t ON t.ref = a.attachmentRef
WHERE t.content LIKE '%invoice%';
```

- `LocalFiles` and the database file storages address a stored file by its content in its field. Thus one file that is attached in three chats is one stored file. The same bytes that two streams store are two stored files.
- A parser whose identity changes reads again the files that it handles. A format that the parser stops to handle keeps the text that it read.
- Query the loaded `content` with SQL, or index it with SQLite FTS5 in the application. A parse makes no search index. elt has no query API and no general transform step.

## Watch for changes

Use the same pipeline for continuous copies:

```ts
const controller = new AbortController();

for await (const event of pipeline.watch({ signal: controller.signal })) {
  if (event.kind === 'refresh') {
    // A derived dataset started to fail. The watch goes on.
    console.warn(`Derived dataset ${event.dataset} failed`, event.error);
    continue;
  }
  const { connection, outcomes } = event;
  // This pass's copies have already extracted, loaded, and saved their checkpoints.
}

// Call controller.abort() from your app's stop/shutdown handler.
```

- The watch checks the declarations of each connection first. Then each connection reads the change signals of its own source, and it runs a pass over the copies whose streams changed.
- The copies keep their modes. Incremental copies of Notes and Calendar stay incremental, and full refresh copies stay full refresh. A change notice does not give records, and it does not make a full refresh copy incremental.
- `run()` stays one execution. The hosts of [Context Compiler](https://github.com/ezzabuzaid/context-compiler/blob/main/README.md) call the two.

The source owns the detection of changes. For example, the [EventKit SDK](../sdks/apple/eventkit/README.md#watch) watches Calendar and Reminders, and the [Notes source](../sources/apple/notes/README.md#watch) watches the store of Notes.

Passes and checks:

- The passes of one connection run one after the other. The passes of different connections run side by side, as many at once as the [admission](#admission) has permits, and each waits only for the consumer and for its permit. Thus a slow source never holds back a different source while a permit is free.
- A watch that stops while a pass waits for its permit ends with no error. The pass records nothing.
- Changes that come while a pass extracts, or while the caller handles a result, go into the set of pending streams of that connection. They cause one next pass, not a queue with no limit.
- The first check of a connection reads each gauge at once. Thus each selected stream is changed or failed. The first pass starts only when each interval had its first check, or its first read failed or timed out. Thus the first pass loads each stream that changed, as one pass.
- Each interval and timeout of the change signals has its own checks. At a check, a stream is changed when one of its gauges changed, else failed when one of them failed, else unchanged. Among failed gauges a `config` failure comes first, so the failure of another gauge in the same check does not hide it.
- At each check, a stream is current as of that check when it has no pending change, no pass reads it, and its last copy loaded completely. When its source answers `periodic` or `stopped` with an earlier time, the check makes the stream current only as of that time.
- The pipeline gives each check to `checked()` of its sync history. `checked()` records the first check of a connection at once, and after that at most one time each minute. Only then does it ask the source. Thus `current_as_of` keeps moving while nothing changes, and it stops where the upstream stopped. It never goes back.
- A stream whose change failed to load stays current only as of the time before that change. Thus a failed refresh shows as a `current_as_of` that gets older. A Debezium heartbeat and a Beam watermark on an idle partition show in the same way that a source is caught up.
- The watch yields a `WatchEvent`: a `Pass` or a `DatasetFailure`. A loop narrows on `kind`.
- Each pass yields a `Pass`, `{ kind: 'pass', connection, outcomes }`, after its load and its checkpoints are durable. Each outcome has the committed `count` and `deleted` and its `failures`, which is empty when the copy loaded completely. The counts are accepted observations, also deduplication no-ops and keys that were not there.
- A pass that did not load completely does not end the watch, as Airbyte keeps the schedule of a connection after a failed sync. The caller sees its failures, and the failed partitions keep their checkpoints. See [ADR 0010](./docs/adr/0010-a-watch-keeps-watching-after-an-incomplete-pass.md).

Retries:

- A stream whose copy failed for a `system` or a `transient` reason, by any one of its failures, loads again with no change. The platform of Airbyte also tries a failed sync attempt again, with these first delays for an attempt that made no progress: 10 seconds after the failure, then 30, 90 and 270 seconds after each next failure in a row. Each further delay is 5 minutes, the longest delay of the kubelet for a container that keeps failing.
- Each wait is a random time in the second half of that delay: 5 to 10 seconds, then 15 to 30, 45 to 90, 135 to 270, and 150 to 300 from then on. This is the equal jitter of AWS ("Exponential Backoff and Jitter"). Thus connections that failed together, such as at a lost link to the warehouse that they share, do not all try again at the same moment. See [ADR 0042](./docs/adr/0042-a-system-failure-of-the-sync-history-fails-the-pass-that-met-it-not-the-watch.md).
- After a `transient` failure, the watch tries the stream again for as long as the watch runs, with no limit. Thus a stream that does not change also loads after a warehouse that was away for hours is back: its next try comes within 5 minutes, and then waits for its permit. See [ADR 0043](./docs/adr/0043-a-transient-failure-is-retried-by-run-and-by-a-watch-and-a-system-failure-fails-at-once.md).
- After the fifth `system` failure in a row, the stream waits for the next change of its source, and that change starts the count again. A pass that failed for a `transient` reason, also beside a `system` one, ends the row of `system` failures. The delay grows with each failure of either type.
- A retry is a pass: it waits for its permit, asks its source how current each stream is, and then begins its attempt in the sync history. While the warehouse is away, that begin fails, so the retry reads no rows of the source.
- A pass that loads the stream completely stops the count. Records that a failed pass committed do not change the wait.
- A stream whose copy failed only for `config` reasons does not load again until its source reports a change, because only the user can fix it.
- A change that the source reports loads its stream at once, also while the stream waits for a retry. A change to a different stream does not bring a retry earlier.
- Retries stop when the watch stops. While a stream waits, its `current_as_of` does not move.
- A retry is due when `performance.now()` of the pipeline's clock reaches its time, a monotonic clock that a wall clock set back or forward does not move. A timer that ends before that time makes the watch wait again, without using the processor.
- See [ADR 0011](./docs/adr/0011-a-watch-loads-a-stream-again-after-a-system-failure.md).

When a change signal fails:

- A failed change signal fails only its streams. The other streams of the connection continue to load. A failed stream is not current as of the check.
- The sync history records the failure as a failed pass of its streams with the failure type of the error, one time for each failure type in a row. A signal that fails `transient` at each check is recorded one time. A `transient` failure and then a `config` one, such as a lost session and then a refused login, are recorded two times, so the `config` failure always shows.
- After a `transient` failure, such as a connection that its upstream dropped, or a `system` failure, the next check reads the gauge again, as Prometheus scrapes a failed target again at its next interval. The first check that reads the gauge loads its streams again, also when the value did not change. Thus the sync history has a pass after the failed one, and a stream that failed for one check does not show as failed until its next change.
- After a `config` failure, the watch reads that gauge no more, and its streams stay failed, because only the user can fix it. A new watch reads the gauge again.
- Change signals that break the contract stop their connection: a change signal names a stream that the connection did not select, a selected stream is in no change signal, the change signals of one stream have two intervals or two timeouts, or an interval or a timeout is not a positive number of milliseconds. A `changeSignals()` that throws also stops its connection. The sync history records it as a failed attempt. The other connections continue.
- See [ADR 0020](./docs/adr/0020-a-source-gives-its-change-signals-and-a-failed-signal-fails-only-its-streams.md).

When a watch stops:

- A watch first installs its sync history. When that fails for a `transient` reason, such as a warehouse that the link cannot reach, the watch installs it again with the delays of a retry, with no limit: no change of a source starts a watch that never started. A stop during the wait or during the install ends the watch with no error. A `config` or a `system` failure of the install, or an `EscalatedFailure`, rejects the watch at once ([ADR 0043](./docs/adr/0043-a-transient-failure-is-retried-by-run-and-by-a-watch-and-a-system-failure-fails-at-once.md)).
- When each connection stopped, or the signal aborts, the watch throws the errors of the stopped connections together as a `WatchError`. A `WatchError` is an `AggregateError`. Its message joins entries `Connection <name>: <message>`, and each error has the error that stopped the connection as its `cause`.
- A `WatchError` holds only failures that the sync history recorded.
- The sync history gives the type of each error that it throws (`failureType`). A `system` or a `transient` failure of the history, such as a warehouse that the link cannot reach, fails only the pass or the check that met it. The watch goes on, as Airbyte runs a new attempt and Kafka Connect restarts only the task that failed:
  - A pass whose start or end the history could not record is yielded with the error of the history as a failure of each copy, of the type that the history gives it. Each copy then loads again as a failed copy does. When the start failed, the pass read nothing. When the end failed, the copies committed once each, and the attempt stays `running` until the history records it as failed. When that is depends on the history, and a `SQLiteSyncHistory` without `soleWriter` never does ([ADR 0056](./docs/adr/0056-each-pass-that-starts-ends-once-also-when-its-history-cannot-record-it.md#consequences)).
  - A check that the history could not record is skipped. The next check that the history records says as much.
  - A failure that the history could not record, such as a failed change signal, waits. The watch records it again with the delays of a retry, until the history records it. A stop of the watch drops a failure that still waits, except the failure that stopped a connection: the watch then rejects with a `SuppressedError`, as below.
- A `config` failure of the history, such as a role that may not write its tables or a table of the history that is not there, stops each connection at once, and the watch rejects with that error itself. When the history cannot record a failure for a `config` reason, the watch rejects with a `SuppressedError`. Its `error` is the error of the history, and its `suppressed` is the failure. See [ADR 0042](./docs/adr/0042-a-system-failure-of-the-sync-history-fails-the-pass-that-met-it-not-the-watch.md).
- A dataset failure does not stop the watch. The watch yields it as a `DatasetFailure`. See [When a derived dataset fails](#when-a-derived-dataset-fails).
- The pipeline does not reconcile on a schedule, and it does not disable a connection.

Stop:

- An abort stops the checks of each connection. It stops each pass that runs, as `run({ signal })` does: the history records the pass as `cancelled`, and the watch yields it with that outcome. No other pass starts. A history whose store went silent gives up that record after a short time, and the next pass then records the attempt as `failed`.
- Each connection then disposes its gauges, for example it waits for the end of a helper process, for at most one second. A gauge that ignores the signal stays behind, so one source cannot hang the stop of its host.
- A `break` out of the loop also stops the checks and the pass of each connection. The history records that pass as `cancelled`.
- A new watch reads the change signals of each source again and makes a first pass again, from the saved checkpoints.
- Change notices are not durable. The limits of the snapshot or the cursor of the source still apply.

A custom source:

- It declares a `catalog`.
- It implements `changeSignals(streams, clock)`: the change signals of the selected streams. Each one is a gauge of `@zukhruf/async`, the streams that it tells about, and the interval and timeout of its checks ([ADR 0020](./docs/adr/0020-a-source-gives-its-change-signals-and-a-failed-signal-fails-only-its-streams.md)). It is a declaration: it does no I/O, and each gauge opens what it reads in its first read. The pipeline reads the gauges, and a gauge that fails fails only its streams.
- It implements `coverage(stream): ExtractionCoverage`, what a pass over the stream asks the upstream for (see [coverage](#coverage)).
- The base `Source` owns `discover({ signal })` and `validate()`. `discover` gives its catalog; a source whose streams are known only after I/O, such as the tables of a database, overrides it and stops when `signal` aborts. Before it extracts, `validate` refuses each configuration whose stream is not the same object as the stream of that name in its catalog. The schema of a stream shapes the destination, so it refuses a different stream with the same name. A copy only names its stream, and the pipeline configures it with the source's own object ([ADR 0048](./docs/adr/0048-a-copy-names-its-stream-and-the-pipeline-discovers-each-source-at-the-start-of-each-run-within-a-limit.md)).
- Add rules of the source, such as a cursor field that it requires, in `validateExtraction()`.
- When its upstream can be unavailable, such as a folder on a disk that a person unplugs, its gauge can extend `TargetGauge`, a `Gauge` of `@zukhruf/async` that elt exports. `readTarget(check)` reads the value. `unavailable(error)` tells whether an error of that read means that the target is not there, or that the system keeps it from this process. The gauge then reads `undefined` and does not fail, so a target that goes away is a change, and its return is another one. Each change starts a pass, whose read can throw the reason. An error for which `unavailable` gives `false` fails the gauge for that check. `FolderPresence` of `source-local-directory` is [an example](../sources/local/directory/src/folder-presence.ts).
- A gauge that holds a native resource, such as a connection or a helper process, is `Disposable` or `AsyncDisposable`. The pipeline disposes it when the watch stops. A read that throws fails that gauge for that check.
- `Stream` stays immutable metadata. The load goes through `Source.read`, `Copy` and the writers of the destination.

The tests cover real file system events in temporary storage, the watch subscription of the EventKit helper and its stop on abort, and that the destination and the checkpoints show the data before the watch yields the results. The native file system test needs an environment that permits file system notices. The command sandbox of this host reports `EMFILE` also for one watcher of a temporary folder, and the same probe works outside the sandbox.

## Run a pipeline on a clock

A pipeline waits and reads the time: a watch waits between its checks and before it loads a failed stream again, and a gauge can wait or read the time. All of these use the `clock` that you give to the pipeline. The pipeline gives its clock to each source and to the destination on each call, so one pipeline runs on one clock. See [ADR 0019](./docs/adr/0019-a-pipeline-waits-and-reads-the-time-on-the-clock-that-its-caller-gives.md).

- A host gives `globalThis`.
- A test gives `createClock()` of `@sinonjs/fake-timers` and moves it with `await clock.tickAsync(ms)`. A test that does not wait gives `globalThis`.
- A source that reads the time reads it from the clock of the call: `changeSignals(streams, clock)` for a watch, and `open(streams, signal, states, clock)` for a read. A source that reads the time in `extract` keeps the clock in its context.
- A destination reads the time of a load from `load({ clock })`.
- A sync history records the time that the pipeline gives with each event. See [Sync history](#sync-history).

## Sources and their hosts

- Each Apple source is a package in `packages/sources/apple/<name>` (`source-apple-<name>`) with its readers and tests.
- The readers that several sources share are in `source-apple-macos`. EventKit access and its Swift helper are in `sdk-apple-eventkit` (`packages/sdks/apple/eventkit`).
- The Context Compiler CLI registers a connector for each source. Every connector loads into one Postgres warehouse, read through the views `marts.<connector>_<snake_stream>`. See [its README](https://github.com/ezzabuzaid/context-compiler/blob/main/README.md).
- The Google app is the host of the Google sources. See [apps/google](../../apps/google/README.md).
- Each host records each pass and its declared coverage beside the data that it loads. The Google app and the Context Compiler CLI use `PostgresSyncHistory` in their warehouse.
- A host that knows that no other process runs a pass of its connections, such as the leader of the flight of a connection, makes `new SQLiteSyncHistory({ soleWriter: true })`. See [elt-sqlite](../destinations/sqlite/README.md#sync-history).
- `Pipeline` puts the failed streams and partitions in its errors.

## Run and failures

`Pipeline({ connections, history, clock, admission })` is the orchestrator.

Before a read, each source discovers its streams, and `run()` and `watch()` validate each declaration of each connection against them ([ADR 0048](./docs/adr/0048-a-copy-names-its-stream-and-the-pipeline-discovers-each-source-at-the-start-of-each-run-within-a-limit.md)):

- The connection names are different, and the copy IDs are different across the pipeline.
- The copies of each connection: a stream that two copies read, pairs of modes that are not supported, schema declarations that are not valid, and missing keys, cursors or IDs.
- A declaration that is not valid is a wiring mistake. It stops the full pipeline before it extracts or makes storage. Its [sync history](#sync-history) records a failed attempt for that connection.
- A copy whose stream the source does not have fails alone, as config, with `Unknown stream: <name>`. A copy whose stream does not support its sync mode fails alone, as config, with `Stream <name> does not support <mode>`: a source describes its streams again each run, so a stream can lose its key as its upstream changes. The other copies of its connection read.
- A discovery that fails, or that takes more than 10 minutes, fails only its connection, as a read does. Each of its copies gets the failure with its failure type. `run()` tries a transient failure again with a new discovery and then rejects with a `PipelineError`. `watch()` tries it again on the back-off of its retries while the other connections watch.
- Each derived dataset is checked against the copies that the pipeline declares, also when a discovery failed. A copy that fails alone stops no other connection because a dataset reads its table.
- The validation uses metadata. The run checks storage permissions, existing constraints, target ownership and record values when it executes.

`run()` then makes one pass for each connection, side by side, as many at once as the [admission](#admission) has permits, so a slow source never holds back a different source while a permit is free:

- Each pass locks the checkpoint of each incremental copy, opens one load on the destination, and prepares each target before it reads.
- A copy whose target refuses it (the target of a different writer, or a reader view that the load did not make) fails and reads nothing.
- A prepare publishes nothing. A target shows no later than the first commit of its stream.
- One read then covers the copies that are left.
- As in Airbyte, each copy runs also when a different copy fails, and the pass of each connection runs also when the pass of a different connection fails.
- Each stream stages its operations apart from the others and commits them at its own checkpoints. Thus an incremental copy that fails keeps what it committed, and it publishes nothing that it staged after its last commit.
- A full refresh commits one time, when its stream ends, so a failure keeps the earlier target. An empty overwrite empties the target. An empty append keeps the records that are there.
- There is no rollback across the pipeline.

A copy or a dataset that failed for a `transient` reason, such as a warehouse that the run could not reach, is tried again before `run()` settles. See [ADR 0043](./docs/adr/0043-a-transient-failure-is-retried-by-run-and-by-a-watch-and-a-system-failure-fails-at-once.md).

- The run waits as a watch waits for a retry: 5 to 10 seconds, then 15 to 30, 45 to 90 and 135 to 270, until 5 failures in a row. The copies of a connection that failed in one pass load again in one pass.
- A pass whose sync history failed for a `transient` reason loads again as a whole.
- A `config` or a `system` failure is not tried again, and the run settles at once. A person must act on a `config` failure, and a `system` failure is most often a bug.
- An escalated failure ends each wait, for a retry or for a permit, and the run rejects with it. A stop of the run's signal during a wait rejects the run with the signal's reason.
- A copy keeps the failures of its last attempt, and its `count` and `deleted` add up those of all its attempts, since the destination keeps what each attempt committed. `run()` gives that outcome, or a `PipelineError` holds it.

When a copy is not complete, `run()` throws one `PipelineError` after each pass ends:

```ts
import { PipelineError } from '@eltjs/elt';

try {
  await pipeline.run(); // [{ copy, count, deleted }] when every copy completed.
} catch (error) {
  if (!(error instanceof PipelineError)) throw error; // Preflight and history errors are direct.
  // error.results contains committed counts and stream/partition failures.
  // error.cause is the first failure.
  process.exitCode = 1;
}
```

- `PipelineError` is an `AggregateError`. `errors` holds each failure. `results` holds the committed `count` and `deleted` of each copy beside its `failures`, in the order of the connections, then of the copies. Each failure has its `partition`, `error` and [`failureType`](#failure-types).
- The `message` of `PipelineError`, and the error that `passError` gives the sync history, names each distinct failure message once, with each copy and partition that failed with it. Thus a store that refuses five streams gives its remedy once: `The following copies did not load completely: calls, contacts: Turn on … Full Disk Access.; notes: The store is corrupt.`
- A failure after rows committed, such as a checkpoint that the store could not save or a cleanup error after the publication, shows in the same way, with the committed counts. It does not mean a rollback.
- A count of zero also covers an empty input that committed.
- A `PipelineError` holds only failures that the sync history recorded. A pass that could not run, such as a pass whose sync history the pipeline could not write, is recorded nowhere. Thus `run()` rejects with that error itself, after each other pass ends: at once for a `config` or a `system` failure of the history, and after the retries for a `transient` one.
- When the history cannot record why a connection failed its validation, `run()` and `watch()` reject with a `SuppressedError`. Its `error` is the error of the history, and its `suppressed` is the error of the validation.

`run({ signal })` stops a run on request, as Airbyte cancels a sync:

- When the signal aborts, each pass applies no more messages. Each copy that still reads drops what it staged after its last commit, keeps what it committed and the checkpoints that it saved with it, and ends `cancelled`. A copy that ended before keeps its outcome.
- The [sync history](#sync-history) records the pass as `cancelled`, with the reason of the signal as its error. Then `run()` rejects with `signal.reason`, as `fetch` does. When the store of the history went silent, the Postgres history gives up the record 8 seconds after the abort: `run()` rejects with the error of the history, and the next pass records the attempt as `failed`.
- `Source.read(catalog, resumed, { signal, clock })` gives a signal that aborts with the signal of the run to `open(streams, signal, states, clock)`, and to each `extract` after its context. Thus a source that waits for its upstream can stop at once. A source that ignores it stops at its next message.
- A [snapshot diff](#snapshot-streams) yields no message while it finds no change, so it stops itself at the next record or group.
- The destination stops the statement that runs, also one that waits for a lock, so its transaction rolls back, and it starts no other statement of the pass. See [ADR 0050](./docs/adr/0050-a-destination-stops-its-statements-when-the-signal-of-the-pass-aborts.md).

The destination contract:

- Declarations are frozen, and you can use them again.
- `Destination.createWriter(configuration, target)` selects a strategy of the storage with no I/O.
- `Destination.load({ clock, connection, signal })` opens the one hold of the pass on the storage. `connection` is the name of the connection whose pass opens it, so a destination that records its loads can name each one. `signal` is the signal of the pass. When it aborts, the destination stops the statement that runs, so its transaction rolls back, and starts no other statement of the pass. The pass then rejects with the reason of the signal and records the copies as cancelled. See [ADR 0050](./docs/adr/0050-a-destination-stops-its-statements-when-the-signal-of-the-pass-aborts.md).
- `load.prepare(configuration, target, { writer, reloading })` gives each stream its `Stage`. A `Stage` has `apply`, `commit` and `discard`. It also has `fresh`, which is true when the target holds none of the earlier rows of the copy, so the copy reads from no checkpoint; `reloading`, which is true while commits go to a hidden target; and `complete`, which ends the reload after the stream ends with no failure. A target that fits takes the rows of the hidden target by difference. In a reload of the whole stream, the hidden target takes the place of a target that does not fit or is missing. See [Resets](#resets).
- `Destination.failureType(error)` gives the [failure type](#failure-types) of each error that the destination raised. Each destination must implement it.
- Each SQL destination uses `reloadMode` to decide what to do with the target: load into it, make it, evolve a stored target that the stream does not fit now ([shape changes](#shape-changes)), open a reload for an overwrite whose stored target does not fit now, or continue the reload that the last run of the copy left open. A `RESET` of the full stream also opens a reload.
- When an evolve fails on the stored rows, the destination throws `StoredRowsRefusedError`. Its `refusal` is `'type'` when the engine refused a stored value's type, or when a stored row holds a value of a column whose nested shape changed ([shape changes](#shape-changes)), and `'conflict'` when the stored rows break a constraint of the target: a key, NOT NULL, CHECK or foreign key. Any other error of the evolve, such as a lock timeout, is no `StoredRowsRefusedError` and fails the copy with its own class, as dbt and Airbyte let an engine's error through. `afterRefusal` then gives `'reload'` for a stream that declares `listsEveryRow`, after a `'type'` refusal, in a mode other than `append`, and throws the error in every other case. See [ADR 0052](./docs/adr/0052-a-stream-whose-every-sync-lists-every-row-declares-it-so-a-destination-can-load-it-again-from-its-upstream.md).
- Destinations own connections, files and publication. `Copy` and `Pipeline` have no SQL or file system code of a load.
- `Source.identity` and `Destination.location(target)` give stable checkpoint streams. The scope of a stored file is the location of the target, the writer of the copy and the file field.
- The identity of a source names what it reads, its kind and what changes which records exist (`sql-server:<database>`). It never names where its store is. Thus a store that moves to a different Mac or home folder keeps its checkpoints. A host that reads a second store of one kind keeps it apart with a connection of its own, whose name is the consumer group of its checkpoints.
- A custom destination names each stored object by its address in the destination, never by where the destination is.

The locks and commits of each destination are in [elt-sqlite](../destinations/sqlite/README.md#locks-and-commits) and [elt-postgresql](../destinations/postgresql/README.md#locks-and-commits).

Live check on 2026-09-26 (macOS 26.6.2): the Apple exporter ran two times against the real stores.

- The first run loaded each stream (Messages 12,573 messages, Calendar 10,941 events) in 203 s.
- The second run took 168 s. It wrote nothing for Notes, Messages, Contacts and Reminders. For Calendar it wrote only 2 events (with 1 alarm and 2 recurrence rules) that had just come into its window of one year, and 1 account that EventKit listed for the first time.
- A run that was killed while it wrote published nothing that it staged.
- The Search Console exporter loaded each stream into the Postgres warehouse on the same day.

### Admission

Each pass of each connection, in `run()` and in a watch, holds one permit of the pipeline's `admission`, a `SemaphoreSlim` of `@zukhruf/async`. The option is required. Give one `SemaphoreSlim` to each pipeline of a process to bound the passes of the whole process, as Airbyte's `MAX_SYNC_WORKERS` bounds its syncs. See [ADR 0044](./docs/adr/0044-a-pipeline-admits-each-pass-through-a-semaphore-that-its-host-gives.md).

```ts
import { SemaphoreSlim } from '@zukhruf/async';

// At most two passes at once, across every pipeline of this process.
const admission = new SemaphoreSlim(2);
const notes = new Pipeline({
  clock: globalThis,
  history,
  connections: [notesConnection],
  admission,
});
const mail = new Pipeline({
  clock: globalThis,
  history,
  connections: [mailConnection],
  admission,
});
```

- A pass takes its permit before it asks its source how current each stream is, and gives it back after its sync history recorded how it ended. A wait for a retry holds no permit.
- A pass that waits for its permit has begun nothing: its sync history has no attempt for it, and its source opens nothing.
- The permits go in the order that the passes asked for them, so a connection whose source changes all the time does not starve the others.
- A refresh of derived data takes no permit.
- A pipeline whose passes wait for one another, such as a test that holds the pass of one connection until another connection's pass ends, needs a permit for each of them.

## Sync history

As the platform of Airbyte keeps the jobs and attempts of each connection apart from each connector, the orchestrator records each pass in a `SyncHistory`, from `elt`. It belongs to the orchestration. Give it as `Pipeline({ connections, history })`. The SQLite history is in [elt-sqlite](../destinations/sqlite/README.md#sync-history), and the Postgres history is in [elt-postgresql](../destinations/postgresql/README.md#sync-history).

The contract:

- `validate(connection)` refuses, with no I/O, a connection that the history cannot record. The pipeline calls it when it validates.
- `install(connections, at, { signal, clock })` brings the storage of the history to its declaration, and records the streams that each given connection copies now. `stream_status`, and the `current_as_of` of `sync_status`, regard only these streams, so a stream that a host removed from a connection leaves the status, and its attempts stay in the history. A connection that is not given keeps its own streams. See [ADR 0055](./docs/adr/0055-the-status-of-a-connection-regards-only-the-streams-that-it-copies-now.md). The pipeline calls it when it validates, after `validate` and before a read, on each run and watch. Thus no host calls it, and it is safe to repeat. See [ADR 0013](./docs/adr/0013-the-pipeline-installs-its-sync-history-before-each-run-and-watch.md). The Postgres history makes nothing: its tables and views are in the warehouse declaration that the host applies, and its `install` checks them and records the streams ([elt-postgresql ADR 0014](../destinations/postgresql/docs/adr/0014-the-host-applies-the-warehouse-declaration-that-the-destination-exports.md)). The SQLite history makes nothing either: its tables and views are in `warehouse` of elt-sqlite ([elt-sqlite ADR 0012](../destinations/sqlite/docs/adr/0012-the-host-applies-the-warehouse-declaration-that-the-destination-exports.md)).
- `begin(connection, copies, at, { signal, clock })` gets each selected copy with its `coverage`. It is durable when it resolves, before the read starts. Thus a pass that never ends stays visible as unfinished, not missing. `signal` stops the pass, not the history, which then records how the pass ended. But a history whose store can go silent waits for it only for a short time after the abort, on `clock`, and the attempt then stays unfinished, as after a kill. `install`, `checked` and `recordChecks` get the same `{ signal, clock }` for this. When the history fails to install after the signal of a run aborted, `run()` rejects with the reason of the signal. The Postgres history waits 8 s ([elt-postgresql ADR 0022](../destinations/postgresql/docs/adr/0022-a-stopped-pass-ends-within-eight-seconds-over-any-link.md)).
- `begin` returns a `RecordedPass`. `finish(outcomes, upstreams, at)` closes it with what each copy loaded and with the [answer](#how-current-a-stream-is) of the source for each stream, also for a stream that did not load. A stream whose source could not tell has no answer there. `fail(error, failureType, at)` closes a pass that gave no outcomes, such as a connection that is not valid or a failed change signal.
- A `RecordedPass` is `AsyncDisposable`. The pipeline disposes it when the pass ends, with an outcome or not. Thus a history can hold what shows that a pass still runs. For example, the Postgres history holds a session with a lock on the attempt ([elt-postgresql ADR 0009](../destinations/postgresql/docs/adr/0009-a-running-attempt-holds-a-lock-of-its-session.md)). The SQLite history holds nothing and disposes nothing.
- A pass ends `succeeded`, `partial`, `failed` or, when the signal of its run stopped it, `cancelled`.
- A history does not read a clock. `at` is the time of the event, which the pipeline reads from its clock: the start of a pass, its end, or the install. A history records `at`, not the time of its database, so the times of a pass and of a check come from one clock. See [ADR 0019](./docs/adr/0019-a-pipeline-waits-and-reads-the-time-on-the-clock-that-its-caller-gives.md).
- A subclass implements `failureType(error)`: the type of an error that the history threw. Only the history knows which errors of its store mean that a person must change the setup. The histories of elt give what their destination gives, and `config` also for a table or a column of the history that is not there. A watch stops at a `config` failure, and a `system` failure fails only the pass or the check that met it. See [When a watch stops](#watch-for-changes) and [ADR 0042](./docs/adr/0042-a-system-failure-of-the-sync-history-fails-the-pass-that-met-it-not-the-watch.md).
- A subclass implements `recordChecks(connection, checks, { signal, clock })`, which is durable when it resolves. Each check is a `StreamCheck`, `{ stream, at, upstream }`, with what the source answers then. `checked()` calls it for the first check of a connection at once, and then at most one time each minute, because each record is a write.
- Readers see the history through the relations of `syncHistoryRelations`, which the history of each SQL destination publishes with these descriptions (elt-postgresql adds to three of them how it reads an attempt whose session ended): `sync_attempts`, `extraction_coverage`, `sync_status`, `stream_status` and `derived_status`. The history of the Parquet destination publishes the first four, with no descriptions. A pass that succeeded says nothing of the derived data: each view and computed dataset writes its own row of `derived_status` at each refresh, with its state, the time that its data is as of, and for a computed dataset how many inputs it has still to compute. See [ADR 0025](./docs/adr/0025-each-derived-dataset-tells-readers-how-current-it-is.md).
- The helpers `copyStatus`, `passStatus`, `passError` and `passFailureType` get from the outcomes the status (`SyncStatus`), the error text and the failure type of a copy or a pass. `recordedFailure` makes the failure entry that each history stores. `checkedUpstream(check)` and `passUpstreams(outcomes, upstreams, startedAt)` make the `RecordedUpstream` rows: the time that the stream is current as of, which is null for a stream that did not load completely, and the answer. A history keeps the later of the stored time and the new one, and replaces the rest. `errorMessage` gives the message of a thrown value: its `message` when that is a string, also of a copy that a driver made of an `Error`, or the value as a string. `DeclaredCopy` and `RecordedPass` type the contract.

```ts
import { SemaphoreSlim } from '@zukhruf/async';
import postgres from 'postgres';

import {
  PostgresDestination,
  PostgresSyncHistory,
  postgresSession,
  warehouse,
} from '@eltjs/elt-postgresql';

const url = 'postgres://warehouse:warehouse@127.0.0.1:55432/warehouse';
// The host applies the warehouse declaration, with the tables and views of
// the history, before the first pass.
const sql = postgres(url, { max: 1 });
await warehouse.apply(postgresSession(sql), { rows: 'keep' });
await sql.end();
const destination = new PostgresDestination({ url });

const history = new PostgresSyncHistory({ url });

const recorded = new Pipeline({
  history,
  clock: globalThis,
  connections: [
    new Connection({
      name: 'apple-notes',
      source: notes,
      destination,
      steps: [
        new Copy(notes.notes, destination.table('notes'), {
          id: 'apple-notes:notes',
          syncMode: 'incremental',
          destinationSyncMode: 'append_dedup',
        }),
      ],
    }),
  ],
  admission: new SemaphoreSlim(1),
});
```

### Pass channels

Each pass publishes what it does on `node:diagnostics_channel` channels, as Node asks a module to do (`doc/api/diagnostics_channel.md`) and as Got and undici do for their requests. To show passes while they run, for example in a terminal, subscribe to `passChannels`:

| Channel                                               | Message           | When                                                                                                                                                                                                      |
| ----------------------------------------------------- | ----------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `passChannels.start` (`elt:pass.start`)               | `PassStarted`     | The history recorded the start of the pass, or could not record it. A `PassUnrecorded` then follows at once.                                                                                              |
| `passChannels.progress` (`elt:copy.progress`)         | `CopyProgress`    | A copy changed: its `status` (`running`, then one time `complete` or `incomplete`), and the records and deletions that the source `emitted` and that the destination `committed` until then.              |
| `passChannels.finish` (`elt:pass.finish`)             | `PassFinished`    | The history recorded the `outcomes` of the pass.                                                                                                                                                          |
| `passChannels.unrecorded` (`elt:pass.unrecorded`)     | `PassUnrecorded`  | The pass ended, and the history has no record of that end. Its `end` tells how.                                                                                                                           |
| `passChannels.failure` (`elt:pass.failure`)           | `PassFailed`      | The history recorded why a connection gave no pass, with its `error` and `failureType`.                                                                                                                   |
| `passChannels.upstream` (`elt:stream.upstream`)       | `UpstreamChanged` | The history recorded an answer about the [upstream](#how-current-a-stream-is) of a stream that is not the last one that this pipeline recorded. `upstreams` holds only the streams that changed, by name. |
| `passChannels.refreshFailure` (`elt:refresh.failure`) | `RefreshFailed`   | A [derived dataset](#when-a-derived-dataset-fails) started to fail, in a run or a watch: the name of the `dataset`, its `error` and its `failureType`, once for each run of failures.                     |

```ts
import { AsyncLocalStorage } from 'node:async_hooks';

import { CopyProgress, passChannels } from '@eltjs/elt';

const scope = new AsyncLocalStorage<string>();
passChannels.progress.subscribe((message) => {
  if (message instanceof CopyProgress && scope.getStore() === 'mail')
    console.log(
      message.copy.from.name,
      message.status,
      message.committed.count,
    );
});
await scope.run('mail', () => pipeline.run());
```

- A subscriber gets each message as `unknown`, and tells it by its class.
- Each `PassStarted` is followed by exactly one end: a `PassFinished` or a `PassUnrecorded`. A subscriber that shows a pass as running, or keeps a span open for it, thus subscribes to `finish` and to `unrecorded`. The `end` of a `PassUnrecorded` is a union, told by its `kind` ([ADR 0056](./docs/adr/0056-each-pass-that-starts-ends-once-also-when-its-history-cannot-record-it.md)):
  - `unread`: the history could not record the start, so the pass read nothing. `error` is the error of the history, and `failureType` is its type: `system` when the history's `failureType()` throws.
  - `read`: the pass ran, and `outcomes` holds what each copy committed, but the history could not record them. `error` and `failureType` are as for `unread`.
  - `broken`: the pass itself threw `error`, such as from a source whose `failureType()` throws. The end has no outcomes. Each copy that was still open first published its last `CopyProgress`, which is `incomplete`.
- A `PassFailed` ends no pass: its connection started none.
- A `RefreshFailed` ends no pass: a refresh that a commit asked for can fail in the pass or after it.
- An `UpstreamChanged` ends no pass. It comes after the `PassFinished` of the pass that recorded the answer, or from a check of a watch, with no pass. One message holds all the changed streams of a connection, and the first answer of a stream is a change ([ADR 0062](./docs/adr/0062-a-source-says-whether-the-writer-of-an-upstream-is-there-and-the-time-of-a-stream-never-goes-back.md)):
  - An answer that repeats gives no message. A `live` answer has no time, so it repeats. A `periodic` or a `stopped` one changes when its `at` moves.
  - An answer that the history could not record gives no message, and the next recorded answer is the change.
  - The history records a check at most one time each minute, so an app that opens or closes shows after about a minute.
- Each message has its `connection`. A host that runs several pipelines in one process tells its own passes by their async context: it runs each in an `AsyncLocalStorage`, because Node calls a subscriber in the async context of the publisher.
- The pass runs in the stores that subscribers bind to `passChannels.start` (`passChannels.start.bindStore(store)`): the pipeline starts the pass with `runStores`. Thus a subscriber's `store.getStore()` gives the pass's `PassStarted` in every message that the pass publishes, as the crawls of the pass publish theirs. `EltInstrumentation` of `@eltjs/elt-opentelemetry` uses it to find the span of the pass whose end it hears.
- The pipeline does not wait for a subscriber. A subscriber that throws does not stop the pass, but Node reports the error as an uncaught exception, so a subscriber catches its own errors.

### Failure types

Each failure tells whose it is to fix, as the `failure_type` of Airbyte does (`AirbyteTracedException`, `airbyte-python-cdk` `utils/traced_exception.py`). See [ADR 0012](./docs/adr/0012-every-failure-says-whose-it-is-to-fix.md) and [ADR 0029](./docs/adr/0029-the-side-that-raised-a-failure-names-its-type.md).

- Each `LoadFailure` has a `failureType`. The side that raised the error decides it with `failureType(error): FailureType`.
- The destination decides for each error that a call into it throws: its `load`, the `prepare` and the dispose of its `Load`, and each call of a `Stage`. A call of the load or of a stage that fails after the signal of the pass aborted is no failure of the destination: it rejects with the reason of the signal, and the copy ends `cancelled` ([ADR 0050](./docs/adr/0050-a-destination-stops-its-statements-when-the-signal-of-the-pass-aborts.md)).
- The destination also decides for each error of its checkpoints: a claim, a read and a commit.
- A file storage decides for each error that its `save`, `flush` or `retain` throws. A `save` or a `retain` that fails after the signal of the pass aborted rejects with the reason of the signal, as a call of the load does. A read of the file content of the source inside a `save` stays the source's.
- The sync history decides for each error that its `install`, `begin` or `checked` throws, and each error of a `RecordedPass`. A watch stops only at a `config` failure of the history. See [ADR 0042](./docs/adr/0042-a-system-failure-of-the-sync-history-fails-the-pass-that-met-it-not-the-watch.md).
- A derived dataset decides for each error of its refresh. Each kind answers with the destination it writes, and a composite asks the member that failed.
- The source decides for each other error: its read, a message that breaks the contract, and a failure that ends a connection before a pass, such as a declaration that is not valid or a change signal that failed.
- `config` means that the upstream or the destination refused what the user set up or granted, so only the user can fix it. `transient` means that the failure heals by itself on a later try, such as a connection that was lost, refused or timed out, or a conflict with another transaction: the Airbyte protocol's `transient_error` and Kafka Connect's `RetriableException`. `system` is for each other error, most often a bug.
- `run()` tries a `transient` failure again, until 5 in a row. A watch tries it again for as long as it runs, and a `system` failure of a copy until 5 in a row. See [ADR 0043](./docs/adr/0043-a-transient-failure-is-retried-by-run-and-by-a-watch-and-a-system-failure-fails-at-once.md).
- `Destination.failureType`, `FileStorage.failureType`, `SyncHistory.failureType` and `DerivedDataset.failureType` are abstract, so each side decides for its own errors. The destinations of this repository say which of their errors are `config` in their READMEs.
- A source lists in `configErrors` the error classes that mean `config`. The default `failureType` returns `config` for an instance of a listed class and `system` for each other error. Thus a source that lists nothing calls each failure `system`.
- The Apple sources list the `*UnavailableError` of their SDKs (the macOS access that the store of the app needs). SQL Server lists a refused login, a denied permission, and an address whose database `DB_NAME()` spells in another way.
- A source overrides `failureType` to type an error class `transient`, which `configErrors` cannot express: Apple Mail's `MailChangingError` (Mail rewrote a file during the read), Google Health's rate limit and SQL Server's lost session. Calendar, Search Console and Google Health also give `transient` for a request that Google did not answer (`GoogleUnreachableError`, through `googleFailureType` of `@eltjs/google-auth`). A source that decides from more than the class overrides it too. Search Console maps a `401` or `403` from Google.
- `fileSystemFailureType(error)` gives the failure type that the code of a file-system error gives alone: `config` for `EACCES`, `EPERM` and `EROFS`, and `undefined` for each other error, such as `ENOENT`. For `undefined`, the side that raised the error decides, so its `failureType` returns `fileSystemFailureType(error) ?? 'system'`, or another type of its own in place of `'system'` ([test](./src/file-system-failure-type.test.ts), [ADR 0058](./docs/adr/0058-the-code-of-a-file-system-error-gives-its-failure-type-in-one-function-that-elt-exports.md)).
- `sync_attempts` and `sync_status` hold the `failure_type` of the pass: `config` when any failure is `config`, else `system` when any failure is `system`, `transient` for a pass whose failures are all `transient`, and NULL after success, while it runs, or when it was cancelled. Each entry of `extraction_coverage.failures` holds its own.
- The error of a `config` failure tells what the user can change. The `*UnavailableError` of an Apple store names the macOS access it needs and the client macOS charges for it (`@zukhruf/tcc`). A [watch](#watch-for-changes) loads again only a stream that failed for a `system` or a `transient` reason.

Each failure in `extraction_coverage.failures` keeps a `stacktrace` beside its `error` message. The stacktrace is the error as Node renders it, with its stack and each `cause` that it chains. A download that failed on the network has the message `fetch failed`, and its stacktrace tells why, for example `[cause]: Error: connect ECONNREFUSED 127.0.0.1:443` with `code: 'ECONNREFUSED'`. Airbyte keeps the same split: each `FailureReason` of the failure summary of an attempt has a short message and a separate `stacktrace` (`airbyte-platform` `FailureHelper.kt`), and its Python traceback has the chained causes. Each entry is `{ partition, error, failure_type, stacktrace }`:

```sql
SELECT c.stream, json_extract(f.value, '$.error') AS error, json_extract(f.value, '$.stacktrace') AS stacktrace
FROM extraction_coverage c, json_each(c.failures) f
WHERE c.attempt_id = (SELECT max(attempt_id) FROM sync_attempts);
```

### Coverage

Coverage is what the source tells about its own scope: `coverage(stream): ExtractionCoverage`, with `ExtractionCoverage = { description, selection }`. It is what a pass over that stream asks the upstream for, from the configuration of the source (`startAt` and `endAt` of Calendar, `siteUrls` of Search Console). It never comes from the records that the pass finds. `selection` holds the JSON configuration values that the description refers to. Each custom source implements it.

- Coverage is the **configured scope**. It is not the minimum or maximum dates that the pass saw, and it does not prove that the upstream is complete.
- Each source tells its coverage in its README, for example [Calendar](../sources/apple/calendar/README.md#coverage), [Activity](../sources/apple/activity/README.md#coverage), and `localAppleStoreCoverage` of [source-apple-macos](../sources/apple/macos/README.md#coverage), which most Apple sources share.

### How current a stream is

A source also tells what it knows of the writer of the upstream of each stream, with `upstream(stream): Promise<Upstream>`. A replica reports the last change that it replayed (`pg_last_xact_replay_timestamp()`), and a Beam source reports its watermark, in the same way. See [ADR 0014](./docs/adr/0014-a-source-says-how-current-each-stream-s-upstream-is.md) and [ADR 0062](./docs/adr/0062-a-source-says-whether-the-writer-of-an-upstream-is-there-and-the-time-of-a-stream-never-goes-back.md).

- `{ kind: 'live' }` means that the upstream is current each time that the source reads it: the app that writes it runs, the system fills it, or the source reads the service. Each source gives its answer. None inherits it.
- `{ kind: 'periodic', at }` means that the upstream is written or fetched only at times, and is current only as of the last one.
- `{ kind: 'stopped', at, writer }` means that only one app writes the upstream, and that app does not run. `writer` is its identifier and its name. `at` is when it last wrote any store of its own: it ran then, so its other stores were current then too.
- The pipeline asks before each pass and for each check that it records. The history keeps the last recorded answer, also when the stream did not load, and shows it in `upstream`, `writer_id` and `writer_name` of `stream_status`.
- The pass or the check makes a stream current as of no later time than `at`. `current_as_of` never goes back: a stream that was current as of today stays so when its app closes, though the app last wrote a week ago.
- A copy whose source cannot tell fails with that error and is not read. The other copies of the pass load.
- Airbyte has no such statement. Its "Data fresh as of" is the time when its last sync ended.

Each source tells its answer in its README. Most sources answer `live`. These have other answers:

- [Notes](../sources/apple/notes/README.md#watch): `stopped` at the last write of the store while the app is closed, because only the app syncs it.
- [WhatsApp](../sources/whatsapp/desktop/README.md#watching), [Safari](../sources/apple/safari/README.md#how-current-the-streams-are), the [Chromium browsers](../sources/chromium/browser/README.md#watch-and-currency), [Arc](../sources/arc/desktop/README.md#sync), [Dia](../sources/dia/desktop/README.md#how-current-a-stream-is) and [Mail](../sources/apple/mail/README.md#watching): `stopped` at the last write of the app to any of the stores that only it writes, while the app is closed. While the app runs, they answer `live`.
- [Slack](../sources/slack/desktop/README.md#watching) and [Teams](../sources/microsoft/teams/README.md#watching): `periodic` while the app runs, else `stopped`, both at the last write of the store.
- [Wallet](../sources/apple/wallet/README.md#changes-and-deletions): `periodic` at the last iCloud fetch of passd.

### The clocks

Each clock has its own meaning:

- The modification fields of a source record tell of changes in the upstream.
- `loaded_at` tells of the load that last wrote a row. It is the one column of its own that a SQL destination shows to readers, and a Parquet file has only the columns of the stream: a reader view shows the columns of the stream and `loaded_at`, now and as of a position. The other columns of the destination are internal ([SQLite](../destinations/sqlite/README.md#columns), [Postgres](../destinations/postgresql/README.md#reader-views)).
- `last_successful_sync_at` tells when a recorded pass ended.
- `current_as_of` tells when a stream last agreed with its upstream: the start of its last successful pass, or a later watch check that found it unchanged. It is never later than when its source tells that the upstream itself was last current, and it never goes back. Use it to judge freshness, and `upstream` beside it to know why an old time is old.
- `last_completed_at` of `stream_status` tells when the newest ended attempt of a stream ended, however it ended. A stream that runs with NULL there has no ended attempt yet, as in its first load. A stream that runs with a time there, and with no success, runs again after an attempt that did not succeed.

What the history does not prove:

- Table timestamps and the end of a pass do not tell that a watch still checks its upstream.
- An attempt that stays `running` means only that its end was not recorded, also after a process stopped or could not keep its outcomes. In elt-postgresql, only `sync_attempts` shows such an attempt as `running`: `sync_status`, `stream_status` and `extraction_coverage` read it as `failed` as soon as its session ended ([ADR 0020](../destinations/postgresql/docs/adr/0020-the-status-views-read-a-running-attempt-whose-session-ended-as-failed.md)).
- The metadata and the commits of the destination are separate. Metadata that did not end never tells of success.
- The set up of credentials or of a source before the pipeline is made is not part of the recorded attempt.
- Missing metadata means unknown. It does not mean empty or current.

## Declare derived datasets on the pipeline

```ts
import { SemaphoreSlim } from '@zukhruf/async';

import { DocumentText, LocalFiles, Pipeline } from '@eltjs/elt';
import { ComputedDataset, SQLiteSyncHistory, View } from '@eltjs/elt-sqlite';
import { MacOSDocumentParser } from '@eltjs/source-apple-macos/macos-document-parser';

const pipeline = new Pipeline({
  history: new SQLiteSyncHistory(),
  clock: globalThis,
  connections: [connection],
  derived: [
    // Computed on write: a rule makes one output for each stored file.
    new ComputedDataset({
      into: sqlite,
      name: 'document_text',
      description: 'The text of each stored document.',
      from: [documents],
      compute: new DocumentText({
        parser: () => new MacOSDocumentParser(),
        files,
        column: 'documentRef',
      }),
    }),
    // Computed on read: SQLite runs the query at each read.
    new View({
      into: sqlite,
      name: 'document_count',
      description: 'How many documents loaded.',
      columns: { n: 'Number of documents.' },
      sql: 'SELECT count(*) AS n FROM documents',
    }),
  ],
  admission: new SemaphoreSlim(1),
});
```

`connection` copies a stream into the table `documents`, and `files` is the `LocalFiles` that keeps its stored files, which `DocumentText` reads through it. Each kind of derived dataset is a class of a destination package. The SQLite, Postgres and SQL Server destinations each have `View` and `ComputedDataset`; see [elt-sqlite](../destinations/sqlite/README.md), [elt-postgresql](../destinations/postgresql/README.md#declare-a-computed-dataset) and [elt-sqlserver](../destinations/sqlserver/README.md#declare-a-computed-dataset). See [ADR 0001](./docs/adr/0001-derived-data-is-declared-on-the-pipeline.md).

## When the pipeline refreshes

- **Each commit** of a copy asks for a refresh in the background, in a run and in a watch. Thus a long pass shows its derived data while it reads, from what its checkpoints committed. One refresh runs at a time. A commit while a refresh runs asks for one more refresh after it. No pass waits for a refresh. See [ADR 0017](./docs/adr/0017-each-commit-asks-for-a-refresh.md).
- **A run** waits for the refresh that runs after its passes, and then refreshes each derived dataset one more time, also when some copies or datasets failed. Then a dataset whose last refresh failed, or that a later run took and no refresh made since, rejects the run, as itself; else a copy that did not load completely rejects it with `PipelineError`. See [ADR 0002](./docs/adr/0002-a-run-refreshes-its-derived-data-also-when-copies-failed.md).
- **A watch** also asks for a refresh after each pass. See [ADR 0003](./docs/adr/0003-a-watch-refreshes-in-the-background-one-refresh-at-a-time.md).
- **A failed dataset** waits for the refresh after the next pass. A refresh for a commit does not try it again. Thus a dataset that always fails is tried once for each pass. See [ADR 0031](./docs/adr/0031-a-dataset-failure-fails-only-its-dataset-and-a-watch-gives-it-beside-its-passes.md).
- **A dataset that reads a failed one** is skipped: it keeps its data and does not refresh, and `derived_status` says `skipped`, with the name of the failed dataset in `skipped_by`. So is each dataset that reads a skipped one. They refresh in the refresh in which the failed one recovers, also in a retry. When the failed dataset is a [taken one](#when-a-derived-dataset-fails), `derived_status` stays as it is. A dataset that cannot tell what it reads refreshes, as when nothing failed. See [ADR 0061](./docs/adr/0061-a-dataset-that-reads-a-failed-one-is-skipped-and-keeps-its-data.md).
- **The order** of the derived datasets comes from what they read: each one refreshes after the datasets that it reads, wherever they are in the list. Of the datasets that are ready, the first one of the list refreshes first. Each dataset tells the pipeline [what it reads](#write-a-kind-of-derived-dataset). A `View` asks its store: SQLite, [Postgres](../destinations/postgresql/README.md#declare-a-view) or [SQL Server](../destinations/sqlserver/README.md#declare-a-view). A view that cannot tell refreshes after the datasets that can tell and are ready: put it after the datasets that it reads. See [ADR 0060](./docs/adr/0060-the-pipeline-orders-its-derived-datasets-by-what-they-read.md).
- **A clear** refreshes each derived dataset one time after it emptied the copies, in the same order, only to remove what the dataset made of the rows that went. It makes nothing, tries no failed dataset again and skips none below a failed one. `clear([])` refreshes none. See [ADR 0063](./docs/adr/0063-a-clear-removes-what-the-derived-datasets-made-of-the-rows-it-removes.md).
- **A circle**, datasets that read each other as far as elt can tell, refuses nothing: the first one of the list refreshes first, so a list in a right order still runs. A real circle fails when the store refuses it, and the error of the run names the circle. See [Errors](#errors).
- A run does not refresh after an abort, or after an error that no sync history recorded. A stop that comes after the passes only stops the refresh. The next refresh continues the work.

## Declare a composite dataset

A `CompositeDataset` is one declaration that makes many derived datasets, its members, for one job. For example, the `Vectorizer` of [`@eltjs/vectorizer`](../vectorizer/README.md) makes the chunks, the keyword index, the passages and the vectors of a table. A class that extends `CompositeDataset` gives:

| Member                             | Gives                                                                                                 |
| ---------------------------------- | ----------------------------------------------------------------------------------------------------- |
| `name`                             | the name of the composite, which a failure gives                                                      |
| `members`                          | one or more derived datasets, in the order they refresh in. A member reads only the members before it |
| `validate({ copies, configured })` | optional: refuses, with no I/O, a declaration that the copies of the pipeline cannot feed             |

The pipeline takes a composite in `derived`, beside other derived datasets:

- `pipeline.derived` gives the members of each composite in its place.
- The name of the composite and the name of each member must be distinct from all other names of `derived`. Else the run or the watch rejects with a `TypeError` before it reads.
- The pipeline validates the composite, and then each member.
- The members refresh in the order of `members`. In the [order](#when-the-pipeline-refreshes) of the pipeline, a composite is one dataset: it refreshes after each dataset outside it that a member reads, and before each dataset that reads a member ([ADR 0060](./docs/adr/0060-the-pipeline-orders-its-derived-datasets-by-what-they-read.md)). A dataset that refreshes after the composite finds each member in `earlier`, so a view that reads a member waits while the member waits.
- A composite fails as one dataset. The first member that fails stops the members after it, which are `skipped` by it, and the refresh after the next pass tries the composite again from its first member. Each member keeps its own row of `derived_status`. The error names the member: a watch yields `{ kind: 'refresh', dataset: <composite>, error }` where `error` is the `DerivedDatasetError` of the member, and a run rejects with the `DerivedDatasetError` of the composite, whose `cause` is that of the member.
- When a dataset outside the composite failed, each member that reads it, also through other members, is `skipped`. The other members refresh.
- A member cannot be a composite.

See [ADR 0034](./docs/adr/0034-a-composite-dataset-refreshes-its-members-in-order-as-one-dataset.md). The recipe [Write a composite dataset whose members refresh in order](./docs/recipes/write-a-composite-dataset.md) gives a full program.

## Write a rule

A computed dataset gives each input to its rule. A rule is a class that extends `Rule<Input, Columns, Reads>`, where `Columns` is the type of its `output` and `Reads` the tuple of the columns that `read` looks at, such as `readonly ['id', 'text']`:

| Member                    | Gives                                                                                                                                                                                                                                                                                                                                                                                                      |
| ------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `key`                     | the name and the description of the key column, for example `ref`                                                                                                                                                                                                                                                                                                                                          |
| `output`                  | the rule columns that the rule adds to each output, each with its kind and a description                                                                                                                                                                                                                                                                                                                   |
| `batch`                   | how many inputs one call of `compute` takes, for example the texts of one model call                                                                                                                                                                                                                                                                                                                       |
| `concurrency`             | how many calls of `compute`, and how many reads of `identity`, run at the same time, for example files that are parsed side by side                                                                                                                                                                                                                                                                        |
| `reads`                   | the columns of a loaded row that `read` looks at, so the destination selects only those                                                                                                                                                                                                                                                                                                                    |
| `read(row)`               | the key and the input of one loaded row, or `null` when the row has no input. A refresh calls it again on the same row when a call computes that input, so it gives the same input for the same row; a row that reads `null` the second time fails the refresh with a `TypeError` ([ADR 0051](./docs/adr/0051-a-computed-refresh-keeps-the-inputs-it-read-on-disk-so-its-heap-does-not-grow-with-them.md)) |
| `identity(input)`         | the rule identity of the input, or `null` when the rule does not handle it, or an `UnidentifiedInput` when the rule cannot identify the input now                                                                                                                                                                                                                                                          |
| `fingerprint()`           | a value that changes whenever `identity` could change for some input, or `read` gives another key or input of the same row, so a refresh can skip while no input and no rule changed. elt compares `reads` itself                                                                                                                                                                                          |
| `compute(inputs, signal)` | one output for each input, in order: `{ value }`, `{ empty: true }`, `{ error }` or `{ gone: true }`                                                                                                                                                                                                                                                                                                       |

`reads` is the tuple `Reads` itself, and `read` takes a `LoadedRow<Reads[number]>`, a row of the columns in `reads` alone. A `read` that looks at another column does not compile, and neither does a `reads` that lists fewer columns than `Reads`.

Most rules make every output the same way, for example with one model and one prompt. Such a rule extends `UniformRule<Input, Columns, Reads>` and gives its one rule identity in `madeBy()`; the class gives `identity(input)` and `fingerprint()` from it. A rule whose identity depends on its input, such as `DocumentText`, extends `Rule` and gives both.

A rule that makes each output from one row with a plain synchronous function is a `RowRule`, which needs no class of its own, no batch and no `read`:

```ts
const lengths = new RowRule({
  madeBy: 'lengths@1',
  key: { name: 'note', description: 'The note.', columns: ['id'] },
  reads: { id: 'integer', text: 'text' },
  output: {
    length: { type: 'integer', description: 'The length of the note.' },
  },
  compute: ({ text }) =>
    text === '' ? { empty: true } : { value: { length: text.length } },
});
```

- `reads` gives the kind of each column: `text` is a `string` in `compute`, and `integer` a `number` that is a safe integer, also where the driver gives a `bigint` as text, as those of Postgres and SQL Server do. A `NULL`, a missing column or a value of another type throws an error that names the column and the kind, and the dataset fails.
- `key.columns` names one or more columns of `reads`. The key is the value of one column as text, or the JSON array of the values of several, in the order of the list: `["call-1","--json"]`.
- `compute` gives the output of its row. A function that returns a promise does not compile: a rule that waits, such as for a model or a file, needs a `batch` and a `concurrency`, so it extends `UniformRule`. A `compute` that throws fails the dataset. To fail only its row, give `{ error }`.

A rule that cannot identify an input now, such as a file on an unplugged disk, gives `new UnidentifiedInput({ identity })`. A stored `computed` or `empty` output of the same input then stays, and `compute` does not run for it, while the `fingerprint()` is that of the last refresh that ended `current` and no later refresh wrote the row. In every other case the refresh computes the input, and `identity` names its row. A dataset that reads a `View` keeps no position, so it computes the input each time that `identity` is not the stored one. See [ADR 0053](./docs/adr/0053-a-computed-refresh-keeps-an-output-whose-input-its-rule-cannot-identify-now.md).

The dataset makes an output again when its input or its rule identity changes. See [ADR 0005](./docs/adr/0005-an-output-is-made-again-when-its-rule-identity-changes.md). An output is a function of its input hash and its rule identity, so a key whose input and rule identity a stored `computed` or `empty` row of another key already has takes that row, and the rule makes each input once for all the keys that share it; a `failed` row is never reused. See [ADR 0039](./docs/adr/0039-a-stored-output-answers-every-key-of-its-input-hash-and-rule-identity.md). The recipe [Write a rule and a table rule, and compute a dataset with them](./docs/recipes/write-a-rule-for-a-computed-dataset.md) gives a full program.

Each rule column has a kind. The kind sets the type of the value that `compute` gives for the column, so a rule that gives a string to a vector column does not compile:

| Kind                                   | Value                                       | SQLite    | Postgres       | SQL Server       |
| -------------------------------------- | ------------------------------------------- | --------- | -------------- | ---------------- |
| `{ type: 'text' }`                     | `string`                                    | `TEXT`    | `text`         | `nvarchar(max)`  |
| `{ type: 'blob' }`                     | `Uint8Array`                                | `BLOB`    | `bytea`        | `varbinary(max)` |
| `{ type: 'integer' }`                  | `number`, a safe integer                    | `INTEGER` | `bigint`       | `bigint`         |
| `{ type: 'vector', dimensions: 1536 }` | `Vector` of `@zukhruf/vectors`, 1536 values | `BLOB`    | `vector(1536)` | `vector(1536)`   |

```ts
const columns = {
  tokens: { type: 'integer', description: 'The tokens of the text.' },
  vector: {
    type: 'vector',
    dimensions: 1536,
    description: 'The text as a vector.',
  },
} as const;

class Chunks extends UniformRule<
  string,
  typeof columns,
  readonly ['id', 'text']
> {
  override readonly output = columns;
  override readonly reads = ['id', 'text'] as const;
  // compute gives { value: { tokens: 12, vector: Vector.from(values) } }
}
```

A column with no value is `NULL`. SQLite keeps a vector as the bytes of `toSql` of `@zukhruf/vectors/sqlite`: float32 values, little-endian. Postgres keeps it as a `vector(n)` of pgvector, and sends it as the text of `toSql` of the npm package `pgvector` (55bb5503). SQL Server keeps it as a `VECTOR(n)` of float32 values, of at most 1,998 dimensions, and sends it as the JSON text of `toSql` of `@zukhruf/vectors/sqlserver`. A value that does not fit its column is a rule failure of its input, with an error that names the column: an integer that is not a safe integer, or a vector of other dimensions than its column, with both counts. A `Vector` holds only finite values, so a vector with `NaN` or `Infinity` fails in the rule, where the rule makes it.

Two rules that give one output for each input exist:

| Rule                                            | Package            | Input                                                      | Output                                                                                                                                               |
| ----------------------------------------------- | ------------------ | ---------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------- |
| `DocumentText({ parser, files, column })`       | `@eltjs/elt`       | the ref in `column`, which the `FileStorage` `files` opens | `content`, the text that a `DocumentParser` reads. The rule identity is the parser of the format of the file                                         |
| `Embedding({ model, dimensions, key, fields })` | `@eltjs/embedding` | the text of `fields`, with a line break between them       | `vector`, a vector column of `dimensions`, from an AI SDK embedding model. The rule identity is the provider, the id of the model and the dimensions |

One [table rule](#write-a-table-rule) exists: `Chunking({ tokenizer, maxTokens, overlapTokens, key, fields })` of [`@eltjs/chunking`](../chunking/README.md). Its input is the text of `fields`, with a line break between them. Its parts are the chunks of that text, each with its `text`, `tokens`, `start` and `end`.

`rowText(row, fields)` gives the text of `fields` of a loaded row, with a line break between them, as `Embedding` and `Chunking` read it. A field that has no text, or only white space, is not in it. A row with no text in any field gives `null`. A rule of your own can read its input with it.

`DocumentText` asks for its parser at each refresh, so a parser that the host changed, for example a new speech model, applies from the next refresh.

`DocumentText` opens each file with `files.open(ref)`, gives the path to the parser, and disposes the file after the parse. A file that rows name and that `files` does not hold is a failure of its row, unless the row has a text that the same parser made, with the message of the `StoredFileMissingError` of the storage. This is also true when `identityFor` reads the `head` of that file and there is no text to keep: the `rule` of the row is then the identity of the parser. Each other error of `open`, such as a folder that this process may not read, is a failure of the storage, so the refresh fails. The error of `LocalFiles` names the folder and the ref, and tells you to reload the copy that stored the file. For example, a host that moves to a new disk keeps its rows, but the folder on that disk has no files, so each file that the dataset reads again fails. A file that a commit removed with its rows while the refresh read it also fails its row, and the refresh that the commit asks for then removes that row.

## Write a table rule

A table rule gives one or more parts for one input, as a table function of SQL gives rows. For example, a rule cuts a long text into chunks that an embedding model can take. A table rule is a class that extends `TableRule<Input, Columns, Place, Reads>`, or `UniformTableRule` when one identity makes every part. It has the members of a rule, and one more group of columns:

| Member                    | Gives                                                                                                |
| ------------------------- | ---------------------------------------------------------------------------------------------------- |
| `output`                  | the content columns of each part: what the part is, for example its text                             |
| `place`                   | the place columns of each part: where the part is in its input, for example its offsets              |
| `compute(inputs, signal)` | one result for each input, in order: `{ parts }`, `{ empty: true }`, `{ error }` or `{ gone: true }` |

`parts` holds one or more parts in order, each with the values of both groups. A list of no parts does not compile: an input with no parts is `{ empty: true }`.

```ts
const content = {
  text: { type: 'text', description: 'The text of the piece.' },
} as const;
const place = {
  start: { type: 'integer', description: 'Where the piece starts.' },
} as const;

class Lines extends UniformTableRule<
  string,
  typeof content,
  typeof place,
  readonly ['id', 'text']
> {
  override readonly output = content;
  override readonly place = place;
  // compute gives { parts: [{ text: 'one', start: 0 }, { text: 'two', start: 4 }] }
}
```

The `ComputedDataset` of elt-sqlite, elt-postgresql and elt-sqlserver takes a `Rule` or a `TableRule` in `compute`. For a table rule, the dataset keeps one output row for each key, with no rule column, and one row for each part, with the key, `seq`, the content columns and the place columns. See the README of each destination for its parts table, and [ADR 0026](./docs/adr/0026-a-rule-can-give-many-parts-for-one-input.md).

- `seq` is the order of the part in its input, from 0.
- The output row and its parts are written in one commit. A part with the same values as the stored part of its key and `seq` keeps its commit. A changed part is written. A stored part with a `seq` past the new parts is deleted. An output row that is `empty` or `failed` has no parts, and the deletion of an output row deletes its parts.
- A value of a part that does not fit its column fails the input, with an error that names the part and the column, for example `Part 0: The column start takes a safe integer, and the rule gave 0.5.`
- `derived_status` counts the output rows, one for each key. `pending` counts the inputs, not the parts.

## Write a kind of derived dataset

A rule gives one output row for each key. When the output of a dataset is not one row for each key, write a kind of derived dataset that makes its data itself. For example, the `KeywordIndex` of [`@eltjs/vectorizer`](../vectorizer/README.md) keeps an FTS5 index of the passages in one transaction (`packages/vectorizer/src/sqlite/keyword-index.ts`), and the `Reports` of what-is-going-on put each crawled article in an event again at each refresh. A kind is a class that extends `DerivedDataset<Target>` (`src/core/derived-dataset.ts`):

| Member                                                 | Gives                                                                                                                                                                                                                                      |
| ------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `name`                                                 | the name of the dataset, which a failure gives                                                                                                                                                                                             |
| `relations`                                            | each relation that a refresh makes for readers and for the datasets that read it, as its store names it. Empty for a dataset that makes none                                                                                               |
| `into`                                                 | the destination that a refresh writes, whose store holds the `relations`                                                                                                                                                                   |
| `definition()`                                         | what decides the rows of the dataset beside what it reads, for its [fingerprint](#derived-datasets-of-a-destination): the SQL, the statements that make the table, or `computedDefinition({ from, rule })` for a dataset that a rule makes |
| `validate({ copies, configured })`                     | optional: refuses, with no I/O, a declaration that the copies of the pipeline cannot feed                                                                                                                                                  |
| `reads({ among, signal })`                             | the derived datasets of `among` that this one reads, and the name of each relation that it reads itself, as far as its store can tell now                                                                                                  |
| `refresh({ copies, clock, earlier, signal, trigger })` | brings the data in step with what the copies committed. It is safe to repeat. For the trigger `clear` it only removes, and asks no model                                                                                                   |
| `skip({ by, claim, clock, signal })`                   | records in `derived_status` that the pipeline did not refresh the dataset, because the dataset `by` failed. It changes no data                                                                                                             |
| `failureType(error)`                                   | the [failure type](#failure-types) of an error of `refresh`, as the store it writes tells                                                                                                                                                  |

The pipeline calls `validate` at the start of each run and each watch, also when a source cannot describe its streams:

- `copies` holds every copy that the pipeline declares, in declared order: each `ConnectionCopy` has its `connection` and its `copy`. Use it to check which table a copy loads and which names the copies make.
- `configured` holds the copies whose streams this run knows: each `ConfiguredCopy` also has its `configuration`. Use it only for a check that needs the schema of a stream. A copy that is not in it fails alone, so do not refuse the dataset for it.

The pipeline asks `reads` for the [order](#when-the-pipeline-refreshes) of the refreshes:

- `among` holds each dataset that the pipeline refreshes, this one and the members of each composite too. `reads` gives those that make a relation that the dataset reads: `into` is the store that it reads, and one of the `relations` has the name that it reads. The dataset compares both as its store does. Two stores can each hold a relation of one name, so the name alone is no match.
- `{ kind: 'known', datasets, names }` holds all that the dataset reads. `names` has each relation of the store of `into` that the dataset reads itself, also a table that a copy loads. A dataset that the store recorded stands for itself there, so `names` does not depend on `among`. It is null when the dataset reads a dataset of another store, of which a name says nothing here. The pipeline keeps it, so what a dataset reads must not change while the process runs. `knownReads({ into, inputs, tables, among, sameStore, key })` gives this answer for a kind that knows its inputs. Each input is `{ into, relations }`, as a `View` is one. `into` is the store that the dataset writes, and `tables` names the tables of copies that it reads. `sameStore` is the test of the destination package: `sameFile` of elt-sqlite, `sameDatabase` of elt-postgresql or elt-sqlserver. `key` gives the form that two names share when the store takes them for one, for example lower case.
- `{ kind: 'missing', maker }` is the answer while a relation that the dataset reads is not there yet. `maker` is the dataset of `among` that makes it: the pipeline refreshes the maker first, and then asks again. `maker` is `undefined` when no dataset makes it, for example for a table that no copy loaded yet: the pipeline does not ask again in that refresh.
- `{ kind: 'unknown' }` is the answer when the store gives no hint, for example while a column is not there yet, or while the store cannot be reached. The pipeline asks again when another dataset refreshed since: once when no dataset is ready, and once at the turn of the dataset.
- When the answer is inferred, for example from SQL, prefer a dataset too many to one too few. One too many does not break a list in a right order. One too few in a `known` answer can: the dataset can then refresh before the one that it reads, while that one cannot tell or waits. So give `unknown` when the answer can lack a dataset, for example when the SQL calls a function that can read a table.
- The pipeline records the answer with the fingerprint of the dataset in `derived_lineage`, under the first name of `relations`. So that name must be the one that the dataset writes in `derived_status`. A kind writes nothing for this ([ADR 0065](./docs/adr/0065-the-pipeline-records-what-each-derived-dataset-is-made-from.md)).
- When no dataset that told all is ready, the pipeline refreshes the first one of the list. So a list in a right order stays right, also with datasets that cannot tell. In a list in a wrong order, that refresh waits or fails.
- An error that `reads` throws is not a dataset failure: it rejects the run or the watch.

The arguments of `refresh`:

- `copies` is the same list of every declared copy. A kind finds in it the copies that make the relations that it reads. A copy that failed, or that the run could not configure, is in it too: its table keeps what earlier runs loaded, or is not there yet.
- `clock` is the clock of the pipeline. It gives the time of each change that the refresh makes.
- `earlier` holds the derived datasets that this refresh follows, in the order they refreshed in. Thus a dataset that reads one of their `relations` can tell an input that still waits from an input that the pipeline never makes.
- `signal` is the signal of the run or the watch. A refresh that a stop ended is not a failure.
- `trigger` is a `RefreshTrigger`, why the pipeline refreshes: `{ kind: 'commit', tried, claim, leavesForeignRow }` after a commit of a copy, `{ kind: 'pass', tried, claim, leavesForeignRow }` after the passes, or `{ kind: 'clear', claim }` after a clear. `tried` holds the keys that the commit refreshes of these passes tried. A commit refresh adds to it. A pass refresh tries again what failed, except these keys, which wait for the next pass. Thus a failing input is tried at most once for each pass. A kind with no keys does not read `tried`. A refresh calls `leavesForeignRow()` when it leaves a stored row that another definition of the dataset may have made, so the pipeline records no `fingerprint` of the dataset. `claim` is the `Claim` of this run: each transaction of the refresh that writes a row, a view, the status or the position of the dataset checks it first, and throws a `TakenError` once a run with another definition took the dataset. For `clear`, the kind only removes what it made of the rows that went, also from its history. It makes nothing and calls no model. Thus a kind that calls a model or keeps old rows must test for `clear`. See [ADR 0063](./docs/adr/0063-a-clear-removes-what-the-derived-datasets-made-of-the-rows-it-removes.md).

The pipeline calls `skip` in place of `refresh` when a dataset that this one [told](#when-the-pipeline-refreshes) that it reads failed or was skipped. `by` is the name of the failed dataset, and `claim` is a `Claim` as in `trigger`. The kind writes it with `skipped(by)` of its `DerivedStatus`, and each destination gives `recordSkipped`, which does that for a dataset of its store. The pipeline calls `skip` once for a cause, not at each refresh. When `skip` rejects, nothing fails: the process warning `ELT_UNRECORDED_REFRESH` says why, and the refresh after the next pass calls it again.

The rules of a kind:

- Each transaction that changes a relation of the dataset checks `trigger.claim` first, with `holdClaim` of its destination, and the `DerivedStatus` gets the same claim. Without the check, an older version of the program writes over the rows of a newer one ([ADR 0067](./docs/adr/0067-the-newest-definition-takes-a-derived-dataset-and-an-older-run-writes-nothing-more-to-it.md)).
- When a relation that the kind reads is not there, the dataset waits and keeps what it made, and the refresh calls `trigger.leavesForeignRow()`, because another definition may have made those rows. If the kind reads it as no rows, it deletes its outputs, and the next refresh pays for each of them again. Only for the trigger `clear` does a computed dataset remove all its rows then, because nothing tells what they were made of ([ADR 0063](./docs/adr/0063-a-clear-removes-what-the-derived-datasets-made-of-the-rows-it-removes.md)).
- A refresh can run while a copy loads, so it reads only what committed.
- An error that `refresh` throws is a [dataset failure](#when-a-derived-dataset-fails). The kind runs its refresh in `record(refresh, { signal })` of its `DerivedStatus`, which writes `failed` in the row of the dataset in `derived_status` when the refresh throws. Inside it, the kind writes `refreshing`, `current` or `waiting`. Each destination gives the parts that its own kinds use, such as the writer of that row: see [elt-sqlite](../destinations/sqlite/README.md#write-a-kind-of-derived-dataset-in-another-package), [elt-postgresql](../destinations/postgresql/README.md#write-a-kind-of-derived-dataset-in-another-package) and [elt-sqlserver](../destinations/sqlserver/README.md#write-a-kind-of-derived-dataset-in-another-package).
- The pipeline takes a kind in `derived`, beside views, computed datasets and composite datasets. The type of each item of `derived` is `DeclaredDataset<Target>`: a `DerivedDataset` or a `CompositeDataset`.

The recipe [Write a kind of derived dataset whose output is not one row for each key](./docs/recipes/write-a-kind-of-derived-dataset.md) gives a full program.

## When a derived dataset fails

- **A rule failure** is the output of its input: the status `failed` and the reason. The load and the run continue, and the next refresh tries the input again. See [ADR 0004](./docs/adr/0004-a-rule-failure-stays-on-its-output.md).
- **A refused value** is a rule failure too: when the store refuses a value of one output, which `refused(error)` of the destination's `PreparedOutputs` names (Postgres: SQLSTATE class 22 and 54000), the refresh writes the rows of that batch one at a time, and only the refused row is `failed`, with the store's error. A batch is one statement, so without this one bad value would fail every row of it, as a poison message stops a queue. Any other error of the store is a dataset failure.
- **A dataset failure**, for example SQL that SQLite refuses or a rule that cannot give its fingerprint, fails only its dataset. The dataset records `failed` and the error in `derived_status`. When it cannot be recorded there, for example on a full disk, the run still rejects with the error of the dataset, and the process warning `ELT_UNRECORDED_REFRESH` says why the status is missing. The datasets that read the failed one, also through others, are [skipped](#when-the-pipeline-refreshes): they keep their data, and no failure is given for them, except by a run that lost one of them before to a later run. The other datasets still refresh, and the passes go on. No sync history records a dataset failure. See [ADR 0031](./docs/adr/0031-a-dataset-failure-fails-only-its-dataset-and-a-watch-gives-it-beside-its-passes.md).
  - A watch yields a `DatasetFailure`, `{ kind: 'refresh', dataset, error }`, when the dataset starts to fail. `dataset` is its name, and `error` is its own error, for example the error of the store. While the dataset keeps failing, the watch yields no more failures for it, except one when a later run took the dataset. After a refresh of it ends with no failure, a new failure is yielded again.
  - A run rejects after its last refresh when the last refresh of a dataset failed, or when a later run took a dataset and no refresh of it succeeded since. When one dataset failed, the run rejects with its `DerivedDatasetError`: its `dataset` names the dataset, and its `cause` is the error of the store. When more than one failed, the run rejects with a `DerivedDatasetsError`, an `AggregateError` whose `errors` holds the `DerivedDatasetError` of each, in the order of the list. A dataset failure comes before a `PipelineError`: no sync history records it, so the run rejects with it also when copies failed. Its message then starts with the copies that failed, as a `PipelineError` names them, since one of them can be why: `The following copies did not load completely: notes: the store is not there. Derived dataset top failed: no such table: middle`. The sync history still records those copies.
  - A dataset that failed for a `transient` reason, by the type that its `failureType` gives, is tried again once its retry is due, on the delays of a watch's retries, also while no pass comes: in a run until 5 failures in a row, and in a watch for as long as it runs. A run settles only after its last retry. A dataset that failed for another reason waits for the refresh after the next pass. A composite asks the member that failed. When `failureType` itself throws, no more refreshes run, and the run or the watch rejects with that error. See [ADR 0043](./docs/adr/0043-a-transient-failure-is-retried-by-run-and-by-a-watch-and-a-system-failure-fails-at-once.md).
  - A refresh that the stop of a run or a watch ended is not a failure.
- **A taken dataset** is one that a later run with another definition took, such as a new version of the program that started while the old one runs. The run whose first claim of the dataset is later wins. The older run writes nothing more to the dataset, not even its status, and does not refresh the datasets that read it. Its other datasets go on. It rejects as for each other dataset failure, and with the loss also when a later refresh of the dataset fails for another reason or is skipped, until one succeeds. A watch gives the loss one time as a `DatasetFailure`, also when the dataset failed for another reason before, and does not take the dataset back. To find the `TakenError`, walk `cause` while it is a `DerivedDatasetError`, from the error of the run, from each of `errors` of a `DerivedDatasetsError`, or from the `error` of the `DatasetFailure`: for a member of a composite it is one level deeper. `derived_status` tells nothing of the loss, so a host that reads only the status does not see it. Two runs of one definition take nothing from each other. See [ADR 0067](./docs/adr/0067-the-newest-definition-takes-a-derived-dataset-and-an-older-run-writes-nothing-more-to-it.md).
- **One store takes one version of a program at a time.** To change the version of your program, stop the old process before you start the new one, also when each applies its warehouse declaration at its start: the apply does not stop the other process.
- **A copy that failed** keeps its last committed rows. The derived data of those rows stays as it was.

## When a failure escalates

Some failures are the host's to act on, not a failure of a file, a dataset or a copy. For example, `Pool.run` of `@zukhruf/pool` rejects with `DeprecatedRevisionError` once a newer host started on its store, and the host must start again on the newer code. The side that raised such an error throws an `EscalatedFailure` with the error as its `cause`, as Akka's supervisor escalates a failure to its own supervisor. `MacOSDocumentParser` does this for the `DeprecatedRevisionError` of its OCR pool and of its speech model. No bulkhead of the pipeline holds an escalated failure:

- **A rule** makes no row of it, and the dataset records no `failed` status. The refresh stops, and no refresh starts after it.
- **A file-read parser** of a copy fails no stream. The read stops, and each copy that is still open is cancelled. The sync history records the pass `cancelled`, so no copy is `failed`.
- **`run()`** rejects with the escalated failure itself once every pass ended, not with a `DerivedDatasetError` or a `PipelineError`.
- **`watch()`** stops every connection and then rejects with the escalated failure itself. It yields no `DatasetFailure` for it.

elt never wraps an escalated failure, so a host knows it by `instanceof EscalatedFailure`:

```ts
try {
  for await (const event of pipeline.watch({ signal })) report(event);
} catch (error) {
  // The process exits, and its supervisor starts it again on the new code.
  if (error instanceof EscalatedFailure) throw error;
  saveFailure(error);
}
```

See [ADR 0037](./docs/adr/0037-an-escalated-failure-passes-every-bulkhead-and-the-run-or-the-watch-rejects-with-it.md).

## Positions of a destination

A destination that numbers its commits gives positions, so a reader can read it as of a commit where no pass is half done. The destination reads its numbering from its own store, and `@eltjs/elt` gives the rules that each destination applies to it:

- `numbering({ epoch, minValid, expiredBy, settled, spans })` finds the positions from the first and last commit of each load, with a sweep line: an end is a position when no load that began at or before it ends after it. An open load has `last: null` and reaches past every later commit. Only the positions from `minValid` to the high-water mark `settled` are kept.
- `parsePosition(text, store)` reads `<epoch>:<number>`, and refuses other text with a `TypeError` that names the store, such as `{ engine: 'SQLite', noun: 'file' }`.
- `positionsAfter(numbering, since, store)` gives the positions after `since`, or each one, or `{ expired }` with the reason.
- `readingExpiry(numbering, position, store, where)` gives why a reading cannot read as of a position: of another epoch, past the high-water mark, or before `min_valid` and what set it (the retention, a change of type that is not a widening, or a clear). It throws a `TypeError` for a commit inside a pass.
- `readingNumber(numbering, asked, store, where)` gives the commit that a reading reads, with the numbering: the asked position after `readingExpiry`, or the newest position when none is asked. A store with no position gives `{ expired }`. The destination then reads that commit in its own snapshot.
- `staleness({ epoch, minValid, expiredBy }, position, store)` gives why a position that the store once had is no longer read exactly: of another epoch, or before `min_valid`. A reader that knows only these three values, such as a guard inside a view, asks it.

## Derived datasets of a destination

Each SQL destination keeps its own `View` and `ComputedDataset`, and drives three rules of `@eltjs/elt` with its own storage:

- `refreshComputed({ rule, rows, prepare, forget, status, trigger, signal, log })` brings the outputs of a computed dataset in step with its inputs. The destination gives `rows(take)`, which streams each row of each relation that the dataset reads to `take`, with the columns that the rule reads, and gives `false` while a relation that the dataset reads is gone. The refresh calls `rule.read` on each row, keeps the first row of each key in a TEMP table of SQLite in an anonymous temporary file, and reads a row again from that file when a call computes it. So its heap holds the key, the input hash and the rule identity of each input, and the inputs of the calls that run, not every input. See [ADR 0051](./docs/adr/0051-a-computed-refresh-keeps-the-inputs-it-read-on-disk-so-its-heap-does-not-grow-with-them.md). The destination also gives `prepare(keys, reuse)`, which makes the table match its declaration, gives `reuse` every stored row, reads the rows of the keys that `reuse` gives with their values or parts, then removes each row whose key has no input, and gives those rows as `reused` with `storeAll`, `settle`, `counts` and `refused`; `reusedRow` builds each of them from what the destination read. Each write is one commit. `refused(error)` gives the store's reason when the error of a failed write is one that a value of a row can cause, and `null` for each other error. When it gives a reason, the refresh writes the rows of that write one at a time. A row that the store still refuses is stored `failed`, with the store's error. Each other error fails the refresh. The rule decides what is due: an input whose hash or rule identity changed, an input that the rule cannot identify now and that has no output to keep ([ADR 0053](./docs/adr/0053-a-computed-refresh-keeps-an-output-whose-input-its-rule-cannot-identify-now.md)), or a failed row on the refresh after the passes, each input at most once for each pass. A due input whose input hash and rule identity a stored computed or empty row holds takes that row; the rule gets each other input hash and rule identity once. It runs `rule.concurrency` calls of `rule.batch` inputs. A call gives its rows to one writer and frees its place, so the next call computes while the rows commit. The writer runs one commit at a time, and each commit has the rows of every call that ended while the commit before it ran (group commit). A call waits only while the rows of `rule.concurrency` calls already wait for the next commit, and the refresh ends once every row is committed. See [ADR 0041](./docs/adr/0041-a-computed-refresh-frees-a-call-after-its-compute-and-one-writer-commits-the-rows-in-groups.md). It fails each output whose value does not fit its rule column, so a destination gets only values that fit: it keeps each kind in its own form. The kind of the rule sets the rows that `prepare` takes: an `OutputRow` with the values of a `Rule`, or a `TableOutputRow` of a `TableRule`, whose computed row has its parts, each with the values of its content and place columns. An empty or failed row has no values and no parts. The destination writes the output row and its parts in one commit.
- For the trigger `clear`, `refreshComputed` calls only `rows` and `forget(inputs)` of the destination, and nothing of the rule but `read`. `inputs` has the hash of each input by its key. In one commit, `forget` removes each row, with its parts, that was not made of one of them, expires each position before that commit, and empties the history of the dataset. It gives how many rows of each status stay, or `null` when no refresh made the dataset yet. See [ADR 0063](./docs/adr/0063-a-clear-removes-what-the-derived-datasets-made-of-the-rows-it-removes.md).
- `refreshComputed` also takes `log`, the `ChangeLog` of the inputs, or `null` while an input keeps no log of its changes, such as a view. With a log, a refresh that read the inputs, ended `current` and left no row that another rule may have made commits a position `{ fingerprint, reads, inputs, outputs }` to the destination's checkpoint store, in the consumer group of the dataset's name, the stream of its declaration and the partition `'0'`. The next refresh ends `current` at once, with no counts, while the fingerprint, the `reads` of the rule, the identity of each relation of the dataset, and the identity and epoch of each input are the same, no mark is before its `min_valid`, no input committed or replaced a row after its mark, no refresh of the dataset, of any program, committed after the mark of the outputs, and it is no refresh after the passes with a failed row. The destination gives only the facts of its storage, as a `ChangeLog<Input>`: `store`, `inputs()`, `outputs()`, `changedSince(inputs, outputsMark)`, `whileOpen(closed)` and `failed()`. Each `InputLog` of `inputs()` gives its own `mark()`, taken before the reads, and `changedSince` takes an `InputMark` for each input, the input with the mark that the position kept for it, and `outputsMark`, the mark of the outputs in the position. `whileOpen` gives what the commit of the position runs in its transaction: it throws `closed` when a later refresh closed the load of this one. See [ADR 0046](./docs/adr/0046-a-computed-refresh-keeps-a-consumer-position-over-the-change-log-of-its-inputs.md).
- `refreshView({ publish, missing, awaited, withdraw, status, signal })` publishes a view, or lets it wait while the relation that the store's error names is one that a copy or an earlier derived dataset makes. While it waits, `withdraw` removes the view of its name that an earlier declaration made, as dbt drops a model's relation, so a view after it that reads it waits too. Any other error is the view's own failure.
- `DerivedStatus` gives the states of a row of `derived_status`: `waiting`, `refreshing` with counts, `current` with `as_of`, the counts and the fingerprint of the rule, which is null when no rule makes the rows, `failed`, and `skipped` with the name of the failed dataset. After a clear, `cleared(counts)` gives `current` with the inputs that have no row yet as `pending`. `record(refresh, { signal })` runs a refresh and is the one place that writes `failed`: it rejects with the error of the refresh also when the status cannot be written, and it records nothing for a stop, an [escalated failure](./docs/adr/0037-an-escalated-failure-passes-every-bulkhead-and-the-run-or-the-watch-rejects-with-it.md) or a `TakenError`. A destination writes the values in its `write`, and takes settled inputs off `pending` inside its own commit.
- `computedColumns` names the columns that each output row keeps beside the rule's own, with their descriptions.
- `DatasetIndex<Ordinary, Build>` is the type of an index that a computed dataset declares on one of its tables, which its destination makes at each refresh and drops when the declaration no longer has it: `{ type: Ordinary, columns }`, an ordinary index over key columns, or `{ type: 'vector', column, metric } & Build`, the index of the approximate search of one vector column. `metric` is a `VectorMetric`: `cosine`, `euclidean` or `dot`. Each destination gives the name of its ordinary index and the options of the build of its vector index: elt-sqlserver's computed dataset takes `SqlServerIndex`, ordinary indexes only, while a vector index with `diskAnn()` as its build (`SqlServerTableIndex = DatasetIndex<'nonclustered', { build: DiskAnn }>`) is kept on a base table in `marts` by its owner through `TableIndexes` ([elt-sqlserver ADR 0019](../destinations/sqlserver/docs/adr/0019-a-vector-index-is-kept-on-a-base-table-in-marts-by-its-owner.md)), and elt-postgresql takes `DatasetIndex<'btree', { build: Hnsw }>`. Each destination refuses, names and reconciles its indexes itself ([elt-sqlserver ADR 0013](../destinations/sqlserver/docs/adr/0013-a-computed-dataset-declares-its-indexes-and-the-destination-reconciles-them.md), [elt-postgresql ADR 0011](../destinations/postgresql/docs/adr/0011-a-vector-column-is-a-pgvector-vector-with-declared-indexes.md)).
- `partsView({ dataset, description, rule })` gives the view that readers query the parts of a table rule through: its name `<dataset>_parts`, its description, and each column in table order with its description: the key, `seq`, the content columns and the place columns.
- `reservedColumns(rule)` names the columns that no column of the rule may take, because the tables and the histories of the dataset keep them: the key, the computed columns, the part columns of a table rule, `committed_in`, `_elt_row_hash` and `replaced_in`. `refuseTakenColumns({ dataset, rule, reserved, key })` refuses a rule column, of either group of a table rule, whose name is in `reserved` or is the name of another rule column, and compares two names by `key`, as the store compares them. The constructor of each `ComputedDataset` calls it with `reservedColumns(rule)` and each other column that its destination keeps in the tables of the dataset.

The `readPassStatus` of a destination reads its sync history and gives a `PassStatus` of `@eltjs/elt`, with a `StreamPassStatus` for each stream of each connection, which names its `connection`. `combinedPass` shows the latest passes of several connections as one pass: it runs while one of them runs, and it is only as current as the least current one. `recordedPassStatus` gives the `PassStatus` of a row of the `sync_status` view, and `recordedStreamStatus` the `StreamPassStatus` of a row of `stream_status`; the destination gives each time as ISO text, and an unknown status or failure type is a `TypeError`.

The `readDerivedStatus` of a destination gives a `DerivedStatuses`: `datasets`, a `DerivedDatasetStatus` for each view and computed dataset, by name, and `complete`, which is true only when there is at least one dataset and each one is complete. A destination that no run built gives `{ complete: false, datasets: [] }`, so a host that asks `complete` never takes a search index that was not built for a complete one. A dataset is `complete` when every derived row is made: it is `current`, and for a computed one no row failed and none is pending. A view has no counts, a computed dataset has them once a refresh counted its inputs, only a failed dataset has an error, and only a skipped one has `skippedBy`, the name of the failed dataset. `rule` is the `fingerprint()` of the rule in the last refresh that ended `current` and compared the rows, or null. `recordedDerivedStatuses` gives the `DerivedStatuses` of the rows of `derived_status`. It leaves out a row whose relation is gone, unless the dataset waits, failed or was skipped.

With `{ of: names }`, `readDerivedStatus` gives a `TracedDerivedStatuses`: only the named datasets and all that they read, at any depth. Use it to ask about one dataset, for example a view that a release uses:

```ts
const { complete, datasets, missing } = readDerivedStatus('warehouse.db', {
  of: ['queries'],
});
// queries  reads ['tickets']  fingerprint '430935d4…'
// tickets  reads ['loaded']   fingerprint '78177ade…'
```

- `reads` holds the names that the dataset reads itself. A name that is in `datasets` or in `missing` is a derived dataset, and any other name is a table or view that a copy or the host made. A view over the reader view of a copy also names what is below that view, such as `raw_loaded`.
- `fingerprint` changes when the definition of the dataset, or of a dataset below it, changes: the SQL of a view, or the `fingerprint()` of a rule, its key, its `reads`, its columns and the order of `from`. It does not change with the rows, nor with a dataset that this one does not read.
- `reads` and `fingerprint` are null while they are not known. A dataset that reads nothing has `reads: []`. A dataset above one that is not known has its `reads` and a null `fingerprint`. A computed dataset that keeps a row which another rule may have made, such as while it waits for a relation that is gone, has them too. One such row can stay for good: an output that a version before 0.24.113 made, whose input the rule can no longer identify, such as a file that the storage lost. Nothing tells which rule made it. Bring the file back, or remove its row from the input, and the next refresh gives the `fingerprint` again.
- `missing` names each dataset of the walk that no refresh recorded, or whose relation is gone.
- `complete` is true only when nothing is `missing` and each dataset of the walk is complete and has a fingerprint. Do not use a `fingerprint` when `complete` is false.

The names are those of `derived_status`, so on Postgres and SQL Server they have their schema, for example `marts.queries`. See [ADR 0065](./docs/adr/0065-the-pipeline-records-what-each-derived-dataset-is-made-from.md).

## Errors

| Error                                       | When                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| ------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `PipelineError`, an `AggregateError`        | `run()` rejects with it after each pass ends, when a copy did not load completely. `errors` holds each failure, `results` holds the committed counts and the failures of each copy, and `cause` is the first failure. See [Run and failures](#run-and-failures).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| `StreamChangeError`, a `TypeError`          | A failure of a copy, in `PipelineError.errors`: the stream of the copy changed a declaration since its checkpoint was saved. The message names the declarations. Reset the copy to keep its rows, or clear it to drop them. See [Shape changes](#shape-changes).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| `TargetOwnedError`, a `TypeError`           | A copy or a clear of a target that a different writer owns. The copy fails and reads nothing, and `pipeline.clear()` rejects. A copy that loaded at the same time as the writer that committed first fails at its first commit, which leaves neither its rows nor its checkpoint. The message names the two writers. Clear the target with the copy that owns it. See [Target ownership](#target-ownership).                                                                                                                                                                                                                                                                                                                                                                                                                        |
| `StoredRowsRefusedError`, a `TypeError`     | A failure of a copy, in `PipelineError.errors`: the stored rows do not fit the new shape of the stream, and the stream does not reload (see [Shape changes](#shape-changes)). `refusal` says whether the rows refuse a new type or a changed nested shape, or break a constraint of the target. The copy keeps its rows and its checkpoint. Clear the copy to load it again, or change the stream so the rows fit.                                                                                                                                                                                                                                                                                                                                                                                                                  |
| `WatchError`, an `AggregateError`           | `watch()` rejects with it when each connection stopped, or the signal aborted, and connections stopped. Each error has the error that stopped its connection as its `cause`. See [Watch for changes](#watch-for-changes).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| `DerivedDatasetError`                       | `run()` rejects with it when the last refresh of one derived dataset failed, or a later run took the dataset and no refresh of it succeeded since, also when copies failed. `clear()` rejects with it when one derived dataset could not remove what it made of the rows that went. `dataset` names the dataset, and `cause` is its own error, such as the error of the store. When copies failed too, the message starts with them, as the message of a `PipelineError` does. When the datasets read each other, as far as elt can tell, `circle` holds their names and the message ends with them: `Derived dataset a failed: no such table: b. The datasets read each other in a circle: a -> b -> a`. A watch does not reject: it yields a `DatasetFailure`. See [When a derived dataset fails](#when-a-derived-dataset-fails). |
| `EscalatedFailure`                          | `run()` and `watch()` reject with it as itself when a side, such as a document parser, escalated a failure. `cause` is the error of the side. No row, dataset or copy records it as failed. See [When a failure escalates](#when-a-failure-escalates).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| `TakenError`                                | The `cause` of a `DerivedDatasetError`, of a composite the `cause` of that of the member: a later run with another definition took the dataset, or one that it reads or can read, so this run writes no more to it. The run whose first refresh of the dataset came later wins. `run()` rejects with it also when a later refresh of the dataset fails for another reason or is skipped, until one succeeds. No status records it, the datasets above it are not refreshed and keep their status, and it is not tried again before the next pass, except while this run could not tell its own definition. To take the dataset back, start this version again.                                                                                                                                                                      |
| `DerivedDatasetsError`, an `AggregateError` | `run()` rejects with it when more than one derived dataset failed in its last refresh, or was taken by a later run with no refresh that succeeded since, also when copies failed. `clear()` rejects with it when more than one could not remove its rows. `errors` holds the `DerivedDatasetError` of each, in the order of the list. When copies failed too, the message starts with them, as for one dataset.                                                                                                                                                                                                                                                                                                                                                                                                                     |
| `StoredFileMissingError`                    | `open(ref)` or `head(ref, length)` of a file storage, for a ref that the storage does not hold. `DocumentText` makes it a rule failure of its row, unless the row has a text that the same parser made. The message is the storage's, for example that you must reload the copy that stored the file. See [Files in the database](#files-in-the-database).                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| `SuppressedError`                           | `run()` or `watch()` rejects with it when the sync history cannot record a failure. Its `error` is the error of the history, and its `suppressed` is the failure. See [Run and failures](#run-and-failures).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| `TypeError`                                 | A declaration that is not valid, found before a read: connection names or copy IDs that repeat, a stream that a connection copies two times, pairs of modes that are not supported, missing keys, cursors or IDs, or a derived dataset name that repeats. Also a copy whose stream changed a declaration (`StreamChangeError`), and a message that breaks the contract of its stream, such as a `StreamStatus` from `extract` or a deletion that the copy refuses: these fail the copy or the stream.                                                                                                                                                                                                                                                                                                                               |

## What the package does not do

- **elt has no full refresh that resumes.** A full refresh has no checkpoints. It commits one time, at the end, and a failure keeps the earlier target. See [Incremental copies and checkpoints](#incremental-copies-and-checkpoints).
- **elt has no query API and no general transform step.** Readers query the stored tables with SQL. The step after a load is a derived dataset: a view, a computed dataset with a rule, or a kind of its own. See [Attachment text](#attachment-text).
- **elt is not compatible with the wire protocol of Airbyte.** It uses the words of the platform of Airbyte, and a protocol in the process. The wire protocol enum of Airbyte does not have `overwrite_dedup`. See [Sync modes](#sync-modes).
- **The pipeline does not reconcile on a schedule, and it does not disable a connection.** A watch loads when a source reports a change, and it loads a stream again after a `system` or a `transient` failure. See [Watch for changes](#watch-for-changes).

## Who uses it

| Consumer                                                                                                    | How                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  | Record                                                                                                                                                                                                        |
| ----------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| The Context Compiler CLI (`apps/cli` of [context-compiler](https://github.com/ezzabuzaid/context-compiler)) | Each connector builds a `Pipeline` that loads into the one Postgres warehouse through `PostgresDestination` (`packages/connectors/connector/src/connector.ts`). The CLI subscribes to `passChannels`, and shows `PassStarted`, `CopyProgress`, `PassFinished` and `PassFailed` with `passStatus` and `passError`, and treats `PassUnrecorded` as the end of its pass (`packages/imports/src/sync.ts`)                                                                                                | context-compiler commit `7fb669b`, which made `apps/cli`; the elt packages come from a checkout beside it ([context-compiler README](https://github.com/ezzabuzaid/context-compiler#sibling-checkout-of-elt)) |
| ipay (context-compiler `apps/ipay`)                                                                         | `Pipeline`, `Connection` and `Copy` over its own `Source`, `ImportsSource`, which diffs snapshots with `diffSnapshot`, and three `Rule` subclasses in `ComputedDataset`s of elt-sqlite                                                                                                                                                                                                                                                                                                               | context-compiler commit `e30e754`                                                                                                                                                                             |
| websets (context-compiler `apps/websets`)                                                                   | `Pipeline` over its own `Source`, `DefinitionsSource`, and the `Rule` subclasses `Evaluation` and `FieldValue`                                                                                                                                                                                                                                                                                                                                                                                       | context-compiler commit `e9350c6`                                                                                                                                                                             |
| startup-credits (context-compiler `apps/startup-credits`)                                                   | `Pipeline`, and the `Rule` subclasses `PageKinds` and `ProgramOffers`                                                                                                                                                                                                                                                                                                                                                                                                                                | context-compiler commit `a30ea48`                                                                                                                                                                             |
| what-is-going-on (context-compiler `apps/what-is-going-on`)                                                 | `Pipeline`, and `Reports`, a kind of derived dataset that extends `DerivedDataset`                                                                                                                                                                                                                                                                                                                                                                                                                   | #3205                                                                                                                                                                                                         |
| [`@eltjs/vectorizer`](../vectorizer/README.md)                                                              | `Vectorizer` extends `CompositeDataset`, and `KeywordIndex` extends `DerivedDataset`, for SQLite, Postgres and SQL Server                                                                                                                                                                                                                                                                                                                                                                            | commit 86b42be2, [ADR 0034](./docs/adr/0034-a-composite-dataset-refreshes-its-members-in-order-as-one-dataset.md)                                                                                             |
| datahub (`packages/semantic-layer/elt`)                                                                     | `Pipeline` from npm (`@eltjs/elt` `^0.24.8`), with the SQL Server destination: the host applies its `warehouse` declaration before the first pass and admits passes through `SemaphoreSlim(4)` (datahub e40e4377)                                                                                                                                                                                                                                                                                    | #4348, #4738                                                                                                                                                                                                  |
| `@capricious/datasets` (capricious `packages/datasets`)                                                     | `LinkedGroups` extends `CompositeDataset`, over a `ComputedDataset` with a `UniformTableRule` (`src/batteries/linked-groups/`), and `Sample` too, over one with a `RowRule` (`src/batteries/sample/`). `DatasetBuilder` is no part of a pipeline: it reads views of elt-sqlite and writes a release from them (`src/dataset-builder.ts`). Its command `capricious-datasets build` runs a `Pipeline` over the connections and the derived datasets that a project declares (`src/command/refresh.ts`) | capricious commit `5b4d412` (#10134)                                                                                                                                                                          |
| agent-backlog, its search (`packages/search`)                                                               | `BacklogSearch` builds a `Pipeline` over an `IterableSource` whose `items` stream gives `changes`, with a `Vectorizer` in `derived` (`src/backlog-search.ts`)                                                                                                                                                                                                                                                                                                                                        | agent-backlog commit `3c5e6be` (#7994), which gave the pipeline its `admission`                                                                                                                               |
| agent-backlog, its coding agent sessions (`packages/coding-agent-sessions`)                                 | `CodingAgentSessionsSource` extends `Source`, and copies the sessions, the steps and the tool calls of a trajectory store (`src/coding-agent-sessions-source.ts`)                                                                                                                                                                                                                                                                                                                                    | agent-backlog commit `765e15c` (#9067)                                                                                                                                                                        |
| agent-backlog, its evaluation datasets (`apps/eval/dataset-builder`)                                        | `Connection` and `Copy` over a `SQLiteSource` and the sessions source, and `View`s and `ComputedDataset`s with a `RowRule` (`src/gold/duplicate-judge/tickets.ts`) and a `UniformTableRule` (`src/silver/backlog-searches.ts`)                                                                                                                                                                                                                                                                       | agent-backlog commits `c9a0b6a` (#9779), its first `RowRule`s, and `060a420`, which added the one in `tickets.ts`. The command of `@capricious/datasets` makes its `Pipeline` since `139fd04`                 |
| google-tasks (agent-plugin `apps/personal/cli/google-tasks`)                                                | `TaskSearch` builds a `Pipeline` over an `IterableSource` whose `tasks` stream gives a `snapshot`, with a `Vectorizer` in `derived` (`packages/google-tasks-cache/src/search/task-search.ts`)                                                                                                                                                                                                                                                                                                        | agent-plugin commit `90b4253` (#6873), which brought google-tasks into that repository                                                                                                                        |
| memory-curator (agent-plugin `apps/personal/skills/memory-curator`)                                         | `MemoryIndex` builds a `Pipeline` over an `IterableSource` whose `memories` stream gives a `snapshot`, with a `Vectorizer` in `derived` (`packages/memory-recall/src/memory-index.ts`)                                                                                                                                                                                                                                                                                                               | agent-plugin commit `97c17ed` (#7497), which replaced its hand-written retriever                                                                                                                              |
| agent-backlog, its search evaluation (`apps/eval/search`)                                                   | `CollectionIndexes` builds a `Pipeline` over an `IterableSource` whose `documents` stream gives a `snapshot`, with a `Vectorizer` in `derived` (`src/indexing/collection-index.ts`)                                                                                                                                                                                                                                                                                                                  | agent-backlog commit `8eee3fe` (#8172), which replaced its promptfoo eval                                                                                                                                     |
| april (`packages/bridge`)                                                                                   | `TaskSearch` builds a `Pipeline` over an `IterableSource` whose `tasks` stream gives a `snapshot`, with a `Vectorizer` in `derived` (`src/task-search.ts`). It uses an older version from npm (`@eltjs/elt` `^0.13.39`), and gives its pipeline no `admission`                                                                                                                                                                                                                                       | april commit `69e0be6` (#5407)                                                                                                                                                                                |

## The same concepts in other systems

| Here                       | Elsewhere                                                                                                |
| -------------------------- | -------------------------------------------------------------------------------------------------------- |
| Connection                 | A connection of Airbyte                                                                                  |
| Checkpoint                 | A state message of Airbyte, which is a commit point                                                      |
| Reset that keeps the rows  | A refresh of Airbyte that keeps records                                                                  |
| Clear                      | The Clear of Airbyte                                                                                     |
| Failure type               | The `failure_type` of Airbyte                                                                            |
| Current as of              | A Debezium heartbeat, or a Beam watermark                                                                |
| Derived dataset            | Derived data (Kleppmann); a derivation (Estuary Flow); an asset (Dagster)                                |
| View and computed dataset  | A dbt model that is materialized as a view, or as a table                                                |
| Computed dataset with rule | A pgai vectorizer, which keeps an embedding of each row in step with the row                             |
| Rule identity              | The model of a pgai vectorizer: when it changes, pgai embeds the rows again                              |
| Output address             | The key of LlamaIndex's `IngestionCache`: the hash of a transformation's input and of the transformation |
| Rule failure               | A row of `ai.vectorizer_errors` in pgai                                                                  |
| Escalated failure          | The `Escalate` directive of Akka; an `UnexpectedError` of a Temporal worker, which ends the worker       |
| One refresh in the queue   | A build watcher, which keeps one rebuild in its queue while a rebuild runs                               |
| Admission                  | `MAX_SYNC_WORKERS` of Airbyte; the `QueuedRunCoordinator` of Dagster                                     |

Airbyte has no step after a load. elt has one, because its hosts have no orchestrator.

## API

The public types of `src/index.ts`. Each `abstract` member is one that a subclass gives. The types of a destination's own work, at the end, are for the authors of a destination.

```ts
// @eltjs/elt

// The pipeline
type PipelineClock = Clock & { readonly Date: { now(): number } }; // Clock of @zukhruf/async; a host gives globalThis

class Pipeline<Target extends DestinationTarget> {
  constructor(options: {
    connections: readonly Connection<Target>[];
    history: SyncHistory<NoInfer<Target>>;
    derived?: readonly DeclaredDataset<NoInfer<Target>>[];
    clock: PipelineClock;
    admission: SemaphoreSlim; // of @zukhruf/async: each pass holds one permit
  });
  readonly connections: readonly Connection<Target>[];
  readonly history: SyncHistory<Target>;
  readonly derived: readonly DerivedDataset<Target>[]; // the members of each composite in its place
  run(options?: {
    readonly signal?: AbortSignal;
  }): Promise<CopyResult<Target>[]>;
  watch(options: { signal: AbortSignal }): AsyncGenerator<WatchEvent<Target>>;
  reset(steps?: readonly Copy<Target>[]): Promise<void>; // keeps the rows, and forgets the checkpoints
  clear(steps?: readonly Copy<Target>[]): Promise<void>; // empties the targets too
}
type Pass<Target> = {
  readonly kind: 'pass';
  readonly connection: Connection<Target>;
  readonly outcomes: readonly CopyOutcome<Target>[];
};
type WatchEvent<Target> = Pass<Target> | DatasetFailure;
class PipelineError<Target> extends AggregateError {
  readonly results: readonly CopyOutcome<Target>[];
}
class WatchError extends AggregateError {}

class Connection<Target extends DestinationTarget> {
  constructor(options: {
    name: string;
    source: Source;
    destination: Destinations<Target>[Engine];
    steps: readonly Copy<NoInfer<Target>>[];
  });
  readonly steps: readonly Copy<Target>[];
  readonly streams: readonly string[]; // the name of each stream that it copies
  configure(catalog: Catalog): {
    readonly configured: readonly ConfiguredCopy<Target>[];
    readonly unconfigured: readonly Unconfigured<Target>[];
  }; // at the start of each run and watch
}

class Copy<Target extends DestinationTarget> {
  constructor(
    from: Pick<Stream, 'name'>, // a Stream of the source, or { name }
    to: Target,
    modes?: CopyModes & { readonly id?: string },
  );
  readonly from: Pick<Stream, 'name'>; // only the name
  readonly to: Target;
  readonly modes: CopyModes;
  readonly id?: string;
}
type CopyModes = {
  readonly syncMode: SyncMode;
  readonly destinationSyncMode: DestinationSyncMode;
  readonly cursorField?: string;
  readonly primaryKey?: readonly string[];
  readonly dedupPolicy?: DedupPolicy;
};
type ConnectionCopy<Target> = {
  readonly connection: Connection<Target>;
  readonly copy: Copy<Target>;
};
type ConfiguredCopy<Target> = ConnectionCopy<Target> & {
  readonly configuration: CopyConfiguration;
};
type WriteCount = { readonly count: number; readonly deleted: number };
type CopyResult<Target> = WriteCount & { readonly copy: Copy<Target> };
type CopyOutcome<Target> = CopyResult<Target> & {
  readonly failures: readonly LoadFailure[];
  readonly cancelled: boolean;
};
type LoadFailure = {
  readonly partition: Partition | null;
  readonly error: unknown;
  readonly failureType: FailureType;
};
type SyncMode = 'full_refresh' | 'incremental';
type DestinationSyncMode =
  'append' | 'overwrite' | 'append_dedup' | 'overwrite_dedup';
type DedupPolicy = 'cursor_newer' | 'replace';
class CopyConfiguration {
  constructor(from: Stream, modes: CopyModes, fileReads?: readonly FileRead[]);
  readonly stream: Stream;
  readonly fileReads: readonly FileRead[];
  readonly syncMode: SyncMode;
  readonly destinationSyncMode: DestinationSyncMode;
  readonly cursorField?: string;
  readonly primaryKey?: readonly string[];
  readonly dedupPolicy?: DedupPolicy;
}
// Deduplication: the type of the key and the cursor of a deduplicating copy.

// Pass channels (node:diagnostics_channel)
const passChannels: {
  start;
  progress;
  finish;
  unrecorded;
  failure;
  upstream;
  refreshFailure;
}; // elt:pass.start, elt:copy.progress, elt:pass.finish, elt:pass.unrecorded, elt:pass.failure, elt:stream.upstream, elt:refresh.failure
class PassStarted {
  readonly connection: Connection<DestinationTarget>;
}
class CopyProgress {
  readonly connection: Connection<DestinationTarget>;
  readonly copy: Copy<DestinationTarget>;
  readonly status: 'running' | 'complete' | 'incomplete';
  readonly emitted: WriteCount;
  readonly committed: WriteCount;
}
class PassFinished {
  readonly connection: Connection<DestinationTarget>;
  readonly outcomes: readonly CopyOutcome<DestinationTarget>[];
}
class PassUnrecorded {
  readonly connection: Connection<DestinationTarget>;
  readonly end: UnrecordedEnd;
}
type UnrecordedEnd =
  | { kind: 'unread'; error: unknown; failureType: FailureType }
  | {
      kind: 'read';
      outcomes: readonly CopyOutcome<DestinationTarget>[];
      error: unknown;
      failureType: FailureType;
    }
  | { kind: 'broken'; error: unknown };
class PassFailed {
  readonly connection: Connection<DestinationTarget>;
  readonly error: unknown;
  readonly failureType: FailureType;
}
class UpstreamChanged {
  readonly connection: Connection<DestinationTarget>;
  readonly upstreams: ReadonlyMap<string, Upstream>; // by the name of the stream
}
class RefreshFailed {
  readonly dataset: string;
  readonly error: unknown;
  readonly failureType: FailureType;
}

// Sources and streams
type UpstreamWriter = { readonly id: string; readonly name: string }; // the app
type Upstream =
  | { readonly kind: 'live' }
  | { readonly kind: 'periodic'; readonly at: Date }
  | {
      readonly kind: 'stopped';
      readonly at: Date;
      readonly writer: UpstreamWriter;
    };
abstract class Source<Context extends AsyncDisposable = AsyncDisposable> {
  abstract readonly identity: string;
  protected abstract readonly catalog: Catalog;
  protected readonly concurrency: number; // 1 unless set
  protected readonly configErrors: readonly (abstract new (
    ...args: never[]
  ) => Error)[];
  discover(options: { readonly signal: AbortSignal }): Promise<Catalog>;
  validate(configuration: CopyConfiguration): void;
  partitionsOf(configuration: CopyConfiguration): readonly ListedPartition[]; // of a partitioned stream
  read(
    catalog: readonly CopyConfiguration[],
    resumed: ReadonlyMap<string, readonly ResumedPartition[]>, // by the name of the stream
    options: SourceReadOptions,
  ): AsyncGenerator<ReadMessage>;
  failureType(error: unknown): FailureType;
  abstract coverage(stream: Stream): ExtractionCoverage;
  abstract upstream(stream: Stream): Promise<Upstream>;
  abstract changeSignals(
    streams: readonly Stream[],
    clock: PipelineClock,
  ): Iterable<ChangeSignal>;
  protected abstract open(
    streams: readonly Stream[],
    signal: AbortSignal | undefined,
    states: ReadStates,
    clock: PipelineClock,
  ): Promise<Context>;
  protected partitions(stream: Stream): readonly Partition[];
  protected validateExtraction(configuration: CopyConfiguration): void;
  protected abstract extract(
    configuration: CopyConfiguration,
    state: unknown,
    partition: Partition | null,
    context: Context,
    signal: AbortSignal | undefined,
    states: PartitionStates,
  ): AsyncIterable<SourceMessage>;
}
type ListedPartition = {
  readonly scope: string; // the key of the partition as JSON text, or '0' for a stream with no partitions
  readonly partition: Partition | null;
};
type ResumedPartition = ListedPartition & {
  readonly state: unknown; // null for none
  readonly states: PartitionStates;
};
type ReadStates = {
  get(stream: string): unknown;
  partitions(
    stream: string,
  ): readonly { readonly partition: Partition; readonly state: unknown }[];
};
type SourceReadOptions = {
  readonly signal?: AbortSignal | undefined;
  readonly clock: PipelineClock;
};
type KeyValue = string | number | boolean;
type JsonValue =
  | string
  | number
  | boolean
  | null
  | readonly JsonValue[]
  | { readonly [field: string]: JsonValue };
type RecordMessage = {
  readonly stream: string;
  readonly data: unknown;
  readonly file?: string | null;
};
type DeleteMessage = {
  readonly type: 'DELETE';
  readonly stream: string;
  readonly key: Readonly<Record<string, KeyValue>>;
  readonly cursor?: string | number; // only for a cursor_newer copy
};
type ResetMessage = { readonly type: 'RESET'; readonly stream: string };
type StateMessage = {
  readonly type: 'STATE';
  readonly stream: string;
  readonly state: unknown;
};
type SourceMessage =
  RecordMessage | StateMessage | DeleteMessage | ResetMessage;
type ReadMessage =
  | RecordMessage
  | (StateMessage & { readonly scope: string })
  | DeleteMessage
  | (ResetMessage & { readonly partition: Partition | null })
  | StreamStatus;
class StreamStatus {
  readonly stream: string;
  readonly status: 'STARTED' | 'FAILED' | 'ENDED';
  readonly partition: Partition | null;
  readonly error: unknown;
}
type ExtractionCoverage = {
  readonly description: string;
  readonly selection: { readonly [field: string]: JsonValue };
};
type FailureType = 'config' | 'system' | 'transient';
function fileSystemFailureType(error: unknown): FailureType | undefined; // config for EACCES, EPERM and EROFS
type ChangeSignal = {
  readonly gauge: Gauge; // Gauge and Check of @zukhruf/async
  readonly streams: readonly Stream[];
  readonly interval: number;
  readonly timeout: number;
};
// Of @zukhruf/async, as Value is: reads undefined while its target is unavailable
abstract class TargetGauge<V extends Exclude<Value, undefined>> extends Gauge<
  V | undefined
> {
  protected abstract readTarget(check: Check): Promise<V>;
  protected abstract unavailable(error: unknown): boolean;
}

class Catalog {
  constructor(streams: Iterable<Stream>);
  readonly streams: readonly Stream[];
  get(name: string): Stream;
  select(streams: Iterable<Stream>): Catalog;
}
class Stream {
  constructor(declaration: {
    name: string;
    jsonSchema: StreamSchema;
    primaryKey?: readonly string[];
    supportedSyncModes: readonly SyncMode[];
    supportsFileTransfer?: true;
    sourceDefinedCursor?: true;
    defaultCursorField?: readonly [string];
    emitsDeletes?: true;
    partitionKey?: readonly string[];
    expiresBy?: string;
    listsEveryRow?: true; // every read lists every row (of each partition): needs emitsDeletes, refuses expiresBy
  });
  get file(): FileReference;
}
type Partition = Readonly<Record<string, KeyValue>>;
function readPartitions(stream: Stream, value: unknown): Partition[];

// Schemas and records
type StreamSchema = {
  readonly type: 'object';
  readonly description?: string;
  readonly properties?: Properties;
  readonly required?: readonly string[];
};
type Properties = Readonly<Record<string, FieldSchema>>;
type FieldSchema =
  | ScalarFieldSchema
  | ListFieldSchema
  | StructFieldSchema
  | OpenObjectFieldSchema;
// Each type below may also be a list of that one type, with 'null' beside it when
// the value may be null. Each kind refuses the keywords of the other kinds.
type ScalarFieldSchema = ScalarSchema & {
  readonly type: 'string' | 'integer' | 'number' | 'boolean';
};
type ListFieldSchema = {
  readonly type: 'array';
  readonly description?: string;
  readonly items: FieldSchema;
};
type StructFieldSchema = {
  readonly type: 'object';
  readonly description?: string;
  readonly properties: Readonly<Record<string, FieldSchema>>;
  readonly required: readonly string[]; // names each property
};
type OpenObjectFieldSchema = {
  readonly type: 'object';
  readonly description?: string;
};
type ScalarSchema = {
  readonly description?: string;
  readonly format?:
    | 'date-time'
    | 'date'
    | 'date-time-local'
    | 'time-local'
    | 'int64'
    | 'decimal';
  readonly precision?: number;
  readonly scale?: number;
  readonly contentEncoding?: 'base64';
  readonly minimum?: number;
  readonly maximum?: number;
  readonly minLength?: number;
  readonly enum?: readonly (string | number)[];
};
// SchemaRecord<P>: the type of a record of the properties P.
type RecordDraft<P extends Properties> = { readonly [K in keyof P]: unknown };
function validateRecords<P extends Properties>(
  stream: {
    readonly name: string;
    readonly jsonSchema: { readonly properties?: P };
  },
  records: unknown,
  source: string,
): SchemaRecord<P>[];
// DeclaredFormat, declaredFormat(schema), Int64Format and LocalTimestampFormat: the string formats.
function isTimestamp(value: unknown): value is string;
function isCalendarDate(value: unknown): value is string;

// Snapshot streams
function diffSnapshot<Data extends Record<string, unknown>>(
  configuration: CopyConfiguration,
  records: AsyncIterable<Data> | Iterable<Data>,
  states: PartitionStates,
  options: SnapshotDiffOptions & {
    readonly rereads?: (record: Data) => boolean;
  },
): AsyncGenerator<RecordMessage | DeleteMessage | StateMessage>;
function resumeGroupedSnapshot(
  configuration: CopyConfiguration,
  states: PartitionStates,
): Promise<ResumedGroupedSnapshot>; // its index, a GroupedSnapshotIndex of @zukhruf/snapshot-differential, with the map states it was resumed from; the index is filled from the map states, or kept from the last pass of a pipeline (ADR 0049); empty in a full refresh
function diffGroupedSnapshot<Data extends Record<string, unknown>>(
  configuration: CopyConfiguration,
  groups:
    | AsyncIterable<SnapshotGroup<Data> | KeptGroup | FailedGroup>
    | Iterable<SnapshotGroup<Data> | KeptGroup | FailedGroup>,
  snapshot: ResumedGroupedSnapshot,
  options: SnapshotDiffOptions,
): AsyncGenerator<RecordMessage | DeleteMessage | StateMessage>;
// Each StateMessage carries state.from, the last carries state.to, and with no
// state each carries null; its changes are in the map states.
type SnapshotDiffOptions = {
  readonly policy?: DeletionPolicy; // of @zukhruf/snapshot-differential; none for a listsEveryRow stream
  readonly continues?: boolean; // one part of a scan, one STATE; left out: a whole scan, a STATE every 10,000 changes
  readonly state?: { readonly from: unknown; readonly to: unknown }; // the source's state: the committed one, and the one after the scan
  readonly signal: AbortSignal | undefined;
};
// KeptGroup: { key, kept: true }, and FailedGroup: { key, failed: true },
// of @zukhruf/snapshot-differential.

// The rows that a host holds
class IterableSource<
  const Schemas extends Readonly<Record<string, StreamSchema>>,
> extends Source {
  constructor(options: {
    readonly identity: string;
    readonly streams: {
      readonly [Name in keyof Schemas]: IterableStreamDeclaration<
        Schemas[Name]
      >;
    };
    readonly configErrors?: readonly (abstract new (
      ...args: never[]
    ) => Error)[];
  });
  readonly streams: { readonly [Name in keyof Schemas]: Stream };
  changed(stream: Stream): void;
}
type IterableStreamDeclaration<Schema> =
  SnapshotStreamDeclaration<Schema> | ChangesStreamDeclaration<Schema>;
// SnapshotStreamDeclaration<Schema>: description, jsonSchema, primaryKey, snapshot,
//   deletions?, rowVersion?, upstream? and changeSignal?.
// ChangesStreamDeclaration<Schema>: description, jsonSchema, primaryKey, changes,
//   cursorField, ordered?, upstream? and changeSignal?.
// IterableRow<Schema>: a row of the schema, with the required fields, and the others optional.
type IterableReadContext = { readonly signal: AbortSignal };
type IterableVersion = string | number;
type IterableChangesContext<Version extends IterableVersion = IterableVersion> =
  IterableReadContext & {
    readonly since: Version | null;
  };
type IterableTombstone<Version extends IterableVersion = IterableVersion> = {
  readonly deleted: Readonly<Record<string, KeyValue>>;
  readonly version: Version;
};
type IterableChangeSignal = {
  readonly gauge: (clock: PipelineClock) => Gauge;
  readonly interval: number;
  readonly timeout: number;
};

// Destinations
abstract class Destination<Target extends DestinationTarget, E extends Engine> {
  abstract readonly supportedDestinationSyncModes: readonly DestinationSyncMode[];
  abstract location(target: Target): string;
  validate(configuration: CopyConfiguration, target: Target): void;
  protected validateConfiguration(
    configuration: CopyConfiguration,
    target: Target,
  ): void;
  abstract createWriter(
    configuration: CopyConfiguration,
    target: Target,
  ): Writer<E>;
  abstract load(options: {
    clock: PipelineClock;
    connection: string;
    signal: AbortSignal;
  }): Promise<Load<Target, E>>;
  abstract checkpoints(options: {
    clock: PipelineClock;
  }): Promise<AsyncDisposable & { readonly store: CheckpointStore<E> }>;
  resetCheckpoints(options: {
    group: string;
    stream: string;
    clock: PipelineClock;
  }): Promise<void>;
  abstract failureType(error: unknown): FailureType;
  clear(
    configuration: CopyConfiguration,
    target: Target,
    clearing: Clearing<E>,
    committed?: (values: FieldValues) => Promise<void>,
  ): Promise<void>;
}
abstract class Target {
  constructor(fileReads?: readonly FileRead[]);
  readonly fileReads: readonly FileRead[];
}
// The destination of each engine; a Connection holds one of them.
type Destinations<Target extends DestinationTarget> = {
  readonly [E in Engine]: Destination<Target, E>;
};
type Load<
  Target extends DestinationTarget,
  E extends Engine,
> = AsyncDisposable & {
  readonly checkpoints: CheckpointStore<E>;
  prepare(
    configuration: CopyConfiguration,
    target: Target,
    binding: { readonly writer: string; readonly reloading: boolean },
  ): Promise<Stage<E>>;
};
type Stage<E extends Engine> = AsyncDisposable & {
  readonly fresh: boolean;
  readonly reloading: boolean;
  complete(
    checkpoint?: (write: Write<E> | undefined) => Promise<void>,
  ): Promise<void>;
  values: FieldValues;
  apply(operation: WriteOperation): Promise<void>;
  commit(
    checkpoint?: (write: Write<E> | undefined) => Promise<void>,
  ): Promise<void>;
  discard(): Promise<void>;
};
type WriteOperation =
  | { readonly type: 'RECORD'; readonly data: unknown }
  | {
      readonly type: 'DELETE';
      readonly key: Readonly<Record<string, KeyValue>>;
      readonly cursor?: string | number;
    }
  | { readonly type: 'RESET'; readonly partition: Partition | null };
type DeleteOperation = Extract<WriteOperation, { readonly type: 'DELETE' }>;
type FieldValues = (field: string) => AsyncIterable<unknown>;
type Clearing<E extends Engine> = {
  readonly writer: string;
  readonly clock: PipelineClock;
  readonly connection: string;
  // Resets the checkpoint of the copy in the transaction that write gets; the
  // clear empties the target in write (ADR 0054).
  readonly reset: (write: Write<E>) => Promise<void>;
};
abstract class Writer<E extends Engine> {
  constructor(stream: Stream);
  readonly stream: Stream;
  abstract clear(
    clearing: Clearing<E>,
    committed?: (values: FieldValues) => Promise<void>,
  ): Promise<void>;
}
class TargetOwnedError extends TypeError {}
class StreamChangeError extends TypeError {}
class StoredRowsRefusedError extends TypeError {
  constructor(
    table: string,
    stream: string,
    refusal: 'type' | 'conflict',
    cause: unknown,
  );
  readonly refusal: 'type' | 'conflict';
}

// Checkpoints (ConsumerGroup, CheckpointStore and Format are of
// @zukhruf/checkpoint)
type CopyPosition = {
  readonly state: Json;
  readonly reloading: boolean;
  readonly declarations: Json;
};
type PartitionStates = Pick<PartitionContext<unknown, Engine>, 'state'>; // Engine of @zukhruf/checkpoint
function lossless(value: unknown): value is Json;
function wellFormed(value: unknown, path: string): void;

// The sync history
abstract class SyncHistory<Target extends DestinationTarget> {
  validate(connection: Connection<Target>): void;
  abstract install(
    connections: readonly Connection<Target>[],
    at: Date,
    stop: HistoryStop,
  ): Promise<void>;
  abstract begin(
    connection: Connection<Target>,
    copies: readonly DeclaredCopy<Target>[],
    at: Date,
    stop: HistoryStop,
  ): Promise<RecordedPass<Target>>;
  checked(
    connection: Connection<Target>,
    at: Date,
    current: (at: Date) => Promise<readonly StreamCheck[]>,
    stop: HistoryStop,
  ): Promise<void>;
  protected abstract recordChecks(
    connection: Connection<Target>,
    checks: readonly StreamCheck[],
    stop: HistoryStop,
  ): Promise<void>;
  abstract failureType(error: unknown): FailureType;
}
type HistoryStop = {
  readonly signal: AbortSignal | undefined;
  readonly clock: PipelineClock;
};
type DeclaredCopy<Target> =
  | { readonly copy: Copy<Target>; readonly coverage: ExtractionCoverage }
  | { readonly copy: Copy<Target> }; // its stream was never described
type RecordedPass<Target> = AsyncDisposable & {
  finish(
    outcomes: readonly CopyOutcome<Target>[],
    upstreams: ReadonlyMap<string, Upstream>,
    at: Date,
  ): Promise<void>;
  fail(error: unknown, failureType: FailureType, at: Date): Promise<void>;
};
type StreamCheck = {
  readonly stream: string;
  readonly at: Date;
  readonly upstream: Upstream;
};
type RecordedUpstream = {
  readonly stream: string;
  readonly current_as_of: string | null;
  readonly upstream: Upstream['kind'];
  readonly writer_id: string | null;
  readonly writer_name: string | null;
};
function checkedUpstream(check: StreamCheck): RecordedUpstream;
function passUpstreams(
  outcomes: readonly CopyOutcome<DestinationTarget>[],
  upstreams: ReadonlyMap<string, Upstream>,
  startedAt: Date,
): RecordedUpstream[];
type SyncStatus = 'succeeded' | 'partial' | 'failed' | 'cancelled';
function copyStatus(outcome: CopyOutcome<DestinationTarget>): SyncStatus;
function passStatus(
  outcomes: readonly CopyOutcome<DestinationTarget>[],
): SyncStatus;
function passFailureType(
  outcomes: readonly CopyOutcome<DestinationTarget>[],
): FailureType | null;
function passError(
  outcomes: readonly CopyOutcome<DestinationTarget>[],
): string | null;
function recordedFailure(failure: LoadFailure): {
  partition;
  error: string;
  failure_type: FailureType;
  stacktrace: string;
};
function errorMessage(error: unknown): string;
// syncHistoryRelations: the descriptions of sync_attempts, extraction_coverage,
//   sync_status, stream_status and derived_status.
// derivedLineageRelation: the description of derived_lineage, which a database publishes and a
//   SQLite file does not.
type PassState = SyncStatus | 'running';
// PassStatus: state, startedAt, completedAt, lastSucceededAt, currentAsOf, error and failureType.
// StreamPassStatus: connection, stream, state, lastCompletedAt, lastSucceededAt, error and currency,
//   a Currency, or null until the stream loaded once.
type Currency =
  | { readonly kind: 'live' | 'periodic'; readonly asOf: string }
  | {
      readonly kind: 'stopped';
      readonly asOf: string;
      readonly writer: UpstreamWriter;
    };
// SyncStatusRow and StreamStatusRow: a row of sync_status and of stream_status.
function combinedPass(
  passes: readonly [PassStatus, ...PassStatus[]],
): PassStatus;
function recordedPassStatus(row: SyncStatusRow): PassStatus;
function recordedStreamStatus(row: StreamStatusRow): StreamPassStatus;

// DerivedDatasetStatus: dataset, kind, state, complete, asOf and error; for kind
//   'computed' also rule, and the DerivedCounts once a refresh counted; for state
//   'skipped' also skippedBy.
// DerivedStatusRow: a row of derived_status, and whether its relation exists.
type DerivedStatuses = {
  readonly complete: boolean; // there is a dataset, and each one is complete
  readonly datasets: readonly DerivedDatasetStatus[];
};
function recordedDerivedStatuses(
  rows: readonly DerivedStatusRow[],
): DerivedStatuses;
type TracedDerivedStatuses = {
  readonly complete: boolean;
  readonly datasets: readonly (DerivedDatasetStatus & DerivedLineage)[];
  readonly missing: readonly string[];
};
function tracedDerivedStatuses(
  rows: readonly {
    readonly dataset: string;
    readonly status: DerivedStatusRow | null;
    readonly lineage: DerivedLineage;
  }[],
  names: readonly string[],
  key: (name: string) => string,
): TracedDerivedStatuses;

// Files
class FileReference {
  readonly stream: Stream;
  store(storage: FileStorage): FileReference;
  accepting(parser: DocumentParser): FileReference;
}
class FileRead {
  constructor(name: string, file: FileReference, parser?: DocumentParser);
  accepts(fileName: string): boolean;
}
class FileContent {
  constructor(path: string);
  readonly path: string;
  chunks(size: number): AsyncGenerator<Uint8Array>;
}
function fileExtension(name: string): string;
abstract class FileStorage implements AsyncDisposable {
  abstract readonly identity: string;
  abstract readonly reference: string;
  abstract save(
    scope: string,
    content: FileContent,
    signal: AbortSignal,
  ): Promise<string>;
  abstract flush(scope: string): Promise<void>;
  abstract retain(
    scope: string,
    references: ReadonlySet<string>,
    signal: AbortSignal | undefined,
  ): Promise<void>;
  abstract open(
    ref: string,
    signal?: AbortSignal,
  ): Promise<{ readonly path: string } & AsyncDisposable>;
  abstract head(
    ref: string,
    length: number,
    signal?: AbortSignal,
  ): Promise<Uint8Array>;
  abstract failureType(error: unknown): FailureType;
  abstract [Symbol.asyncDispose](): Promise<void>;
}
class StoredFileMissingError extends Error {}
class LocalFiles extends FileStorage {
  constructor(options: { directory: string });
  readonly directory: string;
}
abstract class DatabaseFiles<
  Connection extends AsyncDisposable | Disposable,
> extends FileStorage {
  constructor(table: string);
  protected abstract connect(signal: AbortSignal): Promise<Connection>; // and insert, write, rename, remove, names and read
}
abstract class DocumentParser {
  constructor(identity: string);
  readonly identity: string;
  abstract parse(path: string, signal?: AbortSignal): Promise<string | null>;
  accepts(fileName: string): boolean;
  identityFor(file: DocumentFile): Promise<string | null>;
}
class TextDocumentParser extends DocumentParser {
  constructor();
}
type DocumentFile = {
  readonly name: string;
  head(length: number): Promise<Uint8Array>;
};

// Derived datasets
abstract class DerivedDataset<Target extends DestinationTarget> {
  abstract readonly name: string;
  abstract readonly relations: readonly string[];
  abstract readonly into: DerivedDestination<Target>;
  abstract definition(): Promise<string>;
  validate(options: {
    readonly copies: readonly ConnectionCopy<Target>[];
    readonly configured: readonly ConfiguredCopy<Target>[];
  }): void;
  abstract reads(options: {
    readonly among: readonly DerivedDataset<Target>[];
    readonly signal?: AbortSignal;
  }): Promise<Reads<Target>>;
  abstract refresh(options: {
    readonly copies: readonly ConnectionCopy<Target>[];
    readonly clock: PipelineClock;
    readonly earlier: readonly DerivedDataset<Target>[];
    readonly signal?: AbortSignal;
    readonly trigger: RefreshTrigger;
  }): Promise<void>;
  abstract skip(options: {
    readonly by: string;
    readonly claim: Claim;
    readonly clock: PipelineClock;
    readonly signal?: AbortSignal;
  }): Promise<void>;
  abstract failureType(error: unknown): FailureType;
}
abstract class CompositeDataset<Target extends DestinationTarget> {
  abstract readonly name: string;
  abstract readonly members: readonly [
    DerivedDataset<Target>,
    ...DerivedDataset<Target>[],
  ];
  validate(options: {
    readonly copies: readonly ConnectionCopy<Target>[];
    readonly configured: readonly ConfiguredCopy<Target>[];
  }): void;
}
type DeclaredDataset<Target> =
  DerivedDataset<Target> | CompositeDataset<Target>;
type Reads<Target> =
  | {
      readonly kind: 'known';
      readonly datasets: readonly DerivedDataset<Target>[];
      readonly names: readonly string[] | null;
    }
  | {
      readonly kind: 'missing';
      readonly maker: DerivedDataset<Target> | undefined;
    }
  | { readonly kind: 'unknown' };
function knownReads<Target, Into>(options: {
  readonly into: Into;
  readonly inputs: readonly {
    readonly into: Into;
    readonly relations: readonly string[];
  }[];
  readonly tables?: readonly string[];
  readonly among: readonly DerivedDataset<Target>[];
  readonly sameStore: (
    destination: Destinations<Target>[Engine],
    into: Into,
  ) => boolean;
  readonly key: (name: string) => string;
}): Reads<Target>;
type DerivedDestination<Target> = Destinations<Target>[Engine] & {
  lineage(): LineageStore;
};
type DerivedLineage =
  | { readonly reads: readonly string[]; readonly fingerprint: string | null }
  | { readonly reads: null; readonly fingerprint: null };
// Which definition last took a dataset to make it, by its SHA-256, and the id of that claim.
type Taken = { readonly definition: string | null; readonly claim: string };
type RecordedLineage = DerivedLineage & {
  readonly dataset: string;
  readonly relations: readonly string[];
  // null while no refresh took the dataset since the store has the columns of it.
  readonly taken: Taken | null;
};
// One that only derived_status knows has no lineage, and relations is null while
// the store cannot tell what it makes.
type LineageRow =
  | RecordedLineage
  | {
      readonly dataset: string;
      readonly relations: readonly string[] | null;
      readonly reads: null;
      readonly fingerprint: null;
      readonly taken: null;
    };
// The derived_lineage of one store, which a destination package implements.
abstract class LineageStore {
  // Rejects with SchemaDriftError while the store does not hold the warehouse declaration.
  abstract open(signal: AbortSignal | undefined): Promise<OpenLineage>;
  abstract key(name: string): string;
}
// The refreshes that follow each other share one, and the pipeline disposes it.
interface OpenLineage extends AsyncDisposable {
  // The rows as the store has them now.
  read(signal: AbortSignal | undefined): Promise<LineageRow[]>;
  // In one transaction, which no other change can enter.
  change(
    next: (rows: readonly LineageRow[]) => readonly RecordedLineage[],
    signal: AbortSignal | undefined,
  ): Promise<void>;
}
function lineageRow(
  // With dataset, kind, relations, reads, fingerprint, definition and claim.
  row: Readonly<Record<string, unknown>>,
  options: {
    readonly raw: (relation: string) => string;
    readonly key: (name: string) => string;
    readonly stored: ReadonlySet<string>;
  },
): LineageRow;
function computedDefinition<Input>(options: {
  readonly from: readonly string[];
  readonly rule:
    | Rule<Input, RuleColumns, readonly string[]>
    | TableRule<Input, RuleColumns, RuleColumns, readonly string[]>;
}): Promise<string>;
function storedLineage(reads: unknown, fingerprint: unknown): DerivedLineage;
type RefreshTrigger = { readonly claim: Claim } & (
  | {
      readonly kind: 'commit';
      readonly tried: Set<string>;
      readonly leavesForeignRow: () => void;
    }
  | {
      readonly kind: 'pass';
      readonly tried: ReadonlySet<string>;
      readonly leavesForeignRow: () => void;
    }
  | { readonly kind: 'clear' }
);
// The right of a run to write a dataset. check gets the definition column of derived_lineage for
// each of datasets that has a row, read in the transaction of the write, and throws TakenError once
// another definition took one of them.
class Claim {
  constructor(options: {
    readonly dataset: string;
    readonly held: readonly {
      readonly name: string;
      readonly dataset: string;
      readonly definitions: readonly string[];
    }[];
  });
  get datasets(): readonly string[];
  check(definitions: ReadonlyMap<string, string | null>): void;
}
type DatasetFailure = {
  readonly kind: 'refresh';
  readonly dataset: string;
  readonly error: unknown;
};
class DerivedDatasetError extends Error {
  readonly dataset: string;
  // The names of the datasets that read each other, or undefined for none.
  readonly circle: readonly string[] | undefined;
  constructor(
    dataset: string,
    cause: unknown,
    circle: readonly string[] | undefined,
    copies?: string, // the text of the copies that failed in the same run
  );
}
class DerivedDatasetsError extends AggregateError {
  readonly errors: DerivedDatasetError[];
}
// A later run with another definition took the dataset, or one that it reads or can read. Walk cause while it is a
// DerivedDatasetError, from the error of a run or of the DatasetFailure of a watch. dataset is the one
// that was taken. type is 'transient' while this run could not tell its own definition: the pipeline
// then tries the dataset again.
class TakenError extends Error {
  readonly dataset: string;
  readonly type: 'config' | 'transient';
}
class EscalatedFailure extends Error {
  readonly cause: unknown;
  constructor(cause: unknown);
}

// Rules
abstract class Rule<
  Input,
  Columns extends RuleColumns,
  Reads extends readonly string[],
> {
  abstract readonly key: {
    readonly name: string;
    readonly description: string;
  };
  abstract readonly output: Columns;
  abstract readonly batch: number;
  abstract readonly concurrency: number;
  abstract readonly reads: Reads;
  abstract read(
    row: LoadedRow<Reads[number]>,
  ): { readonly key: string; readonly input: Input } | null;
  abstract identity(input: Input): Promise<string | UnidentifiedInput | null>;
  abstract fingerprint(): Promise<string>;
  abstract compute(
    inputs: readonly Input[],
    signal?: AbortSignal,
  ): Promise<readonly RuleResult<RuleValues<Columns>>[]>;
}
class UnidentifiedInput {
  readonly identity: string;
  constructor(options: { readonly identity: string });
}
abstract class UniformRule<Input, Columns, Reads> extends Rule<
  Input,
  Columns,
  Reads
> {
  abstract madeBy(): Promise<string>;
  identity(): Promise<string>; // madeBy()
  fingerprint(): Promise<string>; // madeBy()
}
class RowRule<
  Reads extends Readonly<Record<string, 'text' | 'integer'>>,
  Columns extends RuleColumns,
> extends UniformRule<Row, Columns, readonly string[]> {
  // Row: each column of reads, a string or a number by its kind.
  constructor(options: {
    madeBy: string;
    key: {
      name: string;
      description: string;
      columns: readonly [keyof Reads, ...(keyof Reads)[]];
    };
    reads: Reads;
    output: Columns;
    // { value }, { empty: true } or { error }
    compute: (
      row: Row,
    ) => Exclude<RuleResult<RuleValues<Columns>>, { gone: true }>;
  });
  // madeBy, the columns of the key and the kinds of reads
  fingerprint(): Promise<string>;
}
abstract class TableRule<
  Input,
  Columns extends RuleColumns,
  Place extends RuleColumns,
  Reads extends readonly string[],
> {
  // key, output, batch, concurrency, reads, read, identity and fingerprint as in Rule
  abstract readonly place: Place;
  abstract compute(
    inputs: readonly Input[],
    signal?: AbortSignal,
  ): Promise<
    readonly TableRuleResult<RuleValues<Columns> & RuleValues<Place>>[]
  >;
}
// UniformTableRule: madeBy() as in UniformRule, for a TableRule.
type RuleColumn =
  | { readonly type: 'text'; readonly description: string }
  | { readonly type: 'blob'; readonly description: string }
  | {
      readonly type: 'vector';
      readonly dimensions: number;
      readonly description: string;
    }
  | { readonly type: 'integer'; readonly description: string };
type RuleColumns = Readonly<Record<string, RuleColumn>>;
// RuleValues<Columns>: for each column, an optional string, Uint8Array, Vector or number, by its kind.
type RuleResult<Output> =
  | { readonly value: Output }
  | { readonly empty: true }
  | { readonly error: string }
  | { readonly gone: true };
type TableRuleResult<Part> =
  | { readonly parts: readonly [Part, ...Part[]] }
  | { readonly empty: true }
  | { readonly error: string }
  | { readonly gone: true };
type LoadedRow<Column extends string> = { readonly [Name in Column]: unknown };
function rowText<Field extends string>(
  row: LoadedRow<Field>,
  fields: readonly Field[],
): string | null;
class DocumentText<Column extends string> extends Rule<
  string,
  { content },
  readonly [Column]
> {
  constructor(options: {
    parser: () => DocumentParser;
    files: FileStorage;
    column: Column;
  });
}

// The work of a destination. See "Positions of a destination", "Derived datasets of a
// destination" and "Names".
type Position = { readonly epoch: string; readonly number: number };
type NumberedStore = { readonly engine: string; readonly noun: string };
// Numbering: epoch, minValid, expiredBy, settled and ends.
// numbering, parsePosition, positionsAfter, readingExpiry, readingNumber and staleness.
// refreshComputed, refreshView, computedColumns, partsView, reservedColumns,
//   refuseTakenColumns and reusedRow, with OutputRow, TableOutputRow,
//   PreparedOutputs, StoredOutput, and the ChangeLog port with InputLog, InputMark and OutputLog.
abstract class DerivedStatus {
  constructor(clock: PipelineClock);
  record(
    refresh: () => Promise<void>,
    options: { readonly signal: AbortSignal | undefined },
  ): Promise<void>;
  waiting(): Promise<void>;
  refreshing(counts: DerivedCounts): Promise<void>;
  current(
    refreshed?: DerivedCounts & { readonly rule: string | null },
  ): Promise<void>;
  skipped(by: string): Promise<void>;
  protected abstract write(
    values: Readonly<Record<string, string | number | null>>,
  ): Promise<void>;
}
type DerivedCounts = {
  readonly inputs: number;
  readonly computed: number;
  readonly empty: number;
  readonly failed: number;
  readonly pending: number;
};
type DatasetIndex<Ordinary extends string, Build extends object> =
  | {
      readonly type: Ordinary;
      readonly columns: readonly [string, ...string[]];
    }
  | ({
      readonly type: 'vector';
      readonly column: string;
      readonly metric: VectorMetric;
    } & Build);
type VectorMetric = 'cosine' | 'euclidean' | 'dot';
type ReloadMode = 'load' | 'create' | 'evolve' | 'reload' | 'continue';
// A target fits when it stores each declared column as declared, each other column
// that is not the destination's own is nullable, and its reader view, if one is
// stored, shows exactly the stream's columns and loaded_at. So a kept column makes a
// target stale only until the reader view is made again without it. A hidden target
// fits only with exactly the declared columns.
type StoredFit = 'missing' | 'stale' | 'fits';
function reloadMode(options: {
  readonly reloading: boolean;
  readonly destinationSyncMode: DestinationSyncMode;
  readonly target: StoredFit;
  readonly hidden: StoredFit;
}): ReloadMode;
function afterRefusal(options: {
  readonly error: StoredRowsRefusedError;
  readonly stream: Stream;
  readonly destinationSyncMode: DestinationSyncMode;
}): 'reload';
type Reloads = WholeStream | SomePartitions;
class WholeStream {}
class SomePartitions {
  constructor(partitions: readonly Partition[]);
  readonly partitions: readonly Partition[];
  with(partition: Partition): SomePartitions;
}
const wholeStream: WholeStream;
abstract class Identifiers {
  protected abstract readonly maxBytes: number;
  protected abstract readonly ownColumns: readonly string[];
  abstract key(name: string): string;
  owns(name: string): boolean; // a column of the destination itself: one of ownColumns, or a name that starts with _elt_
  columns<Column extends { readonly field: string }>(
    columns: readonly Column[],
  ): readonly (readonly [Column, string])[];
  relation(name: string): string;
  reader(name: string): string;
}
// The name itself when it is free, or else the first of <name>_1, <name>_2 and so on
// for which isTaken gives false. The caller knows which names are equal: SQLite and SQL
// Server compare them without case, and Parquet compares them with case.
// Identifiers.columns uses it, and so do the SQLite, SQL Server and Parquet sources for
// the names of their fields.
function freeName(name: string, isTaken: (name: string) => boolean): string;
type ReaderRelation = {
  readonly name: string;
  readonly description: string;
  readonly columns: Readonly<Record<string, string>>;
};
const readerCatalog: ReaderRelation;
// The columns that a destination infers from the schema of a stream.
type SchemaColumn = {
  readonly field: string;
  readonly shape: Shape;
  readonly nullable: boolean;
  readonly optional: boolean; // the schema does not require the field
};
function schemaColumns(
  schema: StreamSchema,
  engine: string,
): readonly SchemaColumn[];
type Shape = ScalarShape | NestedShape;
type NestedShape = ListShape | StructShape | OpenShape;
abstract class FieldShape {
  abstract readonly kind: 'scalar' | 'list' | 'struct' | 'open';
  abstract readonly spelling: string; // text[], struct(city text, floor integer?), json
  abstract readonly declaredLevels: number; // 0 of a scalar, 1 of an open object
  abstract accepts(value: unknown, levels?: number): boolean; // of a value that is not null
  json(
    value: unknown,
    field: string,
    text?: (value: string) => string, // how the store spells each string and key
  ): string; // canonical JSON text (RFC 8785)
}
class ScalarShape extends FieldShape {
  constructor(type: SchemaColumnType);
  readonly type: SchemaColumnType;
}
type SchemaColumnType =
  'text' | 'integer' | 'real' | 'boolean' | DeclaredFormat;
class ListShape extends FieldShape {
  constructor(item: Shape, itemNullable: boolean);
  readonly item: Shape;
  readonly itemNullable: boolean;
}
class StructShape extends FieldShape {
  constructor(fields: readonly StructField[]);
  readonly fields: readonly StructField[]; // in the order of the schema
}
type StructField = {
  readonly name: string;
  readonly shape: Shape;
  readonly nullable: boolean;
};
class OpenShape extends FieldShape {
  constructor();
}
type StoredColumnShape = {
  readonly name: string;
  readonly type: string; // in the words of the store: TEXT, jsonb
  readonly shape: string | null; // the recorded spelling, or null for none, as of a scalar
};
// Each declared column that the table stores in another shape, with a sentence that
// gives both. It does not compare two scalars, and it does not look at the rows.
function changedShapes(
  declared: readonly {
    readonly name: string;
    readonly type: string | DeclaredFormat | Shape;
  }[],
  stored: Iterable<StoredColumnShape>,
  identifiers: Identifiers,
): ReadonlyMap<string, string>;
type KeptColumns = {
  readonly kept: readonly string[]; // stored names, in stored order, without the destination's own
  readonly returning: ReadonlySet<string>; // declared names
};
// The kept columns of a table, and its returning columns: the declared columns that the
// table stores and its reader view does not show. shown is the columns of the stored
// reader view, or null when none is stored: then no column is returning.
function keptColumns(
  declared: readonly { readonly name: string }[],
  stored: Iterable<{ readonly name: string }>,
  shown: readonly string[] | null,
  identifiers: Identifiers,
): KeptColumns;
// targetFileReads, requireDescribed, deduplicationColumns and describeTarget,
//   with DeduplicationColumns, DescribedColumn and TargetDescription.
```

## Recipes

One use case each, with a full program that you can run:

- [Write a rule and a table rule, and compute a dataset with them](./docs/recipes/write-a-rule-for-a-computed-dataset.md)
- [Write a kind of derived dataset whose output is not one row for each key](./docs/recipes/write-a-kind-of-derived-dataset.md)
- [Write a composite dataset whose members refresh in order](./docs/recipes/write-a-composite-dataset.md)
- [Write a source for an upstream with no change feed](./docs/recipes/write-a-source-for-an-upstream-with-no-change-feed.md)

## Decisions

- [ADR 0001](./docs/adr/0001-derived-data-is-declared-on-the-pipeline.md): derived data is declared on the pipeline.
- [ADR 0002](./docs/adr/0002-a-run-refreshes-its-derived-data-also-when-copies-failed.md): a run refreshes its derived data also when copies failed.
- [ADR 0003](./docs/adr/0003-a-watch-refreshes-in-the-background-one-refresh-at-a-time.md): a watch refreshes in the background, one refresh at a time. [ADR 0031](./docs/adr/0031-a-dataset-failure-fails-only-its-dataset-and-a-watch-gives-it-beside-its-passes.md) supersedes it in part.
- [ADR 0004](./docs/adr/0004-a-rule-failure-stays-on-its-output.md): a rule failure stays on its output. Superseded in part on 2026-11-23 (datahub #5453) by [ADR 0031](./docs/adr/0031-a-dataset-failure-fails-only-its-dataset-and-a-watch-gives-it-beside-its-passes.md).
- [ADR 0005](./docs/adr/0005-an-output-is-made-again-when-its-rule-identity-changes.md): an output is made again when its rule identity changes.
- [ADR 0006](./docs/adr/0006-a-stream-whose-fields-change-keeps-its-rows-and-its-checkpoint.md): a stream whose fields change keeps its rows and its checkpoint.
- [ADR 0007](./docs/adr/0007-a-stream-that-starts-over-reloads-into-a-hidden-target.md): a stream that starts over reloads into a hidden target. Superseded in part on 2026-11-22 (#5170), on 2026-11-28 (#6281) by [ADR 0038](./docs/adr/0038-a-copys-checkpoint-is-a-partition-of-a-consumer-group-kept-by-the-destination-and-a-commit-writes-the-stage-in-its-transaction.md), and on 2026-12-26 (#10386).
- [ADR 0008](./docs/adr/0008-a-target-has-one-writer.md): a target has one writer.
- [ADR 0009](./docs/adr/0009-a-target-is-named-by-its-address-inside-the-destination.md): a target is named by its address inside the destination.
- [ADR 0010](./docs/adr/0010-a-watch-keeps-watching-after-an-incomplete-pass.md): a watch keeps watching after an incomplete pass.
- [ADR 0011](./docs/adr/0011-a-watch-loads-a-stream-again-after-a-system-failure.md): a watch loads a stream again after a system failure.
- [ADR 0012](./docs/adr/0012-every-failure-says-whose-it-is-to-fix.md): every failure says whose it is to fix.
- [ADR 0013](./docs/adr/0013-the-pipeline-installs-its-sync-history-before-each-run-and-watch.md): the pipeline installs its sync history before each run and watch.
- [ADR 0014](./docs/adr/0014-a-source-says-how-current-each-stream-s-upstream-is.md): a source says how current the upstream of each stream is (superseded in part by ADR 0062).
- [ADR 0015](./docs/adr/0015-a-stored-file-s-ref-is-relative-to-its-folder.md): a stored file's ref is relative to its folder. [ADR 0030](./docs/adr/0030-a-rule-reads-a-stored-file-through-its-storage.md) supersedes it in part.
- [ADR 0016](./docs/adr/0016-a-watch-watches-again-after-its-watcher-fails-for-a-system-reason.md): a watch watches again after its watcher fails for a system reason. [ADR 0020](./docs/adr/0020-a-source-gives-its-change-signals-and-a-failed-signal-fails-only-its-streams.md) supersedes it in part.
- [ADR 0017](./docs/adr/0017-each-commit-asks-for-a-refresh.md): each commit asks for a refresh. Superseded in part on 2026-11-23 (datahub #5453) by [ADR 0031](./docs/adr/0031-a-dataset-failure-fails-only-its-dataset-and-a-watch-gives-it-beside-its-passes.md).
- [ADR 0018](./docs/adr/0018-the-streams-of-a-read-are-one-task-group.md): the streams of a read are one task group.
- [ADR 0019](./docs/adr/0019-a-pipeline-waits-and-reads-the-time-on-the-clock-that-its-caller-gives.md): a pipeline waits and reads the time on the clock that its caller gives.
- [ADR 0020](./docs/adr/0020-a-source-gives-its-change-signals-and-a-failed-signal-fails-only-its-streams.md): a source gives its change signals, and a failed signal fails only its streams.
- [ADR 0021](./docs/adr/0021-a-source-keeps-its-upstream-producing-through-an-upkeep.md): a source keeps its upstream producing through an upkeep. Superseded on 2026-12-18 (#7560): no source keeps an upkeep, and the mechanism was removed.
- [ADR 0022](./docs/adr/0022-a-stream-s-key-is-an-identity-its-upstream-enforces.md): a stream's key is an identity that its upstream enforces.
- [ADR 0023](./docs/adr/0023-a-clear-forgets-the-rows-it-removes.md): a clear forgets the rows that it removes.
- [ADR 0024](./docs/adr/0024-a-reset-of-a-partition-reloads-it-into-a-hidden-target.md): a reset of a partition reloads it into a hidden target.
- [ADR 0025](./docs/adr/0025-each-derived-dataset-tells-readers-how-current-it-is.md): each derived dataset tells readers how current it is.
- [ADR 0026](./docs/adr/0026-a-rule-can-give-many-parts-for-one-input.md): a rule can give many parts for one input (superseded in part by ADR 0039).
- [ADR 0027](./docs/adr/0027-a-dataset-reads-the-parts-of-a-computed-dataset-through-a-view.md): a dataset reads the parts of a computed dataset through a view (superseded in part for `part_hash`, #6866).
- [ADR 0028](./docs/adr/0028-a-host-names-each-relation-that-readers-query-once.md): a host names each relation that readers query once.
- [ADR 0029](./docs/adr/0029-the-side-that-raised-a-failure-names-its-type.md): the side that raised a failure names its type.
- [ADR 0030](./docs/adr/0030-a-rule-reads-a-stored-file-through-its-storage.md): a rule reads a stored file through its storage.
- [ADR 0031](./docs/adr/0031-a-dataset-failure-fails-only-its-dataset-and-a-watch-gives-it-beside-its-passes.md): a dataset failure fails only its dataset, and a watch gives it beside its passes.
- [ADR 0032](./docs/adr/0032-a-deletion-older-than-the-stored-row-deletes-nothing.md): a deletion older than the stored row deletes nothing.
- [ADR 0033](./docs/adr/0033-a-host-loads-the-rows-it-holds-through-an-iterable-source.md): a host loads the rows that it holds through an `IterableSource` (superseded in part by ADR 0062).
- [ADR 0034](./docs/adr/0034-a-composite-dataset-refreshes-its-members-in-order-as-one-dataset.md): a composite dataset refreshes its members in order as one dataset.
- [ADR 0035](./docs/adr/0035-a-checkpoint-keeps-keyed-entries-beside-its-state.md): a checkpoint keeps keyed entries beside its state (superseded by ADR 0038).
- [ADR 0036](./docs/adr/0036-a-grouped-snapshot-is-kept-in-three-spaces-of-keyed-entries.md): a grouped snapshot is kept in three spaces of keyed entries (superseded by ADR 0038).
- [ADR 0037](./docs/adr/0037-an-escalated-failure-passes-every-bulkhead-and-the-run-or-the-watch-rejects-with-it.md): an escalated failure passes every bulkhead, and the run or the watch rejects with it.
- [ADR 0038](./docs/adr/0038-a-copys-checkpoint-is-a-partition-of-a-consumer-group-kept-by-the-destination-and-a-commit-writes-the-stage-in-its-transaction.md): a copy's checkpoint is a partition of a consumer group, kept by the destination, and a commit writes the stage in its transaction.
- [ADR 0039](./docs/adr/0039-a-stored-output-answers-every-key-of-its-input-hash-and-rule-identity.md): a stored output answers every key of its input hash and rule identity.
- [ADR 0040](./docs/adr/0040-a-database-file-storage-holds-one-connection-and-stores-a-file-of-one-chunk-in-one-insert.md): a database file storage holds one connection and stores a file of one chunk in one insert.
- [ADR 0041](./docs/adr/0041-a-computed-refresh-frees-a-call-after-its-compute-and-one-writer-commits-the-rows-in-groups.md): a computed refresh frees a call after its compute, and one writer commits the rows in groups.
- [ADR 0042](./docs/adr/0042-a-system-failure-of-the-sync-history-fails-the-pass-that-met-it-not-the-watch.md): a system failure of the sync history fails the pass that met it, not the watch.
- [ADR 0043](./docs/adr/0043-a-transient-failure-is-retried-by-run-and-by-a-watch-and-a-system-failure-fails-at-once.md): a transient failure is retried by run() and by a watch, and a system failure fails at once.
- [ADR 0044](./docs/adr/0044-a-pipeline-admits-each-pass-through-a-semaphore-that-its-host-gives.md): a pipeline admits each pass through a semaphore that its host gives (superseded in part by ADR 0062).
- [ADR 0045](./docs/adr/0045-a-snapshot-pass-keeps-its-snapshot-in-a-sqlite-index-and-a-whole-scan-commits-a-state-every-10000-changes.md): a snapshot pass keeps its snapshot in a SQLite index, and a whole scan commits a STATE every 10,000 changes.
- [ADR 0046](./docs/adr/0046-a-computed-refresh-keeps-a-consumer-position-over-the-change-log-of-its-inputs.md): a computed refresh keeps a consumer position over the change log of its inputs.
- [ADR 0047](./docs/adr/0047-a-copy-is-a-declaration-and-the-pipeline-configures-it-at-the-start-of-each-run.md): a copy is a declaration, and the pipeline configures it at the start of each run.
- [ADR 0048](./docs/adr/0048-a-copy-names-its-stream-and-the-pipeline-discovers-each-source-at-the-start-of-each-run-within-a-limit.md): a copy names its stream, and the pipeline discovers each source at the start of each run, within a limit.
- [ADR 0049](./docs/adr/0049-a-connection-keeps-each-snapshot-index-from-one-pass-to-the-next-while-it-equals-the-checkpoint.md): a connection keeps each snapshot index from one pass to the next while it equals the checkpoint.
- [ADR 0050](./docs/adr/0050-a-destination-stops-its-statements-when-the-signal-of-the-pass-aborts.md): a destination stops its statements when the signal of the pass aborts (superseded in part by [ADR 0022 of elt-postgresql](../destinations/postgresql/docs/adr/0022-a-stopped-pass-ends-within-eight-seconds-over-any-link.md)).
- [ADR 0051](./docs/adr/0051-a-computed-refresh-keeps-the-inputs-it-read-on-disk-so-its-heap-does-not-grow-with-them.md): a computed refresh keeps the inputs it read on disk, so its heap does not grow with them.
- [ADR 0052](./docs/adr/0052-a-stream-whose-every-sync-lists-every-row-declares-it-so-a-destination-can-load-it-again-from-its-upstream.md): a stream whose every sync lists every row declares it, so a destination can load it again from its upstream.
- [ADR 0053](./docs/adr/0053-a-computed-refresh-keeps-an-output-whose-input-its-rule-cannot-identify-now.md): a computed refresh keeps an output whose input its rule cannot identify now.
- [ADR 0054](./docs/adr/0054-a-clear-empties-the-target-in-the-transaction-that-resets-its-checkpoint.md): a clear empties the target in the transaction that resets its checkpoint.
- [ADR 0055](./docs/adr/0055-the-status-of-a-connection-regards-only-the-streams-that-it-copies-now.md): the status of a connection regards only the streams that it copies now.
- [ADR 0056](./docs/adr/0056-each-pass-that-starts-ends-once-also-when-its-history-cannot-record-it.md): each pass that starts ends once, also when its history cannot record it.
- [ADR 0057](./docs/adr/0057-a-field-schema-is-recursive-a-struct-has-exactly-its-declared-keys-and-a-changed-inner-shape-refuses-the-stored-rows.md): a field schema is recursive, a struct has exactly its declared keys, and a changed inner shape refuses the stored rows.
- [ADR 0058](./docs/adr/0058-the-code-of-a-file-system-error-gives-its-failure-type-in-one-function-that-elt-exports.md): the code of a file-system error gives its failure type in one function that elt exports.
- [ADR 0060](./docs/adr/0060-the-pipeline-orders-its-derived-datasets-by-what-they-read.md): the pipeline orders its derived datasets by what they read.
- [ADR 0061](./docs/adr/0061-a-dataset-that-reads-a-failed-one-is-skipped-and-keeps-its-data.md): a dataset that reads a failed one is skipped and keeps its data.
- [ADR 0063](./docs/adr/0063-a-clear-removes-what-the-derived-datasets-made-of-the-rows-it-removes.md): a clear removes what the derived datasets made of the rows that it removes.
- [ADR 0062](./docs/adr/0062-a-source-says-whether-the-writer-of-an-upstream-is-there-and-the-time-of-a-stream-never-goes-back.md): a source says whether the writer of an upstream is there, and the time of a stream never goes back.
- [ADR 0064](./docs/adr/0064-a-host-drops-what-a-connection-loaded-with-copies-that-it-declares-no-longer.md): a host drops what a connection loaded with copies that it declares no longer (withdrawn).
- [ADR 0065](./docs/adr/0065-the-pipeline-records-what-each-derived-dataset-is-made-from.md): the pipeline records what each derived dataset is made from.
- [ADR 0066](./docs/adr/0066-the-pipeline-starts-the-span-of-each-pass-through-the-opentelemetry-api.md): the pipeline starts the span of each pass through the OpenTelemetry API (withdrawn).
- [ADR 0067](./docs/adr/0067-the-newest-definition-takes-a-derived-dataset-and-an-older-run-writes-nothing-more-to-it.md): the newest definition takes a derived dataset, and an older run writes nothing more to it.

## Development

Run the commands from the workspace root.

```sh
npx nx run elt:test        # builds, then runs each src/**/*.test.ts
npx nx run elt:typecheck   # formats, lints, then type checks
npx nx run elt:build       # compiles src/ to dist/
```

The files of the pipeline:

```
src/core/
  pipeline.ts           Pipeline: run, watch, retries, and the refreshes at each commit
  replication.ts        one pass: checkpoints, the load and its stages
  connection.ts         Connection, and configure(catalog): each copy with its configuration for one run, and the unconfigured copies: no stream of its name, or a stream that does not support its sync mode
  copy.ts               Copy, its outcome and its progress
  copy-configuration.ts the modes, keys, cursor and dedup policy of a copy, resolved against its stream
  configured-copy.ts    ConnectionCopy, a copy with its connection, and ConfiguredCopy: the checkpoint stream, the reset and the clear of a copy
  source.ts             Source: read, partitionsOf, coverage, upstream, changeSignals, failureType
  upstream.ts           Upstream: live, periodic or stopped, and UpstreamWriter, the app that stopped
  catalog.ts            Catalog: the streams of a source
  claim.ts              Claim: the right of a run to write a derived dataset, until another definition takes it
  clock.ts              PipelineClock
  change-signal.ts      ChangeSignal: a gauge, the streams that it tells about, and its interval and timeout; Gauge, TargetGauge and Check of @zukhruf/async
  signal-watch.ts       the checks of the change signals of a connection in a watch
  pass-channels.ts      passChannels and the messages of a pass
  interleave.ts         reads several streams at the same time
  stream.ts             Stream: the metadata of one stream
  stream-change.ts      StreamChangeError, and the declarations that a checkpoint keeps
  record-validation.ts  the field schemas, and validateRecords
  shapes/               the shapes of a field, one file for each kind
    declared-shape.ts   the one check of a field schema, and the shape that it declares
    field-shape.ts      FieldShape: the spelling, the declared levels, accepts and json
    scalar-shape.ts     ScalarShape
    list-shape.ts       ListShape
    struct-shape.ts     StructShape
    open-shape.ts       OpenShape
    shape.ts            Shape and NestedShape: the unions of the kinds
    nesting.ts          how many levels a value and a field schema may nest
    changed-shapes.ts   changedShapes: the stored columns whose shape changed
  destination.ts        Destination and Load: the port of each destination
  writer.ts             Writer and Stage: how a destination loads one stream; TargetOwnedError
  reload-mode.ts        reloadMode: load, make, evolve or reload a target; afterRefusal: reload or fail after an evolve refuses the stored rows
  kept-columns.ts       keptColumns: the kept columns of a table, and its returning columns
  reloads.ts            Reloads: what an open reload reloads, the whole stream or some partitions
  snapshot.ts           diffSnapshot and diffGroupedSnapshot
  snapshot-indexes.ts   the snapshot indexes that a connection keeps from one pass to the next
  iterable-source.ts    IterableSource: the rows that a host holds, with no Source subclass
  partition.ts          Partition, and the checks of the partitions of a stream
  copy-position.ts      what a checkpoint holds for one partition
  lossless-json.ts      lossless and wellFormed: the checks of a value that is stored as JSON
  free-name.ts          freeName: a name, or the next free one when it is taken
  identifiers.ts        Identifiers: the naming rule, the name of a reader view, and which columns are the destination's own
  target.ts             Target, and targetFileReads: the checks of the columns a host declares
  schema-columns.ts     schemaColumns and requireDescribed: the columns of a stream's JSON Schema
  target-description.ts  describeTarget: the comments of a target and its columns
  reader-relation.ts    ReaderRelation, and readerCatalog: the relation that lists all others
  deduplication.ts      Deduplication: the key and the cursor of a deduplicating copy
  deduplication-columns.ts  deduplicationColumns: the key, cursor and guard columns of a deduplicating copy
  file-read.ts          FileRead and FileReference: the file declarations of a copy
  file-content.ts       FileContent: the bytes of a source file, read in chunks
  file-extension.ts     fileExtension
  file-transfer.ts      the save, flush and retain of stored files around each commit
  file-storage.ts       FileStorage: the port of each file storage
  document-parser.ts    DocumentParser: the port of each parser
  text-document-parser.ts  TextDocumentParser: the parser of UTF-8 text
  position.ts           Position, Numbering and the rules of positions that each destination applies
  raised-failure.ts     an error with the failure type that its side gave
  file-system-failure-type.ts  fileSystemFailureType: the failure type that the code of a file-system error gives
  escalated-failure.ts  EscalatedFailure
  formats/              the string formats
src/storage/
  local-files.ts        LocalFiles
  database-files.ts     DatabaseFiles: the template class of a file storage in a database
src/state/
  sync-history.ts       SyncHistory and its helpers
  sync-history-relations.ts  the descriptions of the history views
  pass-status.ts        PassStatus, combinedPass and the rows that give them: the latest pass that a history records
  derived-dataset-status.ts  DerivedStatuses, TracedDerivedStatuses and the rows that give it: what the refreshes of the derived datasets left
```

The files of derived data:

```
src/core/
  derived-dataset.ts    DerivedDataset: the port of each kind
  composite-dataset.ts  CompositeDataset: many derived datasets of one declaration
  derived-graph.ts      DerivedGraph: what each derived dataset reads, and the order of the refreshes
  derived-refreshes.ts  the refreshes of a watch, one at a time
  computed-definition.ts  what decides the rows of a computed dataset beside its inputs
  derived-lineage.ts    LineageStore, and the fingerprint of a dataset
  lineage-recorder.ts   records what each dataset is made from, around its refresh
  taken-error.ts        TakenError: a later run with another definition took the dataset
  rule.ts               Rule, UniformRule, RuleResult, LoadedRow, RuleColumn, rowText
  row-rule.ts           RowRule: a rule of one row and a plain function
  table-rule.ts         TableRule, UniformTableRule, TableRuleResult
  unidentified.ts       UnidentifiedInput: a rule cannot identify the input now
  computed-refresh.ts   refreshComputed: what is due, and the pool of rule calls
  computed-inputs.ts    the inputs that a computed refresh read, in a temporary file
  computed-position.ts  the position of a computed refresh, and when it skips
  view-refresh.ts       refreshView: when a view waits
  derived-status.ts     DerivedStatus: the states of derived_status
  dataset-index.ts      DatasetIndex and VectorMetric: an index that a computed dataset declares
  document-text.ts      DocumentText: the text of each stored file
```

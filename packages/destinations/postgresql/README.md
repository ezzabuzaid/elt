# @eltjs/elt-postgresql

The Postgres destination of elt. It loads each stream of a connection into a Postgres database, with typed columns, and it does not block readers while it loads. Each target is a reader view in `marts`, which the host names, over a raw table in `_warehouse`. The destination also publishes documented SQL views that the application defines. It keeps the checkpoints of its copies, and it has a sync history that keeps its data in the same database.

This README tells about the Postgres destination. The pipeline itself is in [elt](../../elt/README.md). The database of the repository, its roles and its `marts` schema are in [infra](../../../infra/README.md).

The words in these documents have one meaning each. See the glossary in [CONTEXT.md](./CONTEXT.md), and the glossary of [elt](../../elt/CONTEXT.md) for the words of all of elt.

## Use it

Install the package with the pipeline of elt:

```sh
npm install @eltjs/elt @eltjs/elt-postgresql @zukhruf/async
```

The smallest program loads the rows that the host holds into a Postgres database, through an `IterableSource` of elt:

```ts
import { SemaphoreSlim } from '@zukhruf/async';
import postgres from 'postgres';

import { Connection, Copy, IterableSource, Pipeline } from '@eltjs/elt';
import {
  PostgresDestination,
  PostgresSyncHistory,
  postgresSession,
  warehouse,
} from '@eltjs/elt-postgresql';

const url = 'postgres://warehouse:warehouse@127.0.0.1:55432/warehouse';
// The host applies the warehouse declaration before the first pass.
const sql = postgres(url, { max: 1 });
await warehouse.apply(postgresSession(sql), { rows: 'keep' });
await sql.end();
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
        { name: 'a', text: 'a' },
        { name: 'b', text: 'b' },
      ],
    },
  },
});
const destination = new PostgresDestination({ url });

await new Pipeline({
  clock: globalThis,
  history: new PostgresSyncHistory({ url }),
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
```

The run loads the two rows into the raw table `_warehouse.raw_tasks`, and readers query them in the reader view `marts.tasks`. A second run that gets the same rows writes no row (`src/iterable-source.test.ts`).

## Load a stream into Postgres

```ts
import { SemaphoreSlim } from '@zukhruf/async';
import postgres from 'postgres';

import { Connection, Copy, Pipeline } from '@eltjs/elt';
import {
  PostgresDestination,
  PostgresSyncHistory,
  postgresSession,
  warehouse,
} from '@eltjs/elt-postgresql';

const url = 'postgres://warehouse:warehouse@127.0.0.1:55432/warehouse';
// The host applies the warehouse declaration before the first pass.
const sql = postgres(url, { max: 1 });
await warehouse.apply(postgresSession(sql), { rows: 'keep' });
await sql.end();
const destination = new PostgresDestination({ url });

await new Pipeline({
  clock: globalThis,
  history: new PostgresSyncHistory({ url }),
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
}).run();
```

- `PostgresDestination({ url })` loads into the database of the URL. Each relation that readers query is a view in `marts`, and each table of elt is in `_warehouse`. See [Apply the warehouse](#apply-the-warehouse) for the objects that the host makes before the first load, and [ADR 0010](./docs/adr/0010-readers-look-in-marts-and-elt-keeps-its-tables-in-warehouse.md).
- `destination.table('notes')` names the [reader view](#reader-views) `marts.notes`, the reader name. The destination keeps the rows of the target in the raw table `_warehouse.raw_notes`. The reader name and the raw table name follow the [naming rule](../../elt/README.md#names). See [ADR 0028 of elt](../../elt/docs/adr/0028-a-host-names-each-relation-that-readers-query-once.md).
- `destination.table(name)` refuses a reader name that the sync history publishes in `marts`: `catalog`, `sync_attempts`, `extraction_coverage`, `sync_status`, `stream_status`, `derived_status` and `derived_lineage`.
- The URL holds credentials, so `location()`, which checkpoints keep, names only the raw table. `destination.url` gives the URL to the views and computed datasets of the destination; it is a getter, so JSON and `util.inspect` do not show it.
- The destination checks the declarations without a connection to the database.

## Columns

Inferred columns follow the stream schema. The [string formats](../../elt/README.md#string-formats) get their own types, so readers can do date arithmetic:

| JSON Schema                                     | Postgres                                                    |
| ----------------------------------------------- | ----------------------------------------------------------- |
| `string`                                        | `TEXT`                                                      |
| `string` + `format: 'date'`                     | `DATE`                                                      |
| `string` + `format: 'date-time'`, precision ≤ 6 | `TIMESTAMPTZ`                                               |
| `string` + `format: 'date-time-local'`, ≤ 6     | `TIMESTAMP`                                                 |
| `string` + `format: 'time-local'`, ≤ 6          | `TIME`                                                      |
| any of those three at precision 7–9             | `TEXT`, sorted with `COLLATE "C"`                           |
| `string` + `format: 'int64'`                    | `BIGINT`                                                    |
| `string` + `format: 'decimal'`                  | `NUMERIC(precision, scale)`, or `NUMERIC` when not declared |
| `string` + `contentEncoding: 'base64'`          | `BYTEA`                                                     |
| `integer`                                       | `BIGINT`                                                    |
| `number`                                        | `DOUBLE PRECISION`                                          |
| `boolean`                                       | `BOOLEAN`                                                   |
| `array`, of any items                           | `JSONB`, one JSON array                                     |
| `object` with `properties` (a struct)           | `JSONB`, one JSON object with exactly those fields          |
| `object` with no `properties` (an open object)  | `JSONB`, one JSON object with any keys                      |

- Postgres keeps time to the microsecond. A time with more fraction digits, such as the `datetime2(7)` of SQL Server, stays exact text. It sorts in time order, because each value of the column has the same width. Cast it (`::timestamp`) for date arithmetic, which rounds.
- A `TIMESTAMPTZ` keeps the instant. It does not keep the offset that the value had.
- Postgres `TEXT` and `jsonb` hold no NUL character (U+0000). The destination removes each NUL from a string that it writes, in a stream column, in each string and key of a nested column at each depth, and in the values and errors of a computed dataset, as the Postgres destination of Airbyte does. `'a\0b'` loads as `'ab'` (`src/nul-characters.test.ts`). Two keys of one object that differ only by a NUL would become one key and lose a value, so they fail the copy (`src/nested-values.test.ts`).
- A field that is a list, a struct or an open object is one [nested column](./CONTEXT.md) of type `jsonb`, whole, with all that it nests (#10098). SQL reads its parts with the `jsonb` functions. The recipe [Read the lists and objects of a stream with SQL](./docs/recipes/read-the-lists-and-objects-of-a-stream.md) gives a full program, and `src/nested-values.test.ts` and `src/index.test.ts` run each of these forms:
  - A field of a struct or of an open object: `address->>'city'` gives text, and `extra->'b'` gives `jsonb`.
  - The items of a list of scalars: `jsonb_array_elements_text(words)` gives one row of text for each item. Add `WITH ORDINALITY AS i (item, n)` and `ORDER BY n` to keep the order of the list.
  - The items of a list of structs: `jsonb_array_elements(variants) AS v` gives one `jsonb` row for each item, and `v->>'gtin'` reads its field.
  - One item, from 0: `words->>0`. The number of items: `jsonb_array_length(words)`. Whether a list of strings has an item: `words ? 'a'`.
- A null item of a list and a null field of a struct stay inside the value as a JSON `null`, which `->>` and `jsonb_array_elements_text` give as SQL `NULL`. The column is SQL `NULL` when the field itself is null or missing, and on each row that loaded before the stream gained the field, but a field that comes back can show its [stored values](#kept-columns). An empty list is `[]`, not `NULL`.
- The values inside a nested column keep their JSON form. An `int64`, a `decimal`, a date, a time and base64 bytes are the text that the source sent, so a reader casts them: `(exact->>'big')::bigint`, `(exact->>'price')::numeric(38,10)`, `(times->>0)::timestamptz`, `decode(blobs->>0, 'base64')`.
- `marts.catalog` shows the [recorded shape](./CONTEXT.md) of a nested column as its `data_type`, such as `text[]`, `integer?[][]` or `struct(city text, floor integer?)`, where `?` marks a part that may be null. An open object is `json`.
- A nested column cannot be a key (`src/postgres-column.ts`).
- ISO dates count years astronomically, and Postgres does not. Thus the year `0000` loads as `0001 BC`, which is the same day. Each other year is written as it is given. This is true for a `DATE`, `TIMESTAMPTZ` or `TIMESTAMP` column. Inside a nested column the ISO text stays, and Postgres refuses to cast a date of the year `0000` (`22008`).
- Explicit columns are `columns.text`, `integer`, `real`, `boolean`, `date`, `timestamp` and `blob(field)`, with `.notNull()` and `.primaryKey()`. `columns.int64(field)` is a `BIGINT` that loads decimal text exactly, and `columns.localTimestamp(field, precision)` is a `TIMESTAMP` for SQL Server's `datetime2`, by the rows of the table above: a precision past 6 loads as text.
- A plain `blob()` stores `BYTEA`, and `text().from(file).parse(parser)` stores the parsed text as `TEXT`. See [files](#files).
- Table, view and column names follow the [naming rule](../../elt/README.md#names). Postgres compares names with their case, keeps 63 bytes of a name, and reserves `loaded_at`, `committed_in`, `replaced_in` and the system column names `xmin`, `xmax`, `cmin`, `cmax`, `ctid` and `tableoid`. The naming rule turns a field `_elt_row_hash` into `elt_row_hash`, so no field takes that name.

Give the explicit columns as the second argument of `table`. The function gets a `PostgresColumns` and returns the `PostgresColumn` of each field (`src/pass-status.test.ts`):

```ts
const bookings = destination.table('bookings', (columns) => [
  columns.int64('id').primaryKey(),
  columns.localTimestamp('start', 3),
  columns.localTimestamp('exact', 7),
]);
```

- A table with explicit columns must have at least one. An empty list throws a `TypeError` (`src/postgres-table.ts`).
- Each explicit column needs the `description` of its field in the stream, or the declaration of the copy fails.

## Files

Postgres takes the same `text().from(file).parse(parser)` and `text().from(file.store(storage))` declarations as SQLite. See [stored files](../../elt/README.md#stored-files-and-document-parsing) in elt.

- Parsed content is `TEXT`, and so is the ref of a stored file.
- A plain `blob()` column stores an inline `BYTEA` value.

`destination.files()` gives a [database file storage](../../elt/README.md#files-in-the-database): a copy gives it to `.store()`, and a `DocumentText` reads each file from it. Make one and dispose it after the last run that uses it: `await using files = destination.files()`, then `.store(files)` and `new DocumentText({ parser, files, column })`.

- The table is `_warehouse._elt_files`, which readers of `marts` do not see ([ADR 0010](./docs/adr/0010-readers-look-in-marts-and-elt-keeps-its-tables-in-warehouse.md)): `"scope" TEXT`, the SHA-256 of the scope; `"name" TEXT`, the SHA-256 of the bytes and the short source extension; `"n" BIGINT`, the place of the chunk from 0; and `"bytes" BYTEA`, at most 4 MiB. The key is `("scope", "name", "n")`. The table is in the [warehouse declaration](#apply-the-warehouse); the storage checks it on its first call.
- The ref is `<scope hash>/<name>`. The comment of the ref column begins with the `reference` of the storage: "Name of a copy of the source file bytes in table _warehouse._elt_files of this database: the SHA-256 of its scope, a slash, and the SHA-256 of the bytes with a short source extension. Kept only while a row references it. Not the source file name, a URL or extracted text."
- The storage holds one session of its own (`application_name` `elt-files`) from its first call to its dispose, and checks the table when it connects. A statement that a stop canceled, and whose cancel gets no answer within 1 second, closes that session, and the next call connects again. Calls that run at the same time share the session, which pipelines their statements. When the storage closes that session, each other call on it fails as `transient`. When the cancel of a stopped call hits the statement of another call, that statement runs again. The dispose waits for the calls that run, and closes a session that still connects. Each statement is of fixed text, so the session prepares it once.
- A file of one chunk is one `INSERT … ON CONFLICT ("scope", "name", "n") DO NOTHING` under the name of its bytes. A longer file writes its chunks under a pending name, and one `UPDATE` renames them when the scope has no file of that name. Each statement commits on its own, before the rows that name the file commit. The reconcile keeps each file that a row of the target, of its history or of the hidden target of a reload names.
- A ref that the table does not hold fails the row of a `DocumentText` with `Table _warehouse._elt_files has no stored file <ref>. Reload the copy that stored it to store the file again.`, unless the row has a text that the same parser made ([elt ADR 0053](../../elt/docs/adr/0053-a-computed-refresh-keeps-an-output-whose-input-its-rule-cannot-identify-now.md)). A role without a privilege (`42501`) is a `config` failure, as for the destination.

## Descriptions

Sources describe their data with the `description` of JSON Schema: at the root for the meaning of the source record, and on each property for the meaning of the field, its nulls, its units and its relations in the source. These descriptions belong to the source. They hold no names of destination tables. Notes describes its five streams and their fields in this way.

- Each Postgres copy publishes those descriptions as native table and column comments.
- Inferred columns and explicit columns keep the descriptions of their fields. A column that the copy leaves out gets no comment.
- The table comment tells the meaning of the source record apart from the modes of the copy: the extraction and load modes, an append history where source identities can repeat, and the keys and conflict rules of deduplication.
- Text from a file names its parser.
- `loaded_at` tells of the load that last wrote the row. It does not tell of a change in the source or of the health of a sync.
- The first commit of a stream writes the comments, and each later load replaces them. A property description that you remove clears its old column comment. A [kept column](#kept-columns) keeps its last comment in the raw table.
- Descriptions must be strings with no NUL and no malformed Unicode. The destination checks them before it opens storage. The native `format` of Postgres quotes the names and the text.
- Read comments with `obj_description` and `col_description`, or with a catalog view over them.
- A view that changes the meaning of a field must describe that new meaning itself.
- The status of a sync and the coverage of an extraction are data of the run, not comments of the schema.

## Locks and commits

A run holds one connection to the database. It takes no lock of the schema but one: at its first operation, its checkpoint store takes the lock of `@zukhruf/schema-drift` while it provisions the two checkpoint tables. Its first commit into a table, and the commit that completes a reload, also lock the row of the writer of that table. Loads into different tables of one database run side by side, and the [checkpoints](#checkpoints) fence the older of two runs of one copy. See [ADR 0003](./docs/adr/0003-a-load-takes-no-schema-lock.md).

- The host makes `_warehouse`, `marts` and the tables that all loads share, such as `_warehouse._elt_writers` and `_warehouse._elt_reloads`, when it applies the [warehouse declaration](#apply-the-warehouse). A load only checks them. Its checkpoint store makes the two shared checkpoint tables, `_warehouse.zukhruf_checkpoints` and `_warehouse.zukhruf_checkpoint_states`, at its first operation ([checkpoint ADR 0021](https://github.com/JanuaryLabs/zukhruf/blob/main/packages/checkpoint/docs/adr/0021-the-store-provisions-its-two-tables-at-its-first-operation-and-keeps-their-rows.md)); connections that load into one database can start together.
- While its derived datasets refresh, a run or a watch holds one session more in each of their databases (`application_name` `elt-derived`), beside the session of the refresh itself. It opens at the first dataset and closes after the last of the refreshes that follow each other. It holds no transaction between its statements, and after 60 s with no statement it closes until the next one. Count it in the `CONNECTION LIMIT` of the role.
- Postgres refuses two sessions that make one object of one name at the same moment, with `23505`. Thus the publication and the withdrawal of a [view](#declare-a-view) take the advisory lock of `marts`.
- A clear, and each refresh of a computed dataset that compares its rows with its inputs, take the advisory lock of that dataset while they bring its tables to their declaration and remove rows. Thus two of them on one dataset do this one after the other, and two on different datasets do not wait for each other.
- As in the Postgres destination of Airbyte, no transaction stays open between commits. Thus the read of the source holds no locks on the targets and keeps nothing from vacuum, however many tables a run loads. See [ADR 0002](./docs/adr/0002-no-transaction-stays-open-between-commits.md).
- The prepare of a stream checks the stored table, evolves one that does not fit, unless the load reloads it (see the shape changes below), and makes the stage of the stream. Thus a run that fails before the first commit of a stream leaves no row of that stream, but an evolved table and its reader view stay. An overwrite that fails leaves the old table whole (`src/kept-columns.test.ts`).
- Each stream stages its operations in a `TEMP` table that only its session sees, and commits them at its own checkpoints. Each commit is one short transaction.
- The load holds its connection as a reserved connection of postgres.js (`sql.reserve()`), from its start until it is disposed. postgres.js does not replace a reserved connection. Thus, when the session ends, for example because Postgres restarted, each statement after it fails with `57P01` or `CONNECTION_CLOSED`, which are `transient`, and no statement runs on a new session without the stages. `run()` and a watch then load the failed streams again from their committed checkpoints ([elt ADR 0043](../../elt/docs/adr/0043-a-transient-failure-is-retried-by-run-and-by-a-watch-and-a-system-failure-fails-at-once.md)). See [ADR 0016](./docs/adr/0016-a-pass-holds-one-reserved-connection-so-a-lost-session-fails-the-pass.md).
- Each statement, and each fetch of a cursor, has 120 s on the clock of the client (postgres.js `query_timeout`). When the network path goes silent, for example because the client moved to another network, the statement fails with `QUERY_TIMEOUT` after those 120 s and the 5 s that postgres.js waits for an answer to its cancel, and a fetch fails with `CONNECTION_DESTROYED`. The session of the file storage waits 1 s for that answer. Both are `transient`, so `run()` and a watch try the pass again. A URL that names `query_timeout`, such as `?query_timeout=30`, sets another limit. See [ADR 0019](./docs/adr/0019-a-statement-ends-within-a-time-limit-so-a-silent-network-path-fails-the-pass.md).
- A pass that the signal of its run stops ends within 8 s, also in the middle of a large file and over a link that went silent. When the link does not carry the record of its end in that time, the attempt stays `running` until Postgres sees that the session ended, and the next pass records it as `failed`. This is also so when the source needs more than 8 s to end after the stop. A run or a watch that is stopped while its history installs ends within the same 8 s and records no attempt. See [ADR 0022](./docs/adr/0022-a-stopped-pass-ends-within-eight-seconds-over-any-link.md).
- Each statement of a pass stops when the signal of the pass aborts: postgres.js cancels the statement that runs, also one that waits for a lock, its transaction rolls back, and no other statement of the pass starts. The ROLLBACK, the drop of the stages of a stream and the close of the load run after the abort. The pass rejects with the reason of the signal, and the sync history records it as `cancelled`. Each statement of a refresh of a computed dataset or a view stops the same way when the signal of the refresh aborts, also the read of the inputs of a computed dataset; a stopped refresh writes no status, so `marts.derived_status` keeps what the refresh before it left. See elt's [ADR 0050](../../elt/docs/adr/0050-a-destination-stops-its-statements-when-the-signal-of-the-pass-aborts.md).

Each commit:

- Operations get to the stage in batches of at most 1000 rows or 16 MiB. Each batch goes as one JSON parameter and is cast for each column, so large text and binary values travel a few at a time. The parameter is sent as `text`, the type that its cast gives it, so the batch goes out with the other statements of the commit, with no wait for Postgres to describe the statement first.
- A record that is too large to send alone, past the longest string of V8 or the largest message of Postgres (1 GB), fails its stream. The error is a `RangeError` that names the table, a column and the key:
  - When the text of one nested value is longer than one string of Node.js can hold, the error names its column (`src/nested-values.test.ts`).
  - When the whole row is too large, the error names the column of the largest string. This check does not measure a nested column, so the column that it names can be a small one while a list takes the space (`#serialize` in `src/postgres-writer.ts`).
- Postgres holds at most 268,435,455 bytes of items in one `jsonb` array. A list past that limit fails the copy with SQLSTATE `54000` and the message `total size of jsonb array elements exceeds the maximum of 268435455 bytes`, which names no column and no key. A run on Postgres 18.7 gave this error for a list of 300 strings of 1 MiB.
- A commit with its checkpoint waits four times for Postgres on a warm session: for the fence of the checkpoint, for the numbering with the last rows of the stage, for the merge with the writes of the checkpoint, and for the `COMMIT`. The statements of the merge go out together, and a failure of one of them fails the copy with its own error, not with the `25P02` of the statements after it. See [ADR 0017](./docs/adr/0017-a-stream-commit-sends-its-merge-with-the-checkpoint-writes-and-waits-four-times.md).
- The first commit of a stream makes its table, comments, index and reader view, and records its writer.
- A commit merges the stage of one stream into its table, by the dedup policy of the copy. Under `replace`, the result is the same as when the operations apply one at a time: a staged `DELETE` removes its key, only the records after the last `DELETE` of a key count, and the last record wins. Under `cursor_newer`, the records and deletions of a key compete by cursor: the greatest cursor wins, and the first one staged on a tie. A deletion that wins removes the stored row only when its cursor is greater than the cursor of the row, as a record replaces the row only then ([ADR 0032 of elt](../../elt/docs/adr/0032-a-deletion-older-than-the-stored-row-deletes-nothing.md)). Text cursors compare by bytes (`COLLATE "C"`), not by the collation of the database.
- Each row has `loaded_at` (`TIMESTAMPTZ`), the time on the clock of the pipeline when the load that wrote its values opened. A deduplicating load or an overwrite that brings the same values again leaves the row, its `loaded_at` and its `committed_in` as they are.
- Each row has `_elt_row_hash` (`TEXT`), the SHA-256 of its values, which the load computes as it stages the row. A null value does not count, so a column that the stream adds makes no new version. A nested value counts as its canonical JSON text, whose keys are sorted at each depth, so the same object with its keys in another order makes no new version. A list with its items in another order does (`src/nested-values.test.ts`).
- Each row has `committed_in` (`INTEGER`), the number of the commit that last wrote it. See [commit numbers and positions](#commit-numbers-and-positions).
- An overwrite replaces the rows of the table by difference, with `DELETE`, not `TRUNCATE`, at the commit of its stream: each stored row that no staged record matches by `_elt_row_hash` goes, each record that no row matches enters, and each row that matches stays as it is. Two identical rows match as a multiset, so a keyless overwrite that sends one of them again removes only the other. The exclusive lock of `TRUNCATE` would block readers until the commit ends. Until then, readers see the earlier load. A [reset](../../elt/README.md#resets) deletes its scope in the same way. See [ADR 0004](./docs/adr/0004-an-overwrite-deletes-rows-and-does-not-truncate.md).
- Deduplication upserts on a unique index that is named after the table and the key (`_elt_dedup_<hash>`). Postgres makes the index one time, and makes it again only when the key changes. A load that replaces the rows makes the index after it removes the rows that leave.
- The writer of each table is in `_warehouse._elt_writers`, by the [target ownership](../../elt/README.md#target-ownership) rule. The first commit of a load, the commit that completes a reload and a clear each hold the row of the writer to the end of their transaction. Thus two of them on one table run one after the other, and two on different tables do not wait for each other ([ADR 0003](./docs/adr/0003-a-load-takes-no-schema-lock.md)).

Shape changes:

- When the columns, types, [recorded shapes](./CONTEXT.md) or `NOT NULL`s of a stored table do not fit the stream, or its reader view does not show exactly the columns of the stream, the load [evolves it](../../elt/README.md#shape-changes) in place before it reads. An overwrite does not evolve it but reloads it, as the last bullet of this list tells. `ALTER TABLE` adds a nullable column, drops no column that the stream lost (see [kept columns](#kept-columns)), and converts a scalar column with a new scalar type `USING column::type`. A column that is `NULL` in every row takes any new type with no cast (`USING NULL`). Before the conversion, each stored value that is not null must cast back to itself (`column::type::old IS DISTINCT FROM column` finds none), so `1.5` in `double precision` fails the load to `bigint`, naming the column, and `2` converts. A conversion from `text` is the parse that the load applies to each new value, so the conversion itself refuses a value it cannot parse. It keeps `NOT NULL` and the primary key on the explicit key columns of the target, and moves the key when they change. The reader view is made again over the result.
- The load never converts a nested column whose shape changed, a scalar that became nested, or a nested column that became a scalar. Examples are a list whose items become text, and a struct that gains a field, also one that may be null. While a row holds a value of the column, the copy fails with a `StoredRowsRefusedError` that gives both shapes, such as `column part is integer[] in the table, and is text[] in the stream`, and the rows and the checkpoint stay. [Clear](../../elt/README.md#target-ownership) the copy to load it again. When the column is `NULL` in every row, it takes the new shape, and the rows and the checkpoint stay (`src/nested-values.test.ts`). This bullet and the next are about a column that never left the stream: a [returning column](#kept-columns) with another type or shape starts empty, so no stored value refuses it.
- Two kinds of copy load a changed shape with no clear. An overwrite replaces its rows, so nothing refuses it. A stream that declares `listsEveryRow` reloads once from its upstream into a hidden table, as for a value that a new type refuses, unless its copy loads with `append` (`afterRefusal` in elt's `reload-mode.ts`).
- The change waits at most 3 seconds for readers to let go. Otherwise it fails the copy until the next run, with the lock timeout (`55P03`), which refuses no stored row.
- A value that does not convert, or rows that repeat a new key, fail the change. The table stays as it was.
- A stream that declares `listsEveryRow` ([ADR 0052](../../elt/docs/adr/0052-a-stream-whose-every-sync-lists-every-row-declares-it-so-a-destination-can-load-it-again-from-its-upstream.md)) does not fail on a value that the new type refuses, unless its copy loads with `append`, whose table keeps the rows of past syncs that the upstream may no longer hold. The change runs in a savepoint, and when the new type refuses a stored value (a cast that would change it, or SQLSTATE `22P02`, `22003`, `22007`, `22008`, `22009`, `22023` or `42846` from the cast, such as `22023` for a time zone that Postgres does not know), the savepoint undoes it and the load reloads the stream into a hidden table, as an overwrite does. The checkpoint of every partition resets, so the source sends every row again, and each file again, and when the stream ends with no failure, the hidden table is swapped in. Rows that repeat a new key (`23505`), a null under a new `NOT NULL` (`23502`), or a value that a `CHECK` of the host refuses once the conversion checks it again (`23514`), fail the copy of every stream, since a reload would meet them again. Any other error of the change refuses no stored row and fails the copy as it is, with its own failure type, such as the lock timeout (`55P03`) or an object of the host that the change cannot drop (`2BP01`). A stored table whose rows fit evolves in place and keeps its checkpoint.
- The views that read the table, its history or its reader view, also views that elt did not make, read the table again after the change, with their owners, options, comments and privileges. A view that does not fit the change, such as one that reads a column of the reader view that the stream lost, fails the change, and the error names the view. See [ADR 0006](./docs/adr/0006-a-change-of-a-table-makes-the-views-over-it-again.md).
- A [reset](../../elt/README.md#resets) of the full stream, or an overwrite whose stored table does not fit, reloads into a hidden table `_elt_next_<hash>`. The first commit of the reload makes it. When the stream ends with no failure:
  - If the stored table still has the stream's shape, also with [kept columns](#kept-columns) beside it, the load changes it in place, by difference: each row that the hidden table has again stays, with its commit and its `loaded_at`; each other row goes into the history; and each new row enters. The table keeps its indexes, its triggers and the views that depend on it.
  - If not, the load swaps the hidden table in, also with a wait of at most 3 seconds. When each change of type is a [widening](./CONTEXT.md) and no nested column changes its shape, the history keeps every row of the old table. Otherwise it keeps none of them, because the commit expires each position before it (see "The history of a table" below). The swapped-in table has only the columns of the stream, so each kept column, and each column that a host added, goes. A foreign key of another table that references the raw table fails the swap with `2BP01`, and the copy fails until you remove the foreign key (a run on Postgres 18.7). A view that reads a column of the raw table that the swap leaves behind fails it too, and the error names the view (`rebindDependents` in `src/postgres-dependents.ts`). The swapped-in table and its reader view keep the privileges of the old ones, and the views over them read the new table, as for a change of shape.

### Kept columns

A [kept column](./CONTEXT.md) is a column that the raw table stores and the stream no longer has. A load that evolves the table, or that writes into a table that fits, does not drop it; only the swap of a [reload](#locks-and-commits) leaves it behind. See [ADR 0006 of elt](../../elt/docs/adr/0006-a-stream-whose-fields-change-keeps-its-rows-and-its-checkpoint.md). The Postgres destination of Airbyte [removed its own drop](https://github.com/airbytehq/airbyte/pull/82273) on 2026-08-05. The tests are in `src/kept-columns.test.ts`, unless a bullet names another file.

An overwrite does not evolve its table (runs on Postgres 18.7 showed both cases):

- **When the stored table does not fit the stream**, for example because the stream lost a column in this run, the overwrite swaps in a table with only the columns of the stream. The lost column, each kept column and each column that a host added go.
- **When the stored table fits**, the overwrite changes the rows in place. A column that an earlier load kept, or that a host added, stays.

The rest of this section is about a copy that evolves its table, such as one that loads with `append` or `append_dedup`:

- **While the column is away**, the reader view does not show it. A reader that names it there gets the error `42703` (a run on Postgres 18.7). A view that reads it from the raw table keeps working (`src/dependent-views.test.ts`).
- **A row that a load writes again** holds `NULL` in the column, and the [history](#commit-numbers-and-positions) keeps the value that it had. Each other row keeps its value.
- **A returning column** is a kept column that the stream has again, under the same [stored name](../../elt/README.md#shape-changes). With the same type and shape, readers see its stored values again. With another type or shape, the load drops it and adds it empty, so no old value fails the copy. When the reader view is missing, the load cannot know that the column was away, so it converts the values as for a column that never left.
- **A foreign key of another table that references the column** does not fail the copy while the column is away. When the column comes back as another type, the drop fails the copy with `2BP01` until you remove the foreign key (`src/exact-cast.test.ts`).
- **A plain column that a host adds** to the raw table stays too, and holds `NULL` in a row that a load writes again.
- **A generated or an identity column that a host adds** is not a kept column: it stays, and no load writes to it. It has two limits, which a run with `append_dedup` on Postgres 18.7 showed. Each run fails until the host drops its column:
  - A stream field with the name of the host's column fails with `42701`, `column "line" of relation "raw_items" already exists`.
  - A generated column that reads a stream column stops a change of that column: a new type fails with `0A000`, and a return as another type fails with `2BP01`.

To remove a kept column by hand, run this transaction after a load has made the reader view without the column, and while no pass runs, because a pass that runs can still write `NULL` to the column:

```sql
BEGIN;
UPDATE _warehouse.raw_items SET _elt_row_hash = NULL WHERE note IS NOT NULL;
ALTER TABLE _warehouse.raw_items DROP COLUMN note;
COMMIT;
```

While the reader view or another view reads the column, Postgres refuses the `DROP COLUMN` with `2BP01`, and the transaction rolls back the `UPDATE` too. An `UPDATE` that you send on its own stays committed. Runs on Postgres 18.7 showed this and the facts that follow (#11003).

The `UPDATE` is for a column that comes back later. A row that no load wrote again while the column was away can keep a [row hash](./CONTEXT.md) that counts the removed value. Without the `UPDATE`, when the source sends the same row again with the column, an `append_dedup` load with no open reload succeeds but skips the row, and the column stays `NULL` in it. A later `RESET` of the whole stream, or a later overwrite of a table that fits, does not repair the row either while the source sends the same values.

A record with a changed value can repair the row, also without the `UPDATE`:

- **An `append_dedup` load with `replace`** and no open reload repairs it when any value of the record differs.
- **An `append_dedup` load with `cursor_newer`** and no open reload repairs it when the record has a greater cursor. With the same cursor, the load skips the record, also when another value differs.
- **A `RESET` of the whole stream, or an overwrite of a table that fits**, repairs it when any value of the record differs, with each dedup policy, also when the cursor is the same.

With the `UPDATE`, the copy decides when the values come back:

- **`append_dedup` with `replace`** and no open reload: when the source sends the same row again.
- **`append_dedup` with `cursor_newer`** and no open reload: when the source sends the row with a greater cursor. The same row with the same cursor leaves the column `NULL`. `cursor_newer` is the default for a stream that does not define its own cursor.
- **A `RESET` of the whole stream, or an overwrite**, writes the value of each row that it sends, with each dedup policy.
- **An `append` load** never compares the row hash. It adds each record as a new row with its value, and the old rows keep `NULL`, with or without the `UPDATE`.

Also know these facts:

- **A reload of the whole stream that opened while the column was away**, and that is still open when the column comes back, ends in a swap. The new table has the values that the source sent, with or without the `UPDATE`.
- **The values that only the raw table held are gone**, also for earlier positions. The [history](#commit-numbers-and-positions) keeps its own column.

## Commit numbers and positions

Each commit has a number. One numbering orders the commits of the whole database, so a reader such as eca reads the whole warehouse at one position, as a Kafka consumer reads up to the last stable offset.

- The numbering is in the schema `_warehouse`, beside the [sync history](#sync-history). The host makes its tables when it applies the [warehouse declaration](#apply-the-warehouse), and a load or a clear only checks them. The first load writes the row of `_warehouse._elt_epoch`.
- `_warehouse._elt_commits` has one row for each commit: its `number`, its `load` and its `committed_at`. The sequence `_warehouse._elt_commit_numbers` gives the numbers. A commit takes its number at its start, so two commits that run at the same time can end in a different order than their numbers.
- `_warehouse._elt_loads` has one row for each load: its `connector` (the name of the connection) or its `dataset` (the name of a computed dataset), its `opened_at`, and its `closed_at`, which is null while the load is open. A load of a connection opens when a pass starts to load, and closes when the pass ends; a load of a dataset is one refresh. When a load opens, it closes each load of the same connector or dataset that is still open: the process of that pass or refresh ended first, for example because it was killed. A closed load cannot commit: a commit locks the row of its load (`FOR SHARE`), so a close at the same time waits for the commit, or makes it fail.
- A clear that empties a table is a load of one commit, in the same transaction. It does not close the open loads of its connector.
- After the copies, a clear removes the rows and parts of a [computed dataset](#declare-a-computed-dataset) whose input is gone or changed, in one commit that expires each position before it, so its history keeps none of them. It asks the rule for nothing ([ADR 0063 of `@eltjs/elt`](../../elt/docs/adr/0063-a-clear-removes-what-the-derived-datasets-made-of-the-rows-it-removes.md)).
- A commit into a [hidden table](./CONTEXT.md) shows nothing to readers. When the stream ends, one more commit gives the rows to the table with its number, and readers see them from that commit on.
- A change of shape that casts a column, or that makes a [returning column](#kept-columns) again with another type or shape, is a commit of the load too. The row hash of each row that it changes becomes null. When each change of type is a [widening](./CONTEXT.md) and no nested column changes its shape, the history keeps each of these rows as it was. Otherwise the history keeps none of them, because the commit expires each position before it (see "The history of a table" below). A change of type that the history cannot follow by a [widening](./CONTEXT.md), or a changed shape of a nested column, is a commit of the load too, even when it changes no row. When a load evolves the table, a column that leaves the stream takes no commit number and changes no row.
- A null row hash equals the hash of no record, so a load can write the row again also when the source sends the same values. Runs on Postgres 18.7 after such a change of shape showed when:
  - An `append_dedup` load with `replace` and no open reload writes the row again when the source sends it. With `cursor_newer`, it does so only when the record has a greater cursor. With the same cursor, the row stays as it is, and a returning column of another type stays empty in it.
  - A `RESET` of the whole stream, or an overwrite, writes each such row that it sends again, with each dedup policy.
  - An `append` load adds a new row, and leaves the old one as it is.
- `_warehouse._elt_epoch` keeps the epoch, an id that names the numbering, and `min_valid`, the oldest commit that a reading can read as of. A new database, or a database whose `_warehouse` was dropped, starts a new epoch, with `min_valid` 0.
- `await destination.positions(after?)` gives the positions of the database after the position `after`, in ascending order, or all positions. A position is `<epoch>:<number>`. It names the last commit of a closed load, when no other load has commits before and after it, so a reader there sees no part of a pass in the database. The list starts at `min_valid`. When `after` is of a different epoch, is after the newest settled commit, or is before `min_valid`, it gives `{ expired }` with the reason. A string that is not a position throws a `TypeError`. A database with no numbering has no positions.

How a reader knows which numbers are done:

- Commits run side by side, so a number can still be in flight while a higher one has committed. Each commit holds a transaction lock on its number (`pg_advisory_xact_lock`) until it ends. The newest settled commit is the highest number below the first number whose lock is still held. Numbers of commits that rolled back are gaps that the reader skips. This is the high-water mark of event stores, and no commit waits for another.
- Postgres releases the locks of a transaction after its commit is visible to new snapshots. Thus the reader finds the high-water mark first, and then reads `_elt_commits` and `_elt_loads` in a `REPEATABLE READ` snapshot. `pg_locks` is not part of a snapshot, so the other order could show a commit at or below the mark that the snapshot does not see.
- A commit takes its number and then its lock, in two steps. A reader that looked between them would pass the number. Thus each commit holds a shared lock (`pg_advisory_lock_shared`) across the two steps, and a reader holds the same lock alone while it reads the last number taken and the locks held. This is a readers–writer lock with the commits as the many readers.

The history of a table:

- `_warehouse._elt_history_<hash>` keeps each row that a commit replaced or removed, with `replaced_in`, the number of that commit, as a SQL Server temporal table keeps its history beside the current table. The writes that keep rows are a deduplicating upsert that changes the values (behind the same cursor guard), a staged `DELETE`, the end of the reload of a reset partition, an overwrite, a reload, and a change of shape. `_warehouse._elt_reloads` names the partitions of each open reload of a reset partition. A write into a hidden table keeps nothing, because no reader saw its rows.
- `clear()` forgets the rows that it removes. Its commit C sets `min_valid` to C, if it is higher, with `expired_by` `clear`, and the history of the cleared table deletes each of its rows, with the stored files that only they refer to. A reading or `positions(after)` before C gives `{ expired }`, with the reason that a clear forgot the rows of its table. The history of another table keeps its rows with `replaced_in <= C` until its next commit or the retention deletes them; a reading skips them, as for a change of type.
- Each column of the history has the type and the recorded shape of the table's column of the same name. It takes each new column of the table, and it has each kept column. A column that the table loses, by the swap of a reload or by hand, stays in the history with its last type and shape.
- When a change of shape, or the swap of a reload, gives a column of the table another type or shape, the history changes its column in the same commit. This includes a [returning column](#kept-columns), and a column that the table lost and a later change adds back, with another type or shape. Delta Lake, Iceberg, BigQuery and Snowflake change a type in place only when the change is a widening, and they read the past with its own schema, which one Postgres view cannot do. The destination follows the same rule:
  - A widening maps each old value to one new value exactly, with no loss: any scalar type to `text`, `bigint` to `numeric`, and `date` to `timestamp without time zone`. The history casts its column with the same cast (`USING column::type`), and each position stays readable.
  - Any other change, such as `text` to `bigint`, or `double precision` to `bigint`, acts as a rewrite. So does each changed shape of a nested column, whose type stays `jsonb`, also when the column is `NULL` in every row of the table. `bigint` to `double precision` is not a widening, because above 2^53 it loses digits. The commit E of the change sets `min_valid` to E, if it is higher. The history of the table deletes each row with `replaced_in <= E`, which only positions before E read. No row is left, so its column takes the new type with no cast. A reading or `positions(after)` before E gives `{ expired }`, with the reason that a commit changed the type of a column, also for a changed shape. Each position from E on reads exactly. The history of other tables keeps its rows with `replaced_in <= E` until a retention deletes them.
- A file in a file storage (`.store(files)`) that a row of the history refers to stays while the row stays.

Retention:

- `new PostgresDestination({ url, retention })` sets how long the history keeps a position readable, as a `Temporal.Duration`: 30 days unless set, as Delta Lake keeps its log. A negative one throws a `RangeError`.
- When a commit takes its number, let W be the newest position at or below the newest commit older than the window. The commit sets `min_valid` to W, if it is higher. W is a position, not a commit, so a pass that stays open longer than the window keeps the position before it readable.
- When the commit moves `min_valid`, it also deletes each row of `_warehouse._elt_commits` with a number less than W, and each closed load of `_warehouse._elt_loads` that has no commit left. W is a position, so each load with a commit before W ends at or before W. The row of W stays, because a reading as of W gives its `committed_at`. A `committed_in` of a row is only compared with numbers, so it needs no row in `_elt_commits`. An open load stays, also when it has no commit yet. The row of `_elt_epoch` stays locked until the commit ends, so a commit at the same time that read an older `min_valid` does not move it back.
- In the same commit, the writer deletes each row of its table's history with `replaced_in <= min_valid`. The history of another table deletes its rows at that table's next commit; until then a reading skips them, because no position at or after `min_valid` reads them.
- A reading or `positions(after)` before `min_valid` gives `{ expired }`, with the reason that names the retention, or the change of type, that set it last.
- One numbering serves every destination of the database, so the shortest retention among them decides for all readers.

A reading as of a position:

- Each [reader view](#reader-views) reads its table as of the position that its transaction sets in `elt.position`: the rows of the table with `committed_in <= P`, and the rows of the history with `committed_in <= P < replaced_in`. A session that sets nothing reads the table as it is now, and no row of the history. A view built on a reader view, such as a [view](#declare-a-view) in `marts` or a view of the host in another schema, reads as of the same position. A read makes no object.
- `await destination.reading(position?)` opens its own session and gives `{ sql, position, at }`, or `{ expired }`. Dispose it with `await using` to end the session. It takes the high-water mark, then begins `REPEATABLE READ READ ONLY`, so no commit after it opens shows. With no position, it reads the newest position. Below the newest commit that its snapshot sees, it sets `elt.position` for its transaction. `at` is when the commit of the position was made.
- A position of a different epoch, past the newest settled commit, or before `min_valid`, gives `{ expired }`. A number that is not a position, such as a commit inside a pass, and a string that is not a position, throw a `TypeError`.
- The [sync history](#sync-history) keeps no row versions. A reading below the newest commit fails each of its views in `marts`, with the message that it cannot be read as of a position. The tables in `_warehouse` read as they are now.
- A raw table in `_warehouse` reads as it is now. Read through the reader view.

## Apply the warehouse

`warehouse` is the declaration of `@zukhruf/schema-drift/postgres` of each object whose shape no stream decides: the schemas `_warehouse` and `marts`, the tables of the sync history and of the numbering, `_warehouse.derived_status`, `_warehouse.derived_lineage`, the tables of the writers, of the reloads, of the recorded shapes (`_warehouse._elt_shapes`) and of the files, and the `marts` views of the sync history and the catalog with their descriptions. Its ledger is in `_warehouse`.

- The host applies it before the first pass, and again after each upgrade of elt-postgresql: `warehouse.apply(postgresSession(sql), { rows })`. `rows: 'keep'` keeps the rows of a stale table; `rows: 'replace'` makes it again, empty.
- A load, `install()`, a clear, the file storage and a view's refresh only check it, and throw `SchemaDriftError` that names each missing or stale object. They run no DDL on these objects.
- Thus, in a warehouse that lacks a declared table, such as `_warehouse._elt_shapes`, each pass fails with a `SchemaDriftError` that names the table, until the host applies `warehouse` again. That apply, with `rows: 'keep'`, keeps the rows of each stream (`src/warehouse.test.ts`).
- The apply makes `_warehouse._elt_shapes` empty: it records no shape for a list or an object that a table already stores. While a row holds a value of such a column, each load of its copy fails with a `StoredRowsRefusedError`, such as `column part is jsonb with no recorded shape in the table, and is integer[] in the stream`, until you clear the copy (`src/nested-values.test.ts`). No clear is necessary when the column is `NULL` in every row, when the copy overwrites its table, or when the stream declares `listsEveryRow` and its copy does not load with `append`. See [shape changes](#locks-and-commits).
- The tables, reader views and indexes of each stream are the destination's own output: a load makes them.
- The first load writes the epoch of the numbering, so a warehouse made again by `rows: 'replace'` starts a new epoch, and the positions of the old one expire.

## Checkpoints

The destination keeps the [checkpoints](../../elt/README.md#checkpoints) of its incremental copies in `_warehouse.zukhruf_checkpoints` and `_warehouse.zukhruf_checkpoint_states` of a `CheckpointStore` of `@zukhruf/checkpoint` over a `PostgresDatabase` of `@zukhruf/database/postgres`, on the reserved connection of each load. The store makes the two tables at its first operation. See [ADR 0013](./docs/adr/0013-the-checkpoints-are-kept-on-the-connection-of-the-load.md).

- The store's transaction is the load's: `BEGIN` and `COMMIT` on that connection. A stage's merge runs in the write of the checkpoint commit, so its rows and its checkpoint commit together, exactly once. A failed commit lets go of the gate of the commit numbers, as a commit of the load does.
- The session prepares each statement of the store and of the declaration check at its first run. A later run, such as the fence and the position of each commit, does not wait for Postgres to describe the statement.
- No lock keeps a copy. A second run of a copy claims its checkpoint, and the older run's next commit throws `CheckpointFencedError` and writes nothing.
- `pipeline.reset` and `pipeline.clear` open the store on a connection of their own.
- A connector cannot be reset by a drop of a schema. A [clear](../../elt/README.md#target-ownership) forgets the rows that it removes, and `nx run infra:reset` resets the warehouse.

## Reader views

Each target has one reader view. `destination.table(name)` gives its name, the reader name: the load shows the raw table `_warehouse.raw_<name>` as the view `marts.<name>`, with the external schema of the stream, its columns and `loaded_at`, and with the comments of the table.

- `committed_in`, `_elt_row_hash` and `replaced_in` are internal: only the SQL of the destination reads them, for the history, the retention, the readings and the difference. The reader view does not show them, now or as of a position. Thus a column that the destination adds for itself changes nothing that a reader sees, as SQL Server hides the period columns of a temporal table that it marks `HIDDEN`. The raw table shows them; readers do not query it.

- The load makes the view in the same commit as its table, so the view exists when the table exists. It follows inserts, updates and deletes, and it is not made again for them.
- The stream needs a JSON Schema `description`, and each column needs one too. File columns and `loaded_at` bring their own, and so does `committed_in` of the raw table. A missing description fails the declaration of the copy before a connection reads.
- `marts` is part of the [warehouse declaration](#apply-the-warehouse), which the host applies, and a load that does not find it throws `SchemaDriftError`. In the [warehouse](../../../infra/README.md), `marts` is part of the contract of the reader, and default privileges make the view readable.
- A load whose table and view fit the stream does not replace the view, because a replace of a view that readers can see would lock them out. It only writes the comments again, which does not block readers.
- The destination takes a view of that name for its own when the view reads exactly the raw table and its [history](#commit-numbers-and-positions), and shows only columns that the raw table stores. So it knows the reader view of the earlier columns of a stream, and makes it again.
- Any other relation of that name is refused before the load reads, and stays as it was. Examples are a view of the host over the raw table alone, and one that reads another table too. The `TypeError` names it (`src/kept-columns.test.ts`).
- Limit: a view of the host that reads exactly those two relations, with only stored columns, is taken for the destination's own. A load can replace it, and a stream column that it does not show counts as a [returning column](#kept-columns) (`src/postgres-reader-view.ts`).
- A table that evolves or reloads gets its view again, as [above](#locks-and-commits).
- The view reads its table and the [history](#commit-numbers-and-positions) of the table as of a position. Each column of the history has the type that the column of the table has now, so the view reads it with no cast.

## Declare a view

```ts
import { PostgresDestination, View } from '@eltjs/elt-postgresql';

const marts = new PostgresDestination({ url });

const unread = new View({
  into: marts,
  name: 'unread_count',
  description: 'How many messages each chat has that the user did not read.',
  columns: {
    chat: 'The chat.',
    n: 'Number of messages that the user did not read.',
  },
  sql: 'SELECT chat, count(*) AS n FROM messages WHERE read = 0 GROUP BY chat',
});
```

Give the view to the pipeline in `derived`. The view is `marts.unread_count`: each view lives in `marts`, and the bare names of its SQL, such as `messages`, are found in `marts` too. Thus the SQL reads the reader views. Name a relation of another schema with its schema, such as `_warehouse.raw_messages`.

- A view that has the name of a reader view of a copy into the database of `into` is refused before the pipeline reads.
- `view.columns` gives the name of each column with its description, as declared. The object is a frozen copy.
- A view names no inputs. Its SQL reads them, as in [elt-sqlite](../sqlite/docs/adr/0001-a-view-names-no-inputs.md).
- The view refreshes after the derived datasets that its SQL reads, wherever they are in `derived` ([elt ADR 0060](../../elt/docs/adr/0060-the-pipeline-orders-its-derived-datasets-by-what-they-read.md)). Postgres tells which ones: the view makes its SQL as a TEMP view in a transaction that it takes back, and reads from `pg_depend` which relations that view reads (`src/postgres-views.ts`). So the name of a CTE is not a read, a name with its schema or in quotes is, and a view of another database is not, whatever its name. A read through a stored view that the pipeline does not declare counts too. While a relation that the SQL reads is not there, the view refreshes after the dataset that makes it.
- A view that calls a function of the host or of an extension cannot tell what it reads, as `SELECT * FROM my_function()`, because Postgres does not say which tables the function reads. A view that reads a foreign table or a table with row level security cannot tell either, because the other server or a policy can read a dataset. Put the datasets that such a view reads before it in `derived`. A function that is declared `IMMUTABLE` reads no table, so a view that calls only such functions tells. Declare a helper so when it uses only its arguments.
- elt cannot see that the view reads a dataset in the cases below. The view can then refresh before the dataset, and a computed dataset that reads the view can keep rows of an earlier refresh.
  - The host replaces a stored view that the pipeline does not declare while the process runs. Start the process again after such a change.
  - The table is read by a function that is declared `IMMUTABLE` and reads it in spite of that, by the function of an operator, a cast or an aggregate of the host, or by a function of Postgres that takes SQL as a text, such as `query_to_xml`.
- The view asks once in a process, because the pipeline keeps an answer that holds all that the view reads. A view that cannot tell asks again at each refresh of the derived datasets, at most three times. A question opens a session of its own. 40 questions took 0.26 s to 0.29 s on a local Postgres 18, beside 2.8 s to 3.9 s for the run with those 40 views (2026-12-28). Each question writes some rows of the system catalogs and rolls them back.
- A question locks the relations of the SQL as a reader does. It waits at most 250 ms for the loads that change them, and then the view does not tell. So a load does not wait longer than that for a question, and Postgres does not end the load for a deadlock with it.
- When a question cannot reach the database, no view asks that database again until a refresh of a view reached it. Thus an outage costs one wait of `connect_timeout` (30 s unless the URL sets it), and not one for each view.
- A question needs the rights that a refresh needs, and no more: `USAGE` on the schemas that the SQL reads, and `TEMP` on the database, which a load needs for its stages. With no `TEMP`, the view cannot tell, and the list decides its order.
- The view appears when its query compiles. Thus a reader never finds a view that fails.
- While the SQL reads a raw table or a reader view that a copy of the pipeline has not made yet, the view waits. It appears at the refresh after that copy loads. Postgres tells which relation is missing (`42P01`), and the view waits only when the pipeline makes that relation.
- While the SQL reads a view or a computed dataset that refreshed before it and that still waits, also through the raw table of the dataset or a relation of its parts, the view waits too, as dbt skips a model whose upstream model was skipped.
- While a view waits, `marts` has no view of its name: the refresh drops the view that an earlier declaration made with `DROP VIEW IF EXISTS ... CASCADE`, as dbt's `postgres__drop_view` does. Each view over it goes too: a view of the pipeline waits or is made again by its own refresh, and a view that someone made over it must be made again.
- Any other error of the query, for example a misspelled table, is a dataset failure. It fails the run with the error of Postgres.
- The columns must be the same as the columns that the query gives. `marts.catalog` lists them with their descriptions.
- A refresh that changes nothing leaves the view as it was. The refresh makes the query in a savepoint and compares its definition with the stored one, so the view keeps its OID, its grants and its readers.
- A changed declaration replaces the view in one transaction. The views that read it, also views that elt did not make, read the new view, with their owners, comments and privileges ([ADR 0006](./docs/adr/0006-a-change-of-a-table-makes-the-views-over-it-again.md)). The view keeps its own privileges.

## Declare a computed dataset

```ts
import { DocumentText } from '@eltjs/elt';
import { ComputedDataset } from '@eltjs/elt-postgresql';

const text = new ComputedDataset({
  into: marts,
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

`documents` is the target of a copy, and `from` can name more than one. The rule reads each row that those copies loaded, through the reader view of each target. `from` can also name a `View`, which refreshes before the computed dataset. While the view waits, the computed dataset waits too, and keeps the output rows that it made. A clear at that time removes them all ([elt ADR 0063](../../elt/docs/adr/0063-a-clear-removes-what-the-derived-datasets-made-of-the-rows-it-removes.md)). See [Write a rule](../../elt/README.md#write-a-rule) in elt.

A computed dataset keeps one output row for each key, in the table `_warehouse.raw_<name>`, beside its history. Readers query the view `marts.<name>`. A computed dataset that has the name of a reader view of a copy is refused before the pipeline reads. Its columns are the same as in [elt-sqlite](../sqlite/README.md#declare-a-computed-dataset): the key, `input_hash`, `rule`, `status` (`computed`, `empty` or `failed`), `error`, and the columns of the rule. A `text` column of a rule is `TEXT`, a `blob` column is `BYTEA`, and an `integer` column is `BIGINT`. A `vector` column is a `vector(n)` of [pgvector](https://github.com/pgvector/pgvector), with the dimensions of the column (see [Store vectors](#store-vectors)). The driver `postgres` gives a `BIGINT` as a string by default.

At each refresh, the computed dataset compares the inputs with the output rows, except when the position that it keeps holds (see below):

- It computes each key that is new, or whose input or rule identity changed. A key that is due takes the stored `computed` or `empty` output of another key with the same input hash and rule identity, and the rule runs once for the keys that share them (elt [ADR 0039](../../elt/docs/adr/0039-a-stored-output-answers-every-key-of-its-input-hash-and-rule-identity.md)). The refresh after the passes also computes each key whose status is `failed`, once for each pass.
- It deletes each output row whose key no input has any more.
- It keeps an output row when the rule stops handling its input.
- It keeps a `computed` or `empty` output row when the rule cannot identify its input now, the input is the same, the position below holds the rule's `fingerprint()` of now, and no later refresh wrote the row. So a text survives an unplugged disk. A new parser with a missing file, and each refresh of a dataset that reads a `View`, compute the input, which fails. See [elt ADR 0053](../../elt/docs/adr/0053-a-computed-refresh-keeps-an-output-whose-input-its-rule-cannot-identify-now.md).
- The calls of the rule run side by side. Each hands its rows to the refresh's writer, which commits the rows of every call that ended during its previous commit in one transaction, with one read of the stored rows and one multi-row INSERT, so readers see the output rows land in groups ([elt ADR 0041](../../elt/docs/adr/0041-a-computed-refresh-frees-a-call-after-its-compute-and-one-writer-commits-the-rows-in-groups.md)).
- When the declaration of the raw table changes, the refresh makes the table again, and the views over the dataset read the new one. When each change of type is a [widening](./CONTEXT.md), the history keeps each row of the old table. Otherwise, such as for a vector column of other dimensions, it keeps none of them, because the commit expires each position before it.
- The refresh selects from each input only the columns in the rule's `reads` that the input has.
- When `from` holds only tables, a refresh that ends `current` keeps its position in `_warehouse.zukhruf_checkpoints`: the consumer group is the dataset's name, the stream is the SHA-256 of its declaration, and the partition is `'0'`. The position holds the epoch, the high-water mark of the commit numbers taken before the reads, the rule's `fingerprint()` and its `reads`, and the oid of each input's raw table and history and of each table, history and view of the dataset. It also holds the newest commit number after the last write, the mark of the outputs. The next refresh is `current` at once, with its counts as they were, when the epoch, the fingerprint and the `reads` are the same, no mark is before `min_valid`, each of those relations has the same oid, no input row has a `committed_in` after the mark, no history row of an input has a `replaced_in` after it, no refresh of the dataset, of any program, committed after the mark of the outputs, and the refresh is not the one after the passes while the dataset has `failed` rows. Otherwise it compares every input. A `View` in `from` keeps no log of its changes, so such a dataset compares every input at each refresh. See [ADR 0018](./docs/adr/0018-a-computed-refresh-keeps-its-position-and-skips-while-no-input-changed.md). The position, its claim and commit, and the skip rule are `refreshComputed`'s in @eltjs/elt ([elt ADR 0046](../../elt/docs/adr/0046-a-computed-refresh-keeps-a-consumer-position-over-the-change-log-of-its-inputs.md)); the destination gives it the change log of its inputs.

A refresh is a load in `_warehouse._elt_loads`, under the name of its dataset, so a [reading](#commit-numbers-and-positions) shows the computed dataset as of a position:

- Each transaction of the refresh that changes a row takes one commit number. A transaction that changes no row takes none. No commit inside a refresh that is open is a position.
- The raw table has `committed_in` and `_elt_row_hash` after the columns of the rule. The view `<name>` does not show them, and it reads as of the position of its reading, as a reader view does. A computed dataset has no `loaded_at`.
- A rule column cannot have the name of the key, of an engine column, of `committed_in`, `_elt_row_hash` or `replaced_in`. The constructor refuses such a rule with a `TypeError` that names the column and the dataset.
- When the rule makes a row again with the same values, for example a `failed` row that fails again with the same error, the row stays as it is, with its commit.
- When Postgres refuses a value of one output (SQLSTATE class 22, a data exception such as a NUL in a key, or 54000, such as an index row that is too large), the refresh writes the rows of that batch one at a time. Only the refused row fails, with Postgres's message and detail as its `error`, and the dataset stays `current`. The key of that row is stored without NUL. Any other error fails the refresh (`src/refused-output.test.ts`).
- Before a commit changes or deletes an output row, it copies the row into the history of the raw table.

### The parts table

A computed dataset whose rule is a `TableRule` keeps two tables in `_warehouse`. `raw_<name>` has one output row for each key, with the key, `input_hash`, `rule`, `status` and `error`, and no rule column. `raw_<name>_parts` has one row for each part, with the primary key (the key, `seq`). Readers query the views `marts.<name>` and `marts.<name>_parts`. See [Write a table rule](../../elt/README.md#write-a-table-rule) in elt and [ADR 0026 of elt](../../elt/docs/adr/0026-a-rule-can-give-many-parts-for-one-input.md).

| Column of `<name>_parts` | Holds                                                                           |
| ------------------------ | ------------------------------------------------------------------------------- |
| the key                  | the key of the input, with the name that the rule gives, as `TEXT`              |
| `seq`                    | the order of the part in its input, from 0, as an `INTEGER`                     |
| content columns          | the columns of the rule's `output`, each of the type of its kind, as for a rule |
| place columns            | the columns of the rule's `place`, each of the type of its kind, as for a rule  |

- The transaction that writes an output row writes its parts, in the same commit. It compares the new parts with the stored parts of the key by `seq`. A part with the same `_elt_row_hash` keeps its commit. A changed part is written; the row hash covers the place columns, so a part that only moved is written with its new place. A stored part with a `seq` past the new parts is deleted.
- An output row that is `empty` or `failed` has no parts. The deletion of an output row deletes its parts.
- The history of `raw_<name>_parts` keeps each part that a commit changes or deletes, and the view `<name>_parts` reads as of the position of its reading. Thus a reading shows each output row with its own parts.
- The two tables are one declaration. When the stored columns of either table differ from its declaration, the refresh makes both again: the history of each keeps the rows of its old table, and the views over `<name>` and `<name>_parts` read the new tables.
- `derived_status` counts the output rows, one for each key. `pending` counts the inputs, not the parts.
- `raw_<name>_parts` has `committed_in` and `_elt_row_hash` after the place columns. The view `<name>_parts` shows the key, `seq`, the content columns and the place columns.
- A column of the rule, in `output` or in `place`, cannot have the name of the key, `seq`, an engine column, `committed_in`, `_elt_row_hash` or `replaced_in`, and a name cannot be in both `output` and `place`. Postgres keeps the case of a quoted name, so these names are compared as they are written. The constructor of `ComputedDataset` refuses such a rule with a `TypeError` that names the column and the dataset. A pipeline whose copy makes `marts.<name>_parts` or `_warehouse.raw_<name>_parts` is refused before it reads.

### Store vectors

A `vector` column of a rule, such as the vector of an `Embedding` of `@eltjs/embedding`, is a `vector(n)` of pgvector. The destination writes each vector with `toSql` of the npm package [`pgvector`](https://github.com/pgvector/pgvector-node), which has each float32 value in full. `fromSql` of the same package reads the text of the column back.

The first make of a table with a vector column needs the type `vector`. When the database does not have it (SQLSTATE `42704`), the destination runs `CREATE EXTENSION IF NOT EXISTS vector` and makes the table again, as Haystack, LangChain (`create_extension=True`) and pgai do. To keep the extensions in the hands of a person, construct the destination with `createExtension: false`:

```ts
const marts = new PostgresDestination({ url, createExtension: false });
```

Then a computed dataset with a vector column, in a database with no type `vector`, fails with a `PostgresSetupError` that tells what to run. A server that has no pgvector installed refuses `CREATE EXTENSION` with SQLSTATE `0A000`, and the dataset fails with a `PostgresSetupError` too. A role that may not create the extension (pgvector is not a trusted extension, so only a superuser can) fails the dataset with SQLSTATE `42501`. Each of these is of failure type `config`.

`indexes` declares the indexes of `_warehouse.raw_<name>`, after dbt's `indexes` config and pgai's `indexing_hnsw`:

```ts
import { ComputedDataset, hnsw } from '@eltjs/elt-postgresql';

const vectors = new ComputedDataset({
  into: marts,
  name: 'chunk_vectors',
  description: 'The vector of each chunk text.',
  from: [chunkTexts],
  compute: embedding,
  indexes: [
    { type: 'vector', column: 'vector', metric: 'cosine', build: hnsw() },
    { type: 'btree', columns: ['committed_in'] },
  ],
});
```

- An index is a `PostgresIndex`: `{ type: 'btree', columns }`, or `{ type: 'vector', column, metric, build }`. It is the index declaration of elt, `DatasetIndex`, which elt-sqlserver also takes.
- The metric gives the operator class of pgvector, and thus the operator of the search: `cosine` is `vector_cosine_ops` (`<=>`), `euclidean` is `vector_l2_ops` (`<->`), and `dot` is `vector_ip_ops` (`<#>`).
- `hnsw({ m, efConstruction })` is the build of an HNSW index. pgvector uses its own default for each option that is not given.
- The constructor refuses, with a `TypeError`, an index on a column that the table does not have, and a vector index on a column that is not a vector.
- The destination names each index `ix_elt_` and the first 16 hex digits of the SHA-256 of the part of its `CREATE INDEX` statement after the name. That part holds the table and each option, so each change of the declaration is another name. An index name is unique in its schema in Postgres, so the table must be part of the name.
- Each refresh, in the transaction that makes the tables, drops each `ix_elt_` index of the table that is no longer declared, and makes each declared index that is missing. No row is computed again, and each row keeps its commit. An index of another name, such as one that a person made, stays.
- When the declaration of the table changes, for example the dimensions of a vector column, the refresh makes the table again, and the same refresh makes its declared indexes on the new table.

See [ADR 0011](./docs/adr/0011-a-vector-column-is-a-pgvector-vector-with-declared-indexes.md).

## Write a kind of derived dataset in another package

A package can declare its own kind of derived dataset for a Postgres database, for example the keyword index of [`@eltjs/vectorizer`](../../vectorizer/README.md). elt-postgresql gives it the parts that its own kinds use:

- `holdClaim(transaction, claim)` rejects with a `TakenError` once a run with another definition took the dataset. `claim` is the one of the `trigger` of `refresh`. Call it first in each transaction that changes a relation of the dataset, before that transaction takes any other lock. A run that takes the dataset then waits until the transaction ends.
- `new PostgresDerivedStatus(sql, dataset, kind, clock, claim)` writes the row of the dataset in `_warehouse.derived_status`, on a postgres.js session outside a transaction. Each write checks `claim`. `dataset` is the relation that the dataset makes, schema-qualified, and `kind` is `'view'` or `'computed'`. Run the whole refresh in `record(refresh, { signal })`, as `View` and `ComputedDataset` do: when the refresh rejects, it writes `failed` with the error and rejects with that same error, and it records nothing for a stop. Inside it, call `refreshing(counts)`, `current({ ...counts, rule })` or `waiting()`. `rule` is the fingerprint of the rule that made the rows, or null when no rule makes them.
- `recordSkipped(into, { dataset, kind, by, claim, clock, signal })` writes the row of a dataset that the pipeline skipped, on a session of its own. It is all that the `skip` of a kind does.
- `sameDatabase(destination, into)` tells whether a destination loads into the database of `into`: the same connection URL. Two URLs of one database, such as those of two users, count as two databases. Use it to find the copies whose tables are in the database, and as `sameStore` of `knownReads`.
- `rawTable(name)` gives the name of the table in `_warehouse` of the relation `name` under the naming rule, for example `raw_docs_chunks_parts` for the parts of the computed dataset `docs_chunks`.
- `marts` and `warehouseSchema` are the names of the two schemas (`'marts'` and `'_warehouse'`). `inMarts(name)` and `inWarehouse(name)` give the quoted, schema-qualified name of a relation in each, for example `"_warehouse"."raw_docs_keywords"`.

The `into` of the kind is the `PostgresDestination` of its database. Its `relations` name each relation that it makes there, with its schema and without quotes, for example `_warehouse.raw_docs_keywords`. A `View` after it that reads one waits while it is missing.

## Sync history

`PostgresSyncHistory({ url })` is the [sync history](../../elt/README.md#sync-history) of a pipeline that loads into Postgres. Use the same database for the history and the destinations of the connections.

- It records only connections with a Postgres destination. It refuses other connections when the pipeline validates.
- It records into `_warehouse.sync_attempts`, `_warehouse.extraction_coverage`, `_warehouse.stream_upstreams`, which holds for each stream the time that it is current as of and the last recorded [answer of its source](../../elt/README.md#how-current-a-stream-is), and `_warehouse.connection_streams`, which holds the streams that each connection copies.
- Those tables, `_warehouse.derived_status`, `_warehouse.derived_lineage` and the `marts` views `sync_attempts`, `extraction_coverage`, `sync_status`, `stream_status`, `derived_status`, `derived_lineage` and `catalog`, with their descriptions, are in the [warehouse declaration](#apply-the-warehouse). `install()` checks it and throws `SchemaDriftError` when an object is missing or stale. Then it records the streams that each connection copies now. `stream_status`, and the `current_as_of` of `sync_status`, regard only those streams ([ADR 0055 of elt](../../elt/docs/adr/0055-the-status-of-a-connection-regards-only-the-streams-that-it-copies-now.md)). The pipeline calls it before each run and watch.
- A role that reads the database as of a position with its own session (`new PostgresDestination({ url: readerUrl })`, then `positions()` and `reading()`) needs the numbering in `_warehouse` and nothing else of it. The host grants it with `grantReading(postgresSession(sql), 'agent_reader')` after each apply, so no host names the objects of the numbering. It grants nothing else: who may read `marts` is a grant of the database, such as its default privileges. A role that does not exist fails the grant.
- Before a pass reads, the history inserts one `sync_attempts` row, with the connection name as `connector` and the source identity as `source`. It inserts one `extraction_coverage` row for each selected stream, with the declared `coverage(stream)` of the source and the reader name as `target_table`. The outcomes close them.
- A run declares each stream that a connection selected. A watch pass reads only the streams whose change signals changed, so an attempt vouches only for its own `extraction_coverage` rows.
- A connection that is not valid or that stopped and a failed change signal each record a failed attempt with no outcomes.
- Each attempt has a session of its own until its pass ends, and that session holds a lock on the attempt. When no session holds the lock of a `running` attempt, for example after a container restart, `sync_status`, `stream_status` and `extraction_coverage` read the attempt as `failed` at once, with the error and the failure type `system`. Its `completed_at` in these views, and the `last_completed_at` of its streams, is then its start, because the history does not know when the session ended. The row stays `running`, and `sync_attempts` shows it so, until the next attempt of the connection records it as `failed`. Read the views on the primary server: a standby does not show the locks of the primary. The pipeline records a failed change signal while a pass of the same connection runs, and the running pass stays `running`. No host option is necessary, because Postgres knows which sessions are alive. See [ADR 0009](./docs/adr/0009-a-running-attempt-holds-a-lock-of-its-session.md) and [ADR 0020](./docs/adr/0020-the-status-views-read-a-running-attempt-whose-session-ended-as-failed.md).
- That session is a reserved connection of postgres.js, which postgres.js does not replace. When the session ends while the pass runs, the record of the outcome fails with `57P01` or `CONNECTION_CLOSED`, which are `transient`, and the next attempt of the connection records the pass as `failed`. `run()` and a watch make that next attempt ([elt ADR 0043](../../elt/docs/adr/0043-a-transient-failure-is-retried-by-run-and-by-a-watch-and-a-system-failure-fails-at-once.md)). See [ADR 0016](./docs/adr/0016-a-pass-holds-one-reserved-connection-so-a-lost-session-fails-the-pass.md).
- `readPassStatus(url)` gives the latest pass of the database and the latest outcome of each stream of each connection, with the name of the connection, as `readPassStatus(path)` of elt-sqlite gives them for a file. The latest passes of the connections show as one pass. It is `running` when one connection runs. Else it is `cancelled` when one pass stopped, `succeeded` when all passes succeeded, `failed` when all passes failed, and `partial` in all other cases. It starts with the first pass and completes with the last. Its error has the error of each pass that did not succeed, one on each line. Its failure type is `config` when one pass has a `config` failure. Its last success and its `current_as_of` are the earliest of the passes, or null when one pass has no value. Each stream has the error of its latest attempt when its copy failed or was partial in that attempt: the error of each failure, one on each line. Each stream has its `currency`: `live`, `periodic` or `stopped`, the time that it is current as of, and the app of a stopped one. It is null until the stream loaded once. Times are ISO text. A database with no sync history gives no pass and no streams. It reads `marts`, so a reader role that may read `marts` can call it with its own URL.
- `readDerivedStatus(url)` gives the status of each view and computed dataset of the database, as `readDerivedStatus(path)` of [elt-sqlite](../sqlite/README.md#sync-history) gives them for a file: `{ complete, datasets }`, with `complete`, the counts and the `rule` of each dataset. A dataset is named with its schema, such as `marts.lengths`. A database with no sync history, or with one of a version whose `derived_status` has no `skipped_by`, gives `{ complete: false, datasets: [] }`. It reads `marts`, so a reader role that may read `marts` can call it with its own URL.
- `readDerivedStatus(url, { of: ['marts.queries'] })` gives only the named datasets and all that they read, at any depth, each with the names that it `reads` and its `fingerprint`, and in `missing` each name that no refresh recorded or whose relation is gone. The pipeline keeps them in `_warehouse.derived_lineage`, and readers see them as `marts.derived_lineage`. A view that calls a function that can read a table is not known. See [Derived datasets of a destination](../../elt/README.md#derived-datasets-of-a-destination) and [ADR 0065](../../elt/docs/adr/0065-the-pipeline-records-what-each-derived-dataset-is-made-from.md) of elt.

The relations in `marts`:

| Relation              | Contents                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| --------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `catalog`             | Each view and column in `marts`, with its description. The start point of a reader. A table is not for readers, also when it is in `marts`.                                                                                                                                                                                                                                                                                                |
| `sync_status`         | For each connection: the latest attempt, the end of the last successful pass, and `current_as_of` (the oldest of the streams that it copies).                                                                                                                                                                                                                                                                                              |
| `stream_status`       | For each connection and stream that it copies: the latest attempt that declared the stream with the status of its copy, when its newest ended attempt ended (`last_completed_at`), and the last attempt in which that copy succeeded. `upstream` is what its source last answered, and `writer_id` and `writer_name` name the app of a `stopped` one. A watch pass reads only changed streams, so judge a stream here, by `current_as_of`. |
| `derived_status`      | For each view and computed dataset, named with its schema: whether it waits for its inputs, refreshes, is current, failed or was skipped, its `as_of`, and for a computed dataset how many inputs it computed, found empty, failed on or has still to compute, and the fingerprint of its `rule`. See [derived status](#derived-status).                                                                                                   |
| `derived_lineage`     | For each view and computed dataset, what it was made from: the names that it `reads` itself, and a `fingerprint` of its definition and of all that is below it; NULL while that is not known                                                                                                                                                                                                                                               |
| `sync_attempts`       | The kept history of attempts, with start and end times, status and errors.                                                                                                                                                                                                                                                                                                                                                                 |
| `extraction_coverage` | For each attempt and stream: the configured selection, the explanation of the scope, the target, the outcome of the copy, the committed counts and the failed partitions.                                                                                                                                                                                                                                                                  |

What the relations tell:

- Each attempt keeps its own declarations.
- `sync_status` gives the latest attempt apart from the most recent attempt in which all copies succeeded. `stream_status` gives the same two facts for each stream, because a watch pass declares only the streams that changed.
- A pass with no change moves the success forward, also with zero writes.
- A failed or partial pass keeps the earlier success, and its scope stays available by the attempt ID.
- The status of each copy and the failed partitions let a reader find the streams that succeeded in a partial attempt.
- The counts are the accepted operations that the pass committed, also deduplication no-ops and deletions of keys that were not there. They are not counts of changed rows or totals.
- A first failure has no time of success.
- Coverage is the [configured scope](../../elt/README.md#coverage). Judge freshness by `current_as_of` ([the clocks](../../elt/README.md#the-clocks)).

## Derived status

Each [view](#declare-a-view) and [computed dataset](#declare-a-computed-dataset) keeps one row in `_warehouse.derived_status`, which readers see as `marts.derived_status`. A reader needs it because `sync_status` says that a pass succeeded while a computed dataset still computes, or failed on each of its inputs.

- A refresh writes `waiting` when a relation that the dataset reads is not made yet, and `refreshing` when it begins, with `refreshing_since`. A computed dataset also writes how many inputs it read and how many it has still to compute (`pending`). Each commit of the refresh lowers `pending` in its own transaction, so a reader sees it fall while the rows land.
- A refresh that ends with no failure of the dataset writes `current`, with `as_of`, when it began to read, and `refreshed_at`. A refresh that fails writes `failed`, with `error`, but one that fails because a later run [took the dataset](../../elt/README.md#when-a-derived-dataset-fails) writes nothing. A rule that fails on one input is not a failure of the dataset: `failed` counts its rows.
- A dataset that reads a failed one is not refreshed. Its row says `skipped`, with the name of the failed dataset, as the pipeline declares it, in `skipped_by`. When the failed one was taken by a later run, the row stays as it is. The dataset keeps its data and its `as_of`, and refreshes when the failed one recovers ([elt ADR 0061](../../elt/docs/adr/0061-a-dataset-that-reads-a-failed-one-is-skipped-and-keeps-its-data.md)).
- `computed`, `empty` and `failed` count the output rows when the refresh began and when it ended.
- `rule` is the `fingerprint()` of the rule in the last refresh that ended `current` and compared the rows. A refresh that finds no change keeps it, and it is null for a view and for a dataset that no rule makes.
- A dataset is caught up when its `state` is `current`, its `pending` is 0, and its `as_of` is at or after the start of the last pass of the connections that it reads. This is the frontier of Materialize and the `DATA_TIMESTAMP` of a Snowflake dynamic table, with the pending items of a pgai vectorizer.
- A refresh that a stopped process left, or that its signal stopped (elt ADR 0050), stays `refreshing` until the next refresh. The status keeps no row versions, so a reading as of a position fails the view, as it fails the other views of the sync history.
- A status write takes no commit number: it is not data of a position.

## When something fails

Each error class that a caller handles differently:

| Error                                                         | When                                                                                                                                                                                                                                                                                                                                                                                                                       |
| ------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `TypeError`                                                   | `new PostgresDestination({ url })` gets a URL that is not `postgres://` or `postgresql://` (`src/postgres-session.ts`; the test "declarations are checked before any connection" in `src/index.test.ts`).                                                                                                                                                                                                                  |
| `TypeError`                                                   | A declaration that the destination cannot hold, such as a table with no columns, a reader name that the sync history publishes, a rule column with a name that the dataset keeps for itself, or an index on a column that the table does not have. The destination checks it before it connects.                                                                                                                           |
| `TypeError`                                                   | A string that is not a position, or a commit inside a pass, goes to `positions(after)` or `reading(position)`. See [commit numbers and positions](#commit-numbers-and-positions).                                                                                                                                                                                                                                          |
| `TypeError`                                                   | The name of a [reader view](#reader-views) belongs to a relation that is not the destination's own: `… is not a view of exactly …; drop it or reset the warehouse` (`src/kept-columns.test.ts`).                                                                                                                                                                                                                           |
| `TypeError`                                                   | A view over a table does not fit a change of the table: `… does not fit its change: …. Change the view, or drop it.` The error names the view (`src/dependent-views.test.ts`). See [Locks and commits](#locks-and-commits).                                                                                                                                                                                                |
| `RangeError`                                                  | `new PostgresDestination({ url, retention })` gets a negative retention (`src/postgres-destination.ts`). A record that is too large to stage fails its stream with a `RangeError` too (`src/postgres-writer.ts`).                                                                                                                                                                                                          |
| `PostgresSetupError`                                          | A computed dataset has a vector column, and the database has no type `vector` while `createExtension` is `false`, or the server has no pgvector installed. Its failure type is `config` (`src/computed-dataset.test.ts`). See [Store vectors](#store-vectors).                                                                                                                                                             |
| `SchemaDriftError` of `@zukhruf/schema-drift`                 | An object of the [warehouse declaration](#apply-the-warehouse) is missing or stale: the host did not apply `warehouse`, or applied the declaration of an older version. Its `objects` name each one. Its failure type is `config` (`src/warehouse.test.ts`, `src/pass-status.test.ts`).                                                                                                                                    |
| `StoredRowsRefusedError` of `@eltjs/elt`                      | The stored rows do not fit the new shape of a stream. Its `refusal` is `'type'` when a new type or shape refuses a stored value, and `'conflict'` when the rows break a key, a `NOT NULL` or a `CHECK`. The rows and the checkpoint stay. Clear the copy to load it again, or change the stream so that the rows fit (`src/exact-cast.test.ts`, `src/nested-values.test.ts`). See [Locks and commits](#locks-and-commits). |
| `DerivedDatasetError`, `DerivedDatasetsError` of `@eltjs/elt` | A run in which one dataset, or more than one, failed.                                                                                                                                                                                                                                                                                                                                                                      |

How each failure acts:

- **A rule failure** gives an output row with the status `failed` and the reason in `error`. The run continues, and the refresh after the next pass tries the input again.
- **A value that Postgres refuses** (SQLSTATE class 22 or 54000) is a rule failure of its row only. The refresh writes the rows of that batch one at a time. The refused row is `failed`, with Postgres's message and detail in `error`, and the dataset stays `current`.
- **A dataset failure**, for example a query that Postgres refuses, fails only its dataset: its row of `marts.derived_status` has the state `failed` and the error, the datasets that read it are `skipped` and keep their data ([elt ADR 0061](../../elt/docs/adr/0061-a-dataset-that-reads-a-failed-one-is-skipped-and-keeps-its-data.md)), the other datasets still refresh, and the refresh after the next pass tries it again. When a later run with another definition [took the dataset](../../elt/README.md#when-a-derived-dataset-fails), its row and those of the datasets that read it stay as they are. A watch yields a failure as a `DatasetFailure`, and a run rejects with the `DerivedDatasetError` of the failed dataset, or a `DerivedDatasetsError` when more than one failed. See [elt ADR 0031](../../elt/docs/adr/0031-a-dataset-failure-fails-only-its-dataset-and-a-watch-gives-it-beside-its-passes.md).
- **An input that is not there** is no failure: a table that no pass loaded yet or that a person dropped by hand, or a view that waits. A computed dataset that reads it waits and keeps its output rows. When the input is back, the dataset asks the rule only for inputs that changed. A clear while the input is not there removes all of the output rows, because nothing tells what they were made of ([elt ADR 0063](../../elt/docs/adr/0063-a-clear-removes-what-the-derived-datasets-made-of-the-rows-it-removes.md)).
- **A copy that failed** keeps its last committed rows. The derived datasets read those rows.
- **The [failure type](../../elt/README.md#failure-types)** of an error of the destination or of its checkpoints is `config` when Postgres refuses the setup with one of these SQLSTATE codes: `42501` (the role does not have a privilege that a statement needs, for example to make the raw table of a stream in `_warehouse`, or to write `_warehouse.zukhruf_checkpoints`), `28P01` (a wrong password), `28000` (a role that cannot log in) and `3D000` (a database that is not there). A `PostgresSetupError`, such as a database with no type `vector` while the destination may not create the extension, or a server with no pgvector installed, is `config` too, and so is a `SchemaDriftError`, an object of the [warehouse declaration](#apply-the-warehouse) that the host did not apply. An error that heals on a later try is `transient`: a connection that is lost, refused or timed out (postgres.js `CONNECTION_CLOSED`, `CONNECTION_DESTROYED` and `CONNECT_TIMEOUT`, and the Node.js socket codes such as `ECONNRESET` and `ECONNREFUSED`), a statement that ran out of its [time limit](#locks-and-commits) (`QUERY_TIMEOUT`), a host name that the resolver did not find or asked to look up again (`ENOTFOUND`, `EAI_AGAIN`), a connection exception (`08000`, `08001`, `08003`, `08004`, `08006` and `08007`), a session that the server ended (`57P01`, `57P02`, `57P03`), a server with no free connection slot (`53300`), a serialization failure (`40001`), and a deadlock (`40P01`). A run and a watch try a copy or a dataset again after a `transient` failure ([elt ADR 0043](../../elt/docs/adr/0043-a-transient-failure-is-retried-by-run-and-by-a-watch-and-a-system-failure-fails-at-once.md)). A lock timeout (`55P03`) is `system`: the writer sets one on the swap of a reload and on a [change of shape in place](#locks-and-commits), so a reader that holds the table for more than 3 seconds fails the copy. `run()` does not try the copy again, and the next run does. A watch loads the copy again, as after each `system` failure of a copy. Each other error, for example a bug, is `system`: `08P01` (protocol_violation), which Postgres gives for a statement whose parameters do not match its placeholders, and postgres.js `CONNECTION_ENDED`, which it gives for a query on a client whose `end()` ran, are `system` too. `PostgresSyncHistory` types its own errors with the same classifier, and it also calls a table or a column of the history that is not there `config` (`42P01`, `42703`): only the host's apply of the [warehouse declaration](#apply-the-warehouse) brings it back. A watch stops only at a `config` failure of the history ([elt ADR 0042](../../elt/docs/adr/0042-a-system-failure-of-the-sync-history-fails-the-pass-that-met-it-not-the-watch.md)).

## Who uses it

| Consumer                                                                                                                                             | How                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         | Record                                   |
| ---------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------- |
| `apps/google`                                                                                                                                        | loads Search Console and Google Health into the warehouse with `PostgresDestination` and `PostgresSyncHistory` (`apps/google/src/main.ts:61`)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               | commits 2e420801 and ad616615            |
| `apps/proactive`                                                                                                                                     | loads each connection, such as Slack, into the warehouse with `PostgresDestination` (`apps/proactive/src/connections/slack.ts:13`), and reads the warehouse as `agent_reader` through `positions()` and `reading()` of a second `PostgresDestination`, for the automations of eca (`apps/proactive/src/main.ts:42`)                                                                                                                                                                                                                                                                                                                         | commit 68c5fd13; #4253 (commit 5f4781c3) |
| `@eltjs/vectorizer`, subpath `/postgresql`                                                                                                           | declares its datasets with `ComputedDataset`, `View` and `hnsw` (`packages/vectorizer/src/postgresql/vectorizer.ts`), and its keyword index as a kind of derived dataset of its own, with `PostgresDerivedStatus`, `rawTable` and `inWarehouse` (`packages/vectorizer/src/postgresql/keyword-index.ts:13`); it quotes names with `quoteIdentifier` of `@zukhruf/sql/postgres`                                                                                                                                                                                                                                                               | #5401, #5608 (commit f845aef6)           |
| Context Compiler (`packages/connectors/connector`, `apps/cli` and `apps/ipay` of [context-compiler](https://github.com/ezzabuzaid/context-compiler)) | each connector loads into the one warehouse with `PostgresDestination` and `PostgresSyncHistory` (`packages/connectors/connector/src/connector.ts`); the CLI applies the warehouse declaration and `grantReading(…, 'agent_reader')` in `warehouse apply`, which `install-app` runs from the new version before it replaces the app, and in `setup`, `sync`, `sync watch start`, `sync watch restart` and `delete`, and not in `sync watch` or `status` (`HostWarehouse` in `apps/cli/src/host-warehouse.ts`); ipay's `ImportsSource` reads marts as `agent_reader` through `PostgresReading` (`apps/ipay/src/source/imports-source.ts:43`) | context-compiler commit 1e5cf76 (#7423)  |

## API

```ts
// @eltjs/elt-postgresql
class PostgresDestination extends Destination<PostgresTable, 'postgres'> {
  constructor(options: {
    url: string; // postgres:// or postgresql://, else a TypeError
    retention?: Temporal.Duration; // 30 days unless set; negative is a RangeError
    createExtension?: boolean; // true unless set: CREATE EXTENSION vector when the type is missing
  });
  readonly retention: Temporal.Duration;
  readonly createExtension: boolean;
  get url(): string;
  table(
    name: string, // the reader name: marts.<name> over _warehouse.raw_<name>
    configure?: (columns: PostgresColumns) => readonly PostgresColumn[],
  ): PostgresTable;
  location(target: PostgresTable): string; // 'raw_<name>'
  positions(
    after?: string,
  ): Promise<readonly string[] | { readonly expired: string }>;
  reading(
    position?: string,
  ): Promise<PostgresReading | { readonly expired: string }>;
  files(): FileStorage; // of @eltjs/elt, in _warehouse._elt_files; the caller disposes it
}

class PostgresTable extends Target {
  constructor(name: string, columns?: readonly PostgresColumn[]);
  readonly name: string; // the reader name
  readonly raw: string; // raw_<name>
  readonly columns: readonly PostgresColumn[]; // empty: inferred from the stream
}

class PostgresColumns {
  static fromSchema(schema: Stream['jsonSchema']): readonly PostgresColumn[];
  text(field: string): PostgresColumn;
  integer(field: string): PostgresColumn;
  int64(field: string): PostgresColumn; // BIGINT from decimal text
  real(field: string): PostgresColumn;
  boolean(field: string): PostgresColumn;
  date(field: string): PostgresColumn;
  timestamp(field: string): PostgresColumn;
  localTimestamp(field: string, precision: number): PostgresColumn; // TIMESTAMP, text past 6
  blob(field: string): PostgresColumn;
}

class PostgresColumn {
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
  // The kind of the type; a format gives its own, and a nested column is 'json'.
  readonly kind:
    | 'text'
    | 'integer'
    | 'int64'
    | 'real'
    | 'decimal'
    | 'boolean'
    | 'date'
    | 'timestamp'
    | 'local_timestamp'
    | 'local_time'
    | 'blob'
    | 'json';
  readonly nullable: boolean;
  readonly optional: boolean;
  readonly isPrimaryKey: boolean;
  get storageType(): string; // as the DDL spells it: 'JSONB', 'NUMERIC(38, 10)'
  get dataType(): string; // as information_schema spells it: 'jsonb', 'numeric'
  primaryKey(): PostgresColumn;
  notNull(): PostgresColumn;
  from(file: FileReference): PostgresColumn;
  parse(parser: DocumentParser): PostgresColumn;
}

class View {
  constructor(options: {
    into: PostgresDestination;
    name: string;
    description: string;
    columns: Readonly<Record<string, string>>;
    sql: string;
  });
  readonly columns: Readonly<Record<string, string>>;
}

class ComputedDataset<Input> {
  constructor(options: {
    into: PostgresDestination;
    name: string;
    description: string;
    from: readonly (PostgresTable | View)[];
    compute:
      | Rule<Input, RuleColumns, readonly string[]>
      | TableRule<Input, RuleColumns, RuleColumns, readonly string[]>;
    indexes?: readonly PostgresIndex[]; // of _warehouse.raw_<name>
  });
}

// DatasetIndex and VectorMetric ('cosine' | 'euclidean' | 'dot') are of @eltjs/elt.
type PostgresIndex = DatasetIndex<'btree', { readonly build: Hnsw }>;
type Hnsw = {
  readonly method: 'hnsw';
  readonly m?: number;
  readonly efConstruction?: number;
};
function hnsw(options?: { m?: number; efConstruction?: number }): Hnsw;

class PostgresSyncHistory extends SyncHistory<PostgresTable> {
  constructor(options: { url: string });
}

// The objects that the host applies before the first pass (Apply the warehouse).
const warehouse: PostgresDeclaration; // of @zukhruf/schema-drift/postgres, ledger in _warehouse
function postgresSession(sql: postgres.Sql): PostgresQueryable; // of @zukhruf/sql/postgres, a PostgresJsQueryable
function grantReading(
  queryable: PostgresQueryable,
  role: string, // a reader role: the numbering in _warehouse, and nothing else of it
  options?: { signal?: AbortSignal },
): Promise<void>;

type PostgresReading = {
  readonly sql: postgres.Sql; // of postgres.js: its own session, in a REPEATABLE READ READ ONLY transaction
  readonly position: string;
  readonly at: Temporal.Instant; // when the commit of the position was made
} & AsyncDisposable;

// PassState, PassStatus, StreamPassStatus, DerivedDatasetStatus and DerivedStatuses are of @eltjs/elt, exported again here.
function readPassStatus(url: string): Promise<{
  readonly pass: PassStatus | null;
  readonly streams: readonly StreamPassStatus[];
}>;
function readDerivedStatus(url: string): Promise<DerivedStatuses>;
function readDerivedStatus(
  url: string,
  options: { readonly of: readonly string[] },
): Promise<TracedDerivedStatuses>;

class PostgresSetupError extends Error {} // failure type config

// For a kind of derived dataset in another package:
function holdClaim(
  sql: postgres.ISql, // a transaction
  claim: Claim, // of the trigger of refresh
): Promise<void>;
class PostgresDerivedStatus extends DerivedStatus {
  constructor(
    sql: postgres.ISql, // a session, or a connection reserved from one
    dataset: string,
    kind: 'view' | 'computed',
    clock: PipelineClock,
    claim: Claim,
  );
  // of DerivedStatus: record(refresh, { signal }), waiting(), refreshing(counts), current({ ...counts, rule }?), skipped(by)
}
function recordSkipped(
  into: PostgresDestination,
  skipped: {
    readonly dataset: string; // its view, such as marts.lengths
    readonly kind: 'view' | 'computed';
    readonly by: string; // the name of the dataset that failed
    readonly claim: Claim;
    readonly clock: PipelineClock;
    readonly signal: AbortSignal | undefined;
  },
): Promise<void>;
function sameDatabase(
  destination: Destinations<PostgresTable>[Engine],
  into: PostgresDestination,
): boolean; // the same connection URL
function rawTable(name: string): string; // raw_<name>, under the naming rule
const marts = 'marts';
const warehouseSchema = '_warehouse';
function inMarts(name: string): string; // "marts"."<name>"
function inWarehouse(name: string): string; // "_warehouse"."<name>"
```

## Documentation

**Recipes**

- [Declare a view, a computed dataset and a pgvector index on Postgres](./docs/recipes/declare-a-view-a-computed-dataset-and-a-vector-index.md)
- [Read the warehouse as of a position as a reader role](./docs/recipes/read-the-warehouse-as-of-a-position-as-a-reader-role.md)
- [Read the lists and objects of a stream with SQL](./docs/recipes/read-the-lists-and-objects-of-a-stream.md)

**Decisions**

- [ADR 0001](./docs/adr/0001-checkpoints-are-kept-beside-the-data.md): checkpoints are kept beside the data (superseded by ADR 0013).
- [ADR 0002](./docs/adr/0002-no-transaction-stays-open-between-commits.md): no transaction stays open between commits (superseded in part by elt ADR 0006).
- [ADR 0003](./docs/adr/0003-a-load-takes-no-schema-lock.md): a load takes no schema lock.
- [ADR 0004](./docs/adr/0004-an-overwrite-deletes-rows-and-does-not-truncate.md): an overwrite deletes rows and does not truncate.
- [ADR 0005](./docs/adr/0005-the-history-install-publishes-the-catalog.md): the history install publishes the catalog (superseded by ADR 0014).
- [ADR 0006](./docs/adr/0006-a-change-of-a-table-makes-the-views-over-it-again.md): a change of a table makes the views over it again (superseded in part by elt ADR 0006).
- [ADR 0007](./docs/adr/0007-readers-are-named-on-the-sync-history.md): readers are named on the sync history (superseded by ADR 0014).
- [ADR 0008](./docs/adr/0008-derived-datasets-follow-elt-sqlite.md): derived datasets follow elt-sqlite (superseded in part by elt ADR 0041).
- [ADR 0009](./docs/adr/0009-a-running-attempt-holds-a-lock-of-its-session.md): a running attempt holds a lock of its session (superseded in part by ADR 0016 and ADR 0020).
- [ADR 0010](./docs/adr/0010-readers-look-in-marts-and-elt-keeps-its-tables-in-warehouse.md): readers look in `marts`, and elt keeps its tables in `_warehouse`.
- [ADR 0011](./docs/adr/0011-a-vector-column-is-a-pgvector-vector-with-declared-indexes.md): a vector column is a `vector(n)` of pgvector, with declared indexes (its amendment of 2026-11-25 superseded by the removal of `part_hash`, #6866).
- [ADR 0012](./docs/adr/0012-elt-postgresql-drops-in-where-elt-sqlite-was.md): elt-postgresql drops in where elt-sqlite was.
- [ADR 0013](./docs/adr/0013-the-checkpoints-are-kept-on-the-connection-of-the-load.md): the checkpoints are kept on the connection of the load (superseded in part on 2026-12-18: the one `CheckpointStore` over a `PostgresDatabase` keeps them and makes its two tables, [checkpoint ADR 0021](https://github.com/JanuaryLabs/zukhruf/blob/main/packages/checkpoint/docs/adr/0021-the-store-provisions-its-two-tables-at-its-first-operation-and-keeps-their-rows.md)).
- [ADR 0014](./docs/adr/0014-the-host-applies-the-warehouse-declaration-that-the-destination-exports.md): the host applies the warehouse declaration that the destination exports (superseded in part on 2026-12-18: the checkpoint store makes its two tables, [checkpoint ADR 0021](https://github.com/JanuaryLabs/zukhruf/blob/main/packages/checkpoint/docs/adr/0021-the-store-provisions-its-two-tables-at-its-first-operation-and-keeps-their-rows.md)).
- [ADR 0016](./docs/adr/0016-a-pass-holds-one-reserved-connection-so-a-lost-session-fails-the-pass.md): a pass holds one reserved connection, so a lost session fails the pass (superseded in part by ADR 0020).
- [ADR 0017](./docs/adr/0017-a-stream-commit-sends-its-merge-with-the-checkpoint-writes-and-waits-four-times.md): a stream commit sends its merge with the checkpoint writes, and waits four times.
- [ADR 0018](./docs/adr/0018-a-computed-refresh-keeps-its-position-and-skips-while-no-input-changed.md): a computed refresh keeps its position, and skips while no input changed.
- [ADR 0019](./docs/adr/0019-a-statement-ends-within-a-time-limit-so-a-silent-network-path-fails-the-pass.md): a statement ends within a time limit, so a silent network path fails the pass.
- [ADR 0020](./docs/adr/0020-the-status-views-read-a-running-attempt-whose-session-ended-as-failed.md): the status views read a running attempt whose session ended as failed.
- [ADR 0021](./docs/adr/0021-every-list-struct-and-open-object-is-one-jsonb-column.md): every list, struct and open object is one jsonb column.
- [ADR 0022](./docs/adr/0022-a-stopped-pass-ends-within-eight-seconds-over-any-link.md): a stopped pass ends within 8 seconds over any link.

**Copied code**

- [Code copied from elt-sqlite](./docs/copied-from-elt-sqlite.md): the copies of elt-sqlite code that this package keeps, by the Rule of Three.

## Development

Run the commands from the workspace root. The tests start their own Postgres in Docker through `Postgres` of `@zukhruf/testing/postgres`.

```sh
npx nx run elt-postgresql:test        # builds, then runs the tests
npx nx run elt-postgresql:typecheck   # formats, lints, then type checks
npx nx run elt-postgresql:build       # compiles src/ to dist/
```

```
src/
  index.ts                        the exports of the package
  postgres-destination.ts         PostgresDestination: tables, the load, positions, readings and files
  postgres-table.ts               PostgresTable: the reader name, the raw table and the columns
  postgres-columns.ts             PostgresColumns: the explicit columns, and the columns of a stream schema
  postgres-column.ts              PostgresColumn: the type of each column, and the encode of its value
  postgres-identifiers.ts         the naming rule of Postgres, and rawTable
  identifier.ts                   the refusal of a name that Postgres cannot hold, and literal
  postgres-warehouse.ts           warehouse: the declaration that the host applies, with the catalog
  postgres-schemas.ts             marts and _warehouse, inMarts and inWarehouse
  postgres-session.ts             one session, the URL check, and the lock and make of a schema
  postgres-load.ts                the one connection of a run, and its record in the numbering
  postgres-writer.ts              the stage, the commit, evolve and reload of a table
  postgres-append-writer.ts       the writer of an append
  postgres-overwrite-writer.ts    the writer of an overwrite, by DELETE
  postgres-deduplicating-writer.ts the writer of a deduplicating load
  postgres-fit.ts                 the stored columns of a table, and whether they fit the stream
  postgres-shapes.ts              the statements that record the shapes of nested columns in _elt_shapes
  postgres-comments.ts            the comments of a target
  postgres-reader-view.ts         the reader view of a table, as of a position
  postgres-history.ts             the history of a table, and the row hash
  postgres-numbering.ts           commit numbers, loads and positions
  postgres-as-of.ts               PostgresReading: a reading of the database as of a position
  postgres-cursor.ts              the rows of a query in batches, each fetch within the statement limit
  postgres-files.ts               the file storage in _warehouse._elt_files
  view.ts                         View
  computed-dataset.ts             ComputedDataset
  postgres-change-log.ts          the change log of the inputs of a computed dataset
  postgres-relations.ts           the oid and the columns of each relation that a computed refresh names
  postgres-parts-table.ts         the parts table of a computed dataset with a TableRule
  postgres-rule-columns.ts        the type and the value of a rule column, a vector included
  postgres-text.ts                storedText: a string without NUL, which Postgres text and jsonb cannot hold
  postgres-indexes.ts             hnsw, PostgresIndex, and the declared indexes of a table
  postgres-views.ts               the publication of views, for View and the sync history, and readRelations: what a query reads
  postgres-dependents.ts          the views over a table, made again over its change
  postgres-privileges.ts          the privileges of a relation, kept across its change
  postgres-derived-status.ts      PostgresDerivedStatus: the status that each derived dataset keeps of itself
  postgres-claim.ts               holdClaim: whether this run may still write a derived dataset
  postgres-lineage.ts             PostgresLineage: what each derived dataset is made from
  postgres-skipped.ts             recordSkipped: the status of a dataset that the pipeline skipped
  postgres-checkpoint-session.ts  postgresSession, the port of @zukhruf/sql over a session
  postgres-sync-history.ts        PostgresSyncHistory
  postgres-sync-history-schema.ts the tables and views of the history
  postgres-passes.ts              readPassStatus and readDerivedStatus
  postgres-failure-type.ts        the failure type of an error: config, system or transient
  postgres-setup-error.ts         PostgresSetupError
```

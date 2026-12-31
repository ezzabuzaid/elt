# @eltjs/elt-sqlserver

The SQL Server destination of elt. It loads each stream of a connection into a SQL Server or Azure SQL database, with typed columns, and it does not block readers while it loads. Each target is a reader view in `marts`, which the host names, over a raw table in `_warehouse`. It also keeps the views and computed datasets that the pipeline derives. A computed dataset can keep a vector column as a native `VECTOR(n)`, so Azure SQL searches it with `VECTOR_DISTANCE` or a DiskANN index. The checkpoints of its copies and the sync history are in the same database.

The destination gives the contract of [elt-postgresql](../postgresql/README.md): the same declarations, the same columns for readers, the same positions, history, retention and sync history. A host changes its destination and nothing else. Where SQL Server is different, this README says how and why ([ADR 0001](./docs/adr/0001-the-sql-server-destination-takes-the-declarations-of-elt-postgresql.md)).

The words in these documents have one meaning each. See the glossary in [CONTEXT.md](./CONTEXT.md), and the glossary of [elt](../../elt/CONTEXT.md) for the words of all of elt.

## Use it

Install the package with the pipeline of elt:

```sh
npm install @eltjs/elt @eltjs/elt-sqlserver @zukhruf/async
```

The database must be SQL Server 2025, Azure SQL Database or Azure SQL Managed Instance, with `READ_COMMITTED_SNAPSHOT` and `ALLOW_SNAPSHOT_ISOLATION` on. The smallest program loads the rows that the host holds, through an `IterableSource` of elt:

```ts
import { SemaphoreSlim } from '@zukhruf/async';

import { Connection, Copy, IterableSource, Pipeline } from '@eltjs/elt';
import {
  SqlServerDestination,
  type SqlServerLogin,
  SqlServerSyncHistory,
  connectDestination,
  warehouse,
} from '@eltjs/elt-sqlserver';

const login: SqlServerLogin = {
  server: '127.0.0.1',
  port: 1433,
  database: 'warehouse',
  signIn: { kind: 'password', user: 'sa', password: '…' },
  trustServerCertificate: true, // for SQL Server in Docker
};
const destination = new SqlServerDestination({ login });
// The host applies the warehouse declaration before the first pass.
{
  await using dataSource = connectDestination(destination);
  await warehouse.apply(dataSource, { rows: 'keep' });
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
        { name: 'a', text: 'a' },
        { name: 'b', text: 'b' },
      ],
    },
  },
});

await new Pipeline({
  clock: globalThis,
  history: new SqlServerSyncHistory({ login }),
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

## The map

| Now (first release)                                                                                                                                                                                                                                                              | Later                                                                                                                               | Never                                                                                                                                                                  |
| -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `SqlServerDestination`: the four destination sync modes, evolve, reload, reader views, extended properties                                                                                                                                                                       | Native `VECTOR` over TDS, when tedious has it ([tedious #1841](https://github.com/tediousjs/tedious/pull/1841))                     | A search API: the retriever of `@zukhruf/retrieval` searches the vectors ([ADR 0019](./docs/adr/0019-a-vector-index-is-kept-on-a-base-table-in-marts-by-its-owner.md)) |
| Numbered commits, positions, history, readings, retention, a clear that forgets                                                                                                                                                                                                  | `float16` vector columns (`HalfVector`), for a model of more than 1,998 dimensions, such as `text-embedding-3-large` (3,072)        | System-versioned temporal tables as the history ([ADR 0001](./docs/adr/0001-the-sql-server-destination-takes-the-declarations-of-elt-postgresql.md))                   |
| `View` and `ComputedDataset`, with `vector(n)` rule columns as `VECTOR(n)` and declared nonclustered indexes; `TableIndexes` with `diskAnn()` for the DiskANN index of a base table in `marts`                                                                                   | A bulk load through Azure Blob Storage and `BULK INSERT`, as the bulk mode of Airbyte, when a load is too slow through JSON batches | An ORM, or a query builder over the reader's SQL                                                                                                                       |
| The checkpoints of the copies, `SqlServerSyncHistory` (with `derived_status` and `catalog`), `grantReading`, `readPassStatus`, `readDerivedStatus`; a login by a token credential of Microsoft Entra ID, such as a managed identity (`signIn`)                                   |                                                                                                                                     | An `mssql://` URL                                                                                                                                                      |
| The prerequisites in other packages: the `vector` rule column of elt, `dimensions` on `Embedding`, and the extraction of the rules that the destinations share ([ADR 0012](./docs/adr/0012-the-rules-that-the-destinations-share-move-into-elt-before-the-third-destination.md)) | SQL Server 2022 and older, which have no `VECTOR` and no `JSON` type                                                                | A migration of stored data between versions (elt AGENTS.md: stored data is disposable)                                                                                 |

### What the first release does

- `SqlServerDestination` with the four destination sync modes: the raw table with its `_elt_row` identity key (ADR 0003), the unique index on `_elt_key_hash` when the copy deduplicates or the columns declare a key (ADR 0004), the `MERGE` of a deduplicating commit (ADR 0005, see "Deduplication" below), the replacement by difference of an overwrite (see "Locks and commits" below), the history table, the `MS_Description` extended properties, the reader view, and `positions()`.
- The JSON batches through `OPENJSON` (ADR 0011), the check of the engine and the row versioning at each load (ADR 0010), the numbering with the rowversion of the commit row and the mark of the database copy (ADR 0002), and the clear that forgets.
- The reset and the reload: a `RESET` of the stream or of a partition, and an overwrite whose stored table no longer has the shape of its stream, load into a hidden table, which the end of the stream gives to the table by difference or swaps in (see "Shape changes" below).
- The [checkpoints](#checkpoints) of the copies, and `SqlServerSyncHistory` with the application locks of ADR 0009.
- The evolve: a load that is not an overwrite, whose stored table no longer has the shape of its stream, changes the table in place with `ALTER TABLE`, in one commit of its own, and the history follows each widening (see "Shape changes" below).
- The file columns: parsed text and references to the files of a storage (see "Files" below).
- `reading(position?)`: a session of its own that reads the database as of a position (see "Commit numbers and positions" below), `readPassStatus(login)`, and `readDerivedStatus(login)` (see "Derived status" below).
- `View`, and its rows of `derived_status` (see "Declare a view" and "Derived status" below).
- `ComputedDataset` of a `Rule` or a `TableRule`, with `text`, `blob`, `integer` and `vector(n)` rule columns, the parts table of a `TableRule`, declared indexes, and its rows of `derived_status` (see "Declare a computed dataset" below).
- A failure of the setup of the database is a `SqlServerSetupError`. Its [failure type](../../elt/README.md#failure-types) is `config`. A login without a permission that a statement of the destination or of its checkpoints needs is also `config`: a `SqlServerPermissionDeniedError` of `@zukhruf/sql`, which holds the SQL Server errors 229 and 230 (a permission on an object or a column), 262 (a permission in the database, such as `CREATE TABLE`), 297 (a permission an action needs, such as `ALTER` on the schema of a view that `sp_refreshview` refreshes) and 300 (a permission on the server). A login that the server refuses (`SqlServerAuthenticationFailedError`: wrong credentials or a disabled login) and a database that it may not open (`SqlServerDatabaseDoesNotExistError`, 4060) are `config` too, as a wrong password is in elt-postgresql, and so is a `SchemaDriftError` of a warehouse that the host did not apply (see [The warehouse](#the-warehouse)). An error that heals on a later try is `transient`: a `SqlServerDatabaseNotReachableError` (a connection that is refused or timed out), a `SqlServerConnectionClosedError` (a connection that is lost, or a session that the server ended), and a `SqlServerError` whose `isTransient` is true, such as a deadlock (1205) and the throttling errors 40613 and 40501. A `SqlServerLockTimeoutError` (1222) is `system`: the writer sets a lock timeout on the swap of a reload and on a change of shape in place (see "Shape changes" below), so a reader that holds the table for more than 3 seconds fails the copy. `run()` does not try the copy again, and the next run does. A watch loads the copy again, as after each `system` failure of a copy ([elt ADR 0043](../../elt/docs/adr/0043-a-transient-failure-is-retried-by-run-and-by-a-watch-and-a-system-failure-fails-at-once.md)). Each other error, for example a bug, is `system`. `SqlServerSyncHistory` types its own errors with the same classifier, and it also calls an object (208) or a column (207) of the history that is not there `config`: only the host's apply of the [warehouse](#the-warehouse) brings it back. No test covers 207 or 208 of the history yet. A watch stops only at a `config` failure of the history ([elt ADR 0042](../../elt/docs/adr/0042-a-system-failure-of-the-sync-history-fails-the-pass-that-met-it-not-the-watch.md)).

## Load a stream into SQL Server

```ts
import { SemaphoreSlim } from '@zukhruf/async';

import { Connection, Copy, Pipeline } from '@eltjs/elt';
import {
  SqlServerDestination,
  type SqlServerLogin,
  SqlServerSyncHistory,
  connectDestination,
  warehouse,
} from '@eltjs/elt-sqlserver';

const login: SqlServerLogin = {
  server: 'datahub.database.windows.net',
  database: 'semantic',
  signIn: { kind: 'password', user: 'elt_writer', password: '…' },
};
const destination = new SqlServerDestination({ login });
// The host applies the warehouse before the first pass.
{
  await using dataSource = connectDestination(destination);
  await warehouse.apply(dataSource, { rows: 'keep' });
}

await new Pipeline({
  clock: globalThis,
  history: new SqlServerSyncHistory({ login }),
  connections: [
    new Connection({
      name: 'sharepoint',
      source: sharepoint,
      destination,
      steps: [
        new Copy(sharepoint.driveItems, destination.table('drive_items'), {
          id: 'sharepoint:drive-items',
          syncMode: 'incremental',
          destinationSyncMode: 'append_dedup',
        }),
      ],
    }),
  ],
  admission: new SemaphoreSlim(1),
}).run();
```

- `SqlServerDestination({ login })` loads into the database of the login. Each relation that readers query is a view in `marts`, and each table of elt is in `_warehouse`, as in Postgres ([elt-postgresql ADR 0010](../postgresql/docs/adr/0010-readers-look-in-marts-and-elt-keeps-its-tables-in-warehouse.md)). The host's apply of `warehouse` makes the two schemas (see [The warehouse](#the-warehouse)).
- `destination.table('drive_items')` names the reader view `marts.drive_items`, the reader name. The destination keeps the rows of the target in the raw table `_warehouse.raw_drive_items`.
- `login` is the `SqlServerLogin` of `@eltjs/sdk-microsoft-sql-server`: the address (`server`, `port`, `database`, `trustServerCertificate`) and `signIn`, a user with a password or a token credential of Microsoft Entra ID ([ADR 0005 of the SDK](../../sdks/microsoft/sql-server/docs/adr/0005-a-login-signs-in-with-a-password-or-a-credential.md)). The destination opens its sessions through the `SqlServerDatabase` of the SDK, which gets write sessions for it.
- The login holds credentials, so `location()`, which checkpoints keep, names only the raw table. A getter gives the login to the views and computed datasets of the destination, so JSON and `util.inspect` do not show it.
- The destination checks the declarations with no connection to the database.
- A reader name follows the [naming rule](../../elt/README.md#names), with the 128 characters of a SQL Server name. `table(name)` refuses a reader name that the sync history publishes in `marts`, such as `catalog`.
- The database must be SQL Server 2025 (17.x), Azure SQL Database or Azure SQL Managed Instance with the always-up-to-date policy, because the destination uses the `VECTOR` and `JSON` types. It must keep row versions for readers: `READ_COMMITTED_SNAPSHOT` and `ALLOW_SNAPSHOT_ISOLATION` on ([ADR 0010](./docs/adr/0010-a-reading-sets-its-position-in-the-session-context-and-reads-row-versions.md)). The first load checks both, and fails with the failure type `config` and the `ALTER DATABASE` statement that turns them on.
- The destination opens a `SqlServerDataSource` of its own for each load. The data source lends a connection for one statement, and holds one connection only inside a transaction. The stages are tables of `_warehouse` named after the load, so each statement of the load can run on any connection of the data source (ADR 0022).

## What each call does underneath

| Call                                      | What happens                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| ----------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `new SqlServerDestination(…)`             | Checks the retention. No I/O                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| `pipeline.run()` → `load()`               | Opens a data source of its own. Checks the engine and the row versioning of the database, then the warehouse that the host applied. Writes the epoch at the first load. Opens a load in `_warehouse._elt_loads`                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `prepare(…)`                              | Checks `_elt_writers` and the stored table. Makes the stage tables of the stream in `_warehouse`, named after the load. Evolves a stored table that no longer has the shape of the stream, in one commit, when the copy does not overwrite. Publishes no row of the stream                                                                                                                                                                                                                                                                                                                                                                                                              |
| each operation                            | Goes to the stage in batches of at most 1,000 rows or 16 MiB, as one `NVARCHAR(MAX)` JSON parameter that `OPENJSON … WITH (…)` reads and casts for each column ([ADR 0011](./docs/adr/0011-a-batch-travels-as-one-json-parameter-that-openjson-reads.md))                                                                                                                                                                                                                                                                                                                                                                                                                               |
| each commit                               | One transaction: inserts its commit row, takes `CAST(inserted.number AS bigint)` as its number ([ADR 0002](./docs/adr/0002-a-commit-number-is-the-rowversion-of-its-commit-row.md)), then one `INSERT` from the stage into the table for `append`, or one `MERGE` for `append_dedup`, whose `OUTPUT` puts each replaced or removed row into the history. The commit of an `overwrite` or `overwrite_dedup` run replaces the rows by difference instead: one `DELETE … OUTPUT deleted.*` into the history, then one `INSERT` ([ADR 0005](./docs/adr/0005-a-commit-is-one-merge-whose-output-keeps-the-replaced-rows-in-the-history.md))                                                  |
| the first commit of a stream              | Also makes the table, its clustered `_elt_row` key ([ADR 0003](./docs/adr/0003-a-raw-table-numbers-its-rows-with-an-identity-column.md)), the unique index on `_elt_key_hash` ([ADR 0004](./docs/adr/0004-a-key-is-indexed-by-its-hash.md)), the extended properties and the reader view                                                                                                                                                                                                                                                                                                                                                                                                |
| the first commit of each load             | Also records the writer of the table, also when the table exists                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| a change of shape or the swap of a reload | `SET LOCK_TIMEOUT 3000`, `ALTER TABLE` or two `sp_rename` calls, then `sp_refreshview` for each view over the table ([ADR 0006](./docs/adr/0006-a-change-of-a-table-refreshes-the-views-over-it.md))                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| `positions(after)`                        | Reads `MIN_ACTIVE_ROWVERSION()`, then `_elt_commits` and `_elt_loads` in one `SNAPSHOT` transaction                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| `reading(position)`                       | Opens a connection, checks the engine and the row versioning, reads the high-water mark, begins a `SNAPSHOT` transaction, and sets `elt.position` with `sp_set_session_context … @read_only = 1`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| a refresh of a `View`                     | Opens a data source of its own. In one transaction under the lock of `marts`, reads `OBJECT_DEFINITION` of the view, and runs `CREATE OR ALTER VIEW` and `sp_refreshview` of each view over it only when the text differs. Writes each description whose stored value differs. Writes the row of `derived_status`                                                                                                                                                                                                                                                                                                                                                                       |
| a refresh of a `ComputedDataset`          | Opens a load of the dataset. In one transaction, makes the raw table, its history and its reader view, or makes the table again when its declaration changed, and removes the rows whose input is gone. Then reconciles the declared indexes with `sys.indexes`, one statement at a time outside a transaction. Then calls the rule, and for each settled call runs one transaction: it reads the row hashes of the call's keys, runs one `MERGE` of the changed rows from `OPENJSON`, whose `OUTPUT` the history keeps, and takes the settled inputs off `pending`. A `vector(n)` value goes as the JSON text of `@zukhruf/vectors/sqlserver` and lands through `CAST(… AS VECTOR(n))` |

## Columns

Inferred columns follow the stream schema, as in Postgres, with the types of SQL Server:

| JSON Schema                                     | SQL Server                                                                                                      |
| ----------------------------------------------- | --------------------------------------------------------------------------------------------------------------- |
| `string`                                        | `NVARCHAR(MAX)`                                                                                                 |
| `string` + `format: 'date'`                     | `DATE`                                                                                                          |
| `string` + `format: 'date-time'`, precision ≤ 7 | `DATETIMEOFFSET(p)`                                                                                             |
| `string` + `format: 'date-time-local'`, ≤ 7     | `DATETIME2(p)`                                                                                                  |
| `string` + `format: 'time-local'`, ≤ 7          | `TIME(p)`                                                                                                       |
| any of those three at precision 8–9             | `NVARCHAR(MAX)`, compared with a binary collation                                                               |
| `string` + `format: 'int64'`                    | `BIGINT`                                                                                                        |
| `string` + `format: 'decimal'`, precision ≤ 38  | `DECIMAL(precision, scale)`, or `NVARCHAR(MAX)` when not declared or above 38                                   |
| `string` + `contentEncoding: 'base64'`          | `VARBINARY(MAX)`                                                                                                |
| `integer`                                       | `BIGINT`                                                                                                        |
| `number`                                        | `FLOAT` (53 bits)                                                                                               |
| `boolean`                                       | `BIT`                                                                                                           |
| `array`, of any items                           | `NVARCHAR(MAX)` that holds one JSON array, with `CHECK (ISJSON(column, ARRAY) = 1)`                             |
| `object` with `properties` (a struct)           | `NVARCHAR(MAX)` that holds one JSON object with exactly those fields, with `CHECK (ISJSON(column, OBJECT) = 1)` |
| `object` with no `properties` (an open object)  | `NVARCHAR(MAX)` that holds one JSON object with any keys, with the same `CHECK`                                 |
| a `vector(n)` column of a rule                  | `VECTOR(n)`, float32, n at most 1,998                                                                           |

- SQL Server keeps time to 100 nanoseconds. Thus the `datetime2(7)` of a SQL Server source loads as `DATETIME2(7)` with no loss. Postgres keeps it as text.
- A `DATETIMEOFFSET` keeps the offset that the value had. A Postgres `TIMESTAMPTZ` does not. Readers compare two values by their instant in both.
- `DATE` starts at the year 0001. A value of the year 0000 fails its commit, and the error names the column and the key.
- Text is `NVARCHAR` (UTF-16), as in the SQL Server destination of Fivetran. A cursor of text compares with the binary order of its UTF-8 bytes, as `COLLATE "C"` does in Postgres: the comparison casts to `VARCHAR(MAX) COLLATE Latin1_General_100_BIN2_UTF8`. The collation of the database applies to the reader's own `WHERE`.
- `VECTOR` has no comparison operators and cannot be a key column. The row hash counts it, so no SQL compares it ([ADR 0004](./docs/adr/0004-a-key-is-indexed-by-its-hash.md)).
- A field that is a list, a struct or an open object is one [nested column](./CONTEXT.md), whole, with all that it nests (#10098). It holds canonical JSON text, whose keys are sorted at each depth. SQL Server reads its parts with `JSON_VALUE` and `OPENJSON`. The recipe [Read the lists and objects of a stream with T-SQL](./docs/recipes/read-the-lists-and-objects-of-a-stream.md) gives a full program, and `src/nested-values.test.ts` runs each of these forms:
  - A field of a struct or of an open object: `JSON_VALUE(address, '$.city')`. Put a key with a space in double quotes: `JSON_VALUE(extra, '$.a."a key"')`.
  - The items of a list of scalars: `CROSS APPLY OPENJSON(amounts) WITH (v float '$') AS j` gives one row for each item.
  - The items of a list of structs: `CROSS APPLY OPENJSON(variants) WITH (gtin nvarchar(20) '$.gtin', sizes nvarchar(max) '$.sizes' AS JSON) AS v`. `AS JSON` gives the inner list as text, which a second `OPENJSON(v.sizes)` opens. `OUTER APPLY` keeps an item whose inner list is empty.
  - Base64 bytes: `BASE64_DECODE(CAST(s.scan AS varchar(max)))`. An `int64` and a `decimal` are the text that the source sent, so give their type in the `WITH`, such as `price decimal(38, 10) '$.price'`.
- The numbers inside a nested column are the text that JavaScript writes for each, such as `1e+37`. The `json` type is not used, because it stores `2.5e-20` as 0 and refuses `1e37` (#10127). A `float` of SQL Server reads `5e-324` as 0, and the stored text keeps it (`src/nested-values.test.ts`).
- `marts.catalog` shows the [recorded shape](./CONTEXT.md) of a nested column as its `data_type`, such as `text[]`, `integer?[][]` or `struct(city text, floor integer?)`, where `?` marks a part that may be null. An open object is `json`.
- A nested column cannot be a key (`src/sql-server-column.ts`). `columns` has no builder for one: take it from `SqlServerColumns.fromSchema(schema)`.
- SQL Server reads JSON of at most 128 levels of lists and objects. A field that declares more fails when the run configures its copy, after the source gives its catalog, and not in `new Pipeline`. A value of an open object that nests deeper fails its copy when the load writes it. Both errors name the field (`src/nested-values.test.ts`).
- Explicit columns are `columns.text`, `integer`, `int64`, `real`, `boolean`, `date`, `timestamp`, `localTimestamp(field, precision)` and `blob(field)`, with `.notNull()` and `.primaryKey()`, as in Postgres.
- Table, view and column names follow the [naming rule](../../elt/README.md#names). SQL Server keeps 128 characters of a name. A longer name keeps its first 119 characters, then `_` and the first 8 hex digits of the SHA-256 of the field or the requested name. The destination compares names without case, as SQLite does, because the default collation of a database does so. It reserves `loaded_at`, `committed_in`, `replaced_in`, `_elt_row`, `_elt_row_hash` and `_elt_key_hash`.

## Store vectors

The computed dataset of an [`Embedding`](../../embedding/README.md) rule keeps its vectors in a `VECTOR(n)` column. The rule says how many dimensions its model gives, as a pgai vectorizer does ([ADR 0007](./docs/adr/0007-a-rule-column-can-be-a-vector-with-a-fixed-number-of-dimensions.md)):

```ts
import { openai } from '@ai-sdk/openai';

import { ComputedDataset } from '@eltjs/elt-sqlserver';
import { Embedding } from '@eltjs/embedding';

new ComputedDataset({
  into: marts,
  name: 'staff_passage_vectors',
  description: 'The vector of each staff passage.',
  from: [passages],
  compute: new Embedding({
    model: openai.embedding('text-embedding-3-small'),
    dimensions: 1536,
    clock: globalThis,
    key: 'id',
    fields: ['text'],
  }),
});
```

- The raw table `_warehouse.raw_staff_passage_vectors` has the column `vector VECTOR(1536)`. A value is the JSON text of `toSql` of `@zukhruf/vectors/sqlserver`, with 9 significant digits, which keeps each float32 value; the commit casts it with `CAST(… AS VECTOR(1536))`.
- A rule column of more than 1,998 dimensions fails the constructor of `ComputedDataset` with a `TypeError` that names the column and the limit of a float32 `VECTOR`.
- A computed dataset declares no vector index. Its tables are in `_warehouse`, which readers do not read, and `VECTOR_SEARCH` uses a vector index only when its `TABLE` is a base table, not the reader view ([ADR 0019](./docs/adr/0019-a-vector-index-is-kept-on-a-base-table-in-marts-by-its-owner.md)). The type of `indexes` refuses one.
- The retriever of `@zukhruf/retrieval` searches the vectors, with the filter and the model of the search.

### Keep a vector index on a table of marts

A vector index belongs to a base table in `marts` that its owner keeps, such as the passage vectors that a member of a vectorizer writes. The owner declares the index with `TableIndexes` and `diskAnn()`, and calls `reconcile` when it has made the table:

```ts
import { TableIndexes, diskAnn } from '@eltjs/elt-sqlserver';

const indexes = new TableIndexes({
  owner: 'Vectorizer docs',
  table: 'marts.docs_passage_vectors',
  columns: [
    { name: 'id', type: 'nvarchar(450)' },
    { name: 'vector', type: 'vector(1536)' },
  ],
  indexes: [
    { type: 'vector', column: 'vector', metric: 'cosine', build: diskAnn() },
  ],
});
await indexes.reconcile(connection);
```

- The statement is `CREATE VECTOR INDEX [ix_elt_<hash>] ON marts.docs_passage_vectors ([vector]) WITH (METRIC = 'cosine', TYPE = 'DiskANN')`. `reconcile` drops each `ix_elt_` index that is no longer declared and makes each declared one that is missing, one statement at a time and outside a transaction, since SQL Server makes a vector index only there (error 574). An index of another name stays.
- The constructor refuses, with a `TypeError` that starts with `owner`, a column that `columns` does not have, a vector index on a column that is not a vector, and an index key of a `(max)` type or a vector (errors 1919 and 1978).
- Azure SQL Database makes the index with no preview feature. SQL Server 2025 in Docker makes it only with `PREVIEW_FEATURES` on, on a table whose clustered key is one `int` column (error 42217), and over at least 100 vectors (error 42266); a table with the index then refuses each write (error 42231) ([ADR 0013, probe](./docs/adr/0013-a-computed-dataset-declares-its-indexes-and-the-destination-reconciles-them.md#probe-2026-11-21-vector-indexes-in-sql-server-2025-in-docker)).
- An index made on an empty table starts as an exact index, and Azure SQL builds its graph after the rows come ([ADR 0013, Azure probe](./docs/adr/0013-a-computed-dataset-declares-its-indexes-and-the-destination-reconciles-them.md#probe-2026-11-21-vector-indexes-on-azure-sql-database)).

## Files

SQL Server takes the same `text().from(file).parse(parser)` and `text().from(file.store(storage))` declarations as SQLite and Postgres. See [stored files](../../elt/README.md#stored-files-and-document-parsing) in elt.

- Parsed content is `NVARCHAR(MAX)`. A reference to a file of a storage is `NVARCHAR(MAX)` too.
- A plain `blob()` column stores an inline `VARBINARY(MAX)` value. Its bytes go to the server as base64 text in the JSON batch, which `OPENJSON` reads as `varchar(max)`: `BASE64_DECODE` does not take `nvarchar` (error 8116, [ADR 0011](./docs/adr/0011-a-batch-travels-as-one-json-parameter-that-openjson-reads.md)).

`destination.files()` gives a [database file storage](../../elt/README.md#files-in-the-database): the copy stores each file in the database, and a `DocumentText` reads it from there, so a writer whose container gets a fresh disk keeps its files.

```ts
await using files = destination.files();
const documents = destination.table('documents', (c) => [
  c.text('id'),
  c.text('documentRef').from(source.driveItems.file.store(files)),
]);
new DocumentText({
  parser: () => parser,
  files,
  column: 'documentRef',
});
```

- The table is `_warehouse._elt_files`, which readers of `marts` do not see: `[scope] char(64)`, the SHA-256 of the scope; `[name] varchar(128)`, the SHA-256 of the bytes and the short source extension; `[n] bigint`, the place of the chunk from 0; and `[bytes] varbinary(max)`, at most 4 MiB. The key is `([scope], [name], [n])`. The host makes the table with `warehouse` (see [The warehouse](#the-warehouse)); the storage only checks it, once, when it connects.
- `[scope]` and `[name]` compare by their bytes (`COLLATE Latin1_General_BIN2`), so `a.PDF` and `a.pdf` of the same bytes stay two files in a database whose collation ignores case ([ADR 0015](./docs/adr/0015-the-file-storage-compares-the-names-of-its-files-by-their-bytes.md)).
- Each chunk goes as base64 in one JSON parameter, as a plain `blob()` does.
- The ref is `<scope hash>/<name>`. The `MS_Description` of the ref column begins with the `reference` of the storage: "Name of a copy of the source file bytes in table _warehouse._elt_files of this database: the SHA-256 of its scope, a slash, and the SHA-256 of the bytes with a short source extension. Kept only while a row references it. Not the source file name, a URL or extracted text."
- The storage holds one `SqlServerDataSource` of its own with the login of the destination, from its first call to its dispose, and sends its statements one at a time, so many saves at once hold one connection of it.
- A file of one chunk is one `INSERT … SELECT … WHERE NOT EXISTS` under the name of its bytes, whose check holds the key range with `UPDLOCK, HOLDLOCK`, so a save of the same file on another session waits and then finds it. A longer file writes its chunks under a pending name, and one `UPDATE` renames them when the scope has no file of that name. Each statement commits on its own, before the rows that name the file commit. The reconcile keeps each file that a row of the target, of its history or of the hidden target of a reload names.
- A ref that the table does not hold fails the row of a `DocumentText` with `Table _warehouse._elt_files has no stored file <ref>. Reload the copy that stored it to store the file again.`, unless the row has a text that the same parser made ([elt ADR 0053](../../elt/docs/adr/0053-a-computed-refresh-keeps-an-output-whose-input-its-rule-cannot-identify-now.md)). A login without a permission is a `config` failure, as for the destination.
- Recipe: [store files in the database and read their text](./docs/recipes/store-files-in-the-database-and-read-their-text.md).

## Descriptions

The descriptions of the source become `MS_Description` extended properties of each table, view and column (`sp_addextendedproperty`, `sp_updateextendedproperty`), the property that SQL Server Management Studio and the SQL Server source of elt read. A property whose stored value has the bytes of its description stays as it is, so a start whose declarations did not change writes no property: SQL Server keeps no versions of metadata, and each write fails each `SNAPSHOT` reading that began before it and reads the object, with error 3961 ([ADR 0017](./docs/adr/0017-a-start-writes-no-description-that-sql-server-already-holds.md)). The rules are those of [elt-postgresql](../postgresql/README.md#descriptions), with one difference: a load into a raw table that fits writes the changed descriptions of the reader view, but not those of the raw table. The raw table gets them when a load makes, evolves or swaps it. There is an exception: a load whose first commit goes into the hidden table of a [reload](#locks-and-commits), such as after a `RESET` at its start, and whose raw table takes the rows in place at the end, writes no description of the reader view either. The next load that does not start with a reload writes those of the reader view. A [kept column](#kept-columns) keeps its last description in the raw table (a run on SQL Server 2025, 17.0.5065.9; [source](./src/sql-server-writer.ts)). An extended property holds at most 7,500 bytes; a longer description fails the declaration of the copy before a connection reads.

## Locks and commits

- As in Postgres, a load takes no schema lock but the lock of `@zukhruf/schema-drift` that its checkpoint store takes at its first operation while it provisions the two checkpoint tables, and no transaction stays open between commits. Each commit is one short transaction.
- A load works through a `SqlServerDataSource` of `@zukhruf/sql`, which holds a connection only inside a transaction. It stages each stream in tables of `_warehouse` named after the load, so a connection that the server ends takes no staged row with it, and the next load of the database drops the stages of a load that is no longer open. No session runs `SELECT 1` when it is idle (ADR 0022).
- Readers never wait for a load: with `READ_COMMITTED_SNAPSHOT` on, a reader reads the last committed version of each row. A `DELETE` or a `MERGE` that escalates to a table lock does not block them.
- Of the tables that the targets of one database share, the destination makes only the two checkpoint tables, through its checkpoint store at its first operation ([checkpoint ADR 0021](https://github.com/JanuaryLabs/zukhruf/blob/main/packages/checkpoint/docs/adr/0021-the-store-provisions-its-two-tables-at-its-first-operation-and-keeps-their-rows.md)); the host applies the others with `warehouse` (see [The warehouse](#the-warehouse)). The publication and the withdrawal of a view take the lock of `marts` ([ADR 0009](./docs/adr/0009-each-lock-is-an-application-lock-of-sql-server.md)).
- The open of a load takes a transaction lock of `sp_getapplock` on `_warehouse._elt_loads` before it inserts the row of the load, so the opens of a database take turns. The open closes each open load of its owner with an `UPDATE`, which reads each row of the table with an update lock, because the owner is `NVARCHAR(MAX)` and has no index. Without the lock, two connections of one pipeline that open their loads at the same time each hold the row that it inserted and wait for the row of the other, and SQL Server stops one of them with error 1205 ([ADR 0009](./docs/adr/0009-each-lock-is-an-application-lock-of-sql-server.md)).
- The first commit of a load into an existing table locks only the owner of that table in `_warehouse._elt_writers`, by the primary key, so it does not wait there for a commit of another table. It can still wait in the system catalog for an open commit that makes another table. A clear of the same table locks that owner first and keeps the lock to its end, so it and the first commit of a load run one at a time ([ADR 0024](./docs/adr/0024-a-commit-reads-the-owner-of-its-target-by-its-key.md)).
- A commit applies the retention in its own transaction (see "Commit numbers and positions" below). It deletes the commits before `min_valid` by a range of the rowversion, which seeks the primary key, so it reads no commit row of another commit. It deletes the closed loads that have no commit `WITH (READPAST)`, so it skips each row of `_elt_loads` that another transaction holds, such as the row that an open inserted; the retention of a later commit deletes a load that it skipped. Without them, two commits that apply the retention at once, or a retention and an open, wait for each other, and SQL Server stops one with error 1205 ([ADR 0009](./docs/adr/0009-each-lock-is-an-application-lock-of-sql-server.md)).
- The history records the checks of a connection in one transaction, with one `UPDATE` of `_warehouse.stream_upstreams` for each stream, or an `INSERT` when the row is not there. The `UPDATE` finds its row by the SHA-256 of the connection name and of the stream name, which is the primary key, so it seeks the row and locks only that row. The record of a pass writes the same rows. Thus each record first takes a transaction lock of `sp_getapplock` on `_warehouse.stream_upstreams` and the connection. Without it, two records of one connection that insert one row at once fail with error 2627, and two that write the same rows in different orders with error 1205. An `UPDATE` that compares the names reads each row of the table with an update lock, and two connections of one watch that record their checks at the same time each hold the rows of their own streams and wait for the rows of the other, and SQL Server stops one with error 1205 ([ADR 0009](./docs/adr/0009-each-lock-is-an-application-lock-of-sql-server.md)).
- A deduplicating commit merges the stage of one stream into its table with one `MERGE` on `_elt_key_hash`. Under `replace`, the result is the same as when the operations apply one at a time, in the order of the source. Under `cursor_newer`, the operation with the greatest cursor of each key applies, and only when its cursor is greater than the cursor of the row, as in Postgres ([elt ADR 0032](../../elt/docs/adr/0032-a-deletion-older-than-the-stored-row-deletes-nothing.md)). The `OUTPUT` of the `MERGE` gives each row that it updated or deleted, and the same statement inserts them into the history ([ADR 0005](./docs/adr/0005-a-commit-is-one-merge-whose-output-keeps-the-replaced-rows-in-the-history.md)). See "Deduplication" below.
- An overwrite replaces the rows by difference with `DELETE`, not `TRUNCATE`: `TRUNCATE` takes a schema modification lock, and readers wait for it. The rows of the table and the records of the commit match as multisets of row hashes: the k-th row with a hash matches the k-th record with that hash, by the order of `_elt_row` and of the stage. A row with no match goes, and the same statement keeps it in the history (`INSERT INTO <history> SELECT … FROM (DELETE … OUTPUT deleted.*)`). A row with a match stays with its `committed_in` and its `loaded_at`. A record with no match enters. An `overwrite_dedup` matches only the record of each key that its reduced stage keeps. A reset deletes its scope in the same way.
- A row is told apart by `_elt_row`, its identity number, where Postgres uses `ctid` and SQLite uses `_rowid_` ([ADR 0003](./docs/adr/0003-a-raw-table-numbers-its-rows-with-an-identity-column.md)).
- The writer of each table is in `_warehouse._elt_writers`, by the [target ownership](../../elt/README.md#target-ownership) rule.

Shape changes:

- When the columns, types, [recorded shapes](./CONTEXT.md) or `NOT NULL`s of a stored table do not fit the stream, or its stored reader view does not show exactly the columns of the stream, and the copy does not overwrite, the load evolves the table in place before it reads, in one commit of its own: `ALTER TABLE … ADD` a nullable column, and `ALTER COLUMN … type`. A missing reader view does not by itself make the load evolve the table ([source](./src/sql-server-fit.ts)); see [Reader views](#reader-views). It drops no column that the stream lost (see [Kept columns](#kept-columns)). The reader view is made again over the result. A column that is `NULL` in every row takes any new type or shape with no conversion: the load drops it and adds it again, with the permissions of the table. Before a conversion, each stored value that is not null must convert back to itself (`TRY_CAST(TRY_CAST(column AS new) AS old) = column` for each row), so `1.5` in `FLOAT` fails the load to `BIGINT` and names the column. A conversion from `NVARCHAR(MAX)` is the parse that the load applies to each new value, so it has no check, and a value that it cannot parse fails the `ALTER`. A failure leaves the table as it was. The load drops its own `CHECK` of a nested column before it makes the column again. A `CHECK` of the host on the column stays: SQL Server alters or drops no column that a `CHECK` reads, so the evolve fails the copy with error 5074, which names the `CHECK`, where Postgres converts the column under it. `VECTOR` converts only to and from text, so a change of the dimensions of a rule column makes the raw table again.
- The evolve never converts a nested column whose shape changed, a scalar that became nested, or a nested column that became a scalar (`src/nested-values.test.ts`, #10098). The type can be `NVARCHAR(MAX)` before and after, so the load compares the declared shape with the recorded shape in `_warehouse._elt_shapes`:
  - While a row holds a value of the column, and the column never left the stream, the copy fails with a `StoredRowsRefusedError` that gives both shapes, such as `column part is integer[] in the table, and is text[] in the stream`. The rows, the recorded shape and the checkpoint stay. [Clear](../../elt/README.md#target-ownership) the copy to load it again.
  - When the column is `NULL` in every row, it takes the new shape in place. The rows and the checkpoint stay.
  - A [returning column](#kept-columns) with another type or shape starts empty, so no stored value refuses it (`src/kept-columns.test.ts`).
  - Two kinds of copy load a changed shape with no clear. An overwrite reloads into a hidden table, because it keeps none of the stored rows. A stream that declares `listsEveryRow` reloads from its upstream in the same way, unless its copy loads with `append` (`reloadMode` and `afterRefusal` in elt's `reload-mode.ts`).
- A row with a value in a column that the evolve converts or makes again changes or loses the value, so it is a new version in the commit of the evolve. When the history can follow the evolve (see the next item), because each change of type is a [widening](./CONTEXT.md) and no nested column changes its shape, it keeps the row as it was. Otherwise the commit expires each position before it, so no position reads the row as it was (runs on SQL Server 2025, 17.0.5065.9). The row hash of the row becomes `NULL`, which matches no record until a commit writes the row again. Under `cursor_newer`, an `append_dedup` load with no open reload writes it again only for a record with a greater cursor (runs on the same server). A column that the evolve adds is `NULL` in each row, which a row hash does not count, so it makes no new version. A column that leaves the stream keeps its values in the raw table, so it makes no new version either. An evolve that keeps no row and expires no position takes back its commit row.
- The history follows the evolve: it takes each new column, nullable, has each [kept column](#kept-columns), and converts its column for a widening, so each position stays readable. A column that the table loses, in the swap of a reload or by hand, stays in the history. Any other change of type, and each changed shape of a nested column, expires each position before the commit of the evolve. This is so also when the column is `NULL` in every row of the table, when it is a returning column, or when the table lost the column and a later change adds it back with another type or shape (see "Commit numbers and positions" below).
- The stored key hashes cannot be made again from the stored rows. Thus an evolve of a table whose key or key types changed refuses its stored rows, as a value that a new type refuses does, with no change to the table; clear the copy to load it again.
- A stream that declares `listsEveryRow` ([ADR 0052](../../elt/docs/adr/0052-a-stream-whose-every-sync-lists-every-row-declares-it-so-a-destination-can-load-it-again-from-its-upstream.md)) does not fail on such a refusal, unless its copy loads with `append`, whose table keeps the rows of past syncs that the upstream may no longer hold. When the new type refuses a stored value (a conversion that would change it, a `SqlServerInvalidInputValueError` of `@zukhruf/sql` (8114, 245, 241), or error 8115, 257 or 529), a row holds a value of a column that never left the stream and whose nested shape changed, or the key hashes are of another key, the commit of the evolve rolls back and the load reloads the stream into a hidden table, as an overwrite does. Thus a changed key reloads a listed stream. The checkpoint of every partition resets, so the source sends every row again, and each file again, and when the stream ends with no failure, the hidden table is swapped in. A null under a new `NOT NULL`, a `SqlServerNullConstraintViolationError` (515), fails the copy of every stream, since a reload would meet it again. Any other error of the change refuses no stored row and fails the copy as it is, with its own failure type, such as a lock timeout, a `SqlServerLockTimeoutError` (1222), a deadlock, a `SqlServerTransactionWriteConflictError` (1205), an index or a `CHECK` of the host on a column that the change converts or makes again (5074), or a `CHECK` of the host that the evolve's write of a changed row breaks, a `SqlServerCheckConstraintViolationError` (547). A stored table whose rows fit evolves in place and keeps its checkpoint.
- A change waits at most 3 seconds for readers (`SET LOCK_TIMEOUT 3000`), because `ALTER COLUMN` takes a schema modification lock, which also blocks readers that use row versions. Then it fails the copy until the next run.
- A reload goes into a hidden table `_elt_next_<hash>`, which readers do not see, and no commit into it keeps a row in the history. The end of the reload gives its rows to the table by difference when the shapes agree, as an overwrite replaces its rows, and swaps it in when they do not. The shapes also agree when the table has [kept columns](#kept-columns) beside those of the stream: a reload by difference leaves these columns in the table, and a swap does not. A reload that fails continues at the next run, and a new `RESET` starts it again.
- A `RESET` of a partition reloads only that partition, as Delta Lake's `replaceWhere` replaces only the rows of its condition ([elt ADR 0024](../../elt/docs/adr/0024-a-reset-of-a-partition-reloads-it-into-a-hidden-target.md)). The rows of the reloaded partitions go to the hidden table, the rows of the others go to the table, and a deletion whose key does not name its partition goes to both. `_warehouse._elt_reloads` keeps the partitions of an open reload, so a run that continues it reloads the same ones. A partition condition compares text in a binary collation, so `a` and `A` are two partitions.
- The swap is one transaction, and it waits for readers as a change does. It gives the rows of the hidden table the number of the commit, keeps each row of the old table in the history, renames the old table and then the hidden table with `sp_rename`, and drops the old table. The history takes each new column, nullable, and converts its column for a widening. Any other change of the type, or a change of the recorded shape, of a column that the history keeps drops the history and expires each position before the swap, because the history holds one type and one shape for each column. The swapped-in table has only the columns of the stream, so each [kept column](#kept-columns) and each column that a host added goes. The swapped-in table takes the grants of the old one, as Snowflake's `COPY GRANTS` does, and `CREATE OR ALTER VIEW` defines the reader view again over the new columns, with its grants.
- The views over the table read the new table after the change: SQL Server finds the tables of a view by name, so the destination only runs `sp_refreshview` for each of them. A change that a view `WITH SCHEMABINDING` stops, such as a swap, fails, and the destination names the schema-bound views in its error; an added column goes through. A view whose SQL no longer compiles after the change fails the change, and the error names the view: one that reads a column that leaves the reader view, or that a swap leaves out of the table (207), passes a converted column to a comparison, an operator or a function that does not take its new type (206, 402, 8116), or reads (209) or lists (4506) a name that an added column now repeats. Any other error of `sp_refreshview`, such as 297 of a login without `ALTER` on the view, fails the change as it is ([ADR 0006](./docs/adr/0006-a-change-of-a-table-refreshes-the-views-over-it.md)).

### Kept columns

A [kept column](./CONTEXT.md) is a column that the raw table stores and the stream no longer has. A load that evolves the table, or that writes into a table that fits, does not drop it. Only the swap of a [reload](#locks-and-commits) leaves it behind. See [ADR 0006 of elt](../../elt/docs/adr/0006-a-stream-whose-fields-change-keeps-its-rows-and-its-checkpoint.md). The tests are in `src/kept-columns.test.ts`, unless a bullet names another source. "A run" in this section is a run on SQL Server 2025 (RTM-CU11, 17.0.5065.9) in Docker on 2026-12-25.

An overwrite does not evolve its table:

- **When the stored table does not fit the stream**, for example because the stream lost a column that the reader view still shows, the overwrite swaps in a table with only the columns of the stream. The lost column, each kept column and each column that a host added go. An overwrite that fails leaves the old table whole.
- **When the stored table fits**, the overwrite changes the rows by difference. A column that an earlier load kept, or that a host added, stays. In each row that the overwrite adds or replaces, a column that the stream lost holds `NULL`, and so does an ordinary column of a host that has no `DEFAULT`. The values differ (a run):
  - **In a column that the stream lost**, no value that a load wrote stays in the raw table. The row hash of a stored row counts each value that is not null, by the name of its column ([source](./src/sql-server-history.ts)), and a new record does not have the column. So the overwrite replaces each row with such a value, also when its other values are the same, and only the [history](#commit-numbers-and-positions) keeps the value.
  - **In a column that a host added**, a value stays in each row that the overwrite leaves as it is, because the row hash does not count the column.

The next bullets are about a copy that evolves its table, one that loads with `append` or `append_dedup`:

- **While the column is away**, the raw table keeps it, nullable, and the reader view and `marts.catalog` do not show it. A reader that names it in the reader view gets error 207, `Invalid column name 'note'` (a run).
- **A view of a host** that reads the column from the raw table keeps working (`src/evolve.test.ts`). A view of a host that reads it from the reader view fails the copy before it reads. The error names the view, and the reader view and the checkpoint stay as they were.
- **An index of a host** on the column stays, and the copy loads (`src/evolve.test.ts`).
- **A row that a load writes again** holds `NULL` in a column that the stream lost, and the [history](#commit-numbers-and-positions) keeps the value that it had. Each other row keeps its value. A reload in place, such as after a `RESET`, matches rows by the same row hash as an overwrite, so no row that it reloads keeps a value that a load wrote in the column. The history keeps the value.
- **A returning column** is a kept column that the stream has again. With the same type and shape, readers see its stored values again. With another type or shape, the load makes it again empty, so no old value fails the copy. When the reader view is missing, the load cannot know that the column was away, so it converts the values as for a column that never left.
- **The stored name tells a returning column**, not the field. For example, the field `unit price` leaves the stream, and later a new field `unit-price` arrives. Both have the stored name `unit_price`, so the new field shows the stored values of the old one (a run).

A field whose name changes only its case is the same column for each copy, because the destination compares names without case. Readers see the new name. In a copy that evolves its table, the values stay under the rules above. An overwrite loads too, and a position before it reads the old rows.

### Add a column to the raw table

A host can add a column of its own to a raw table with `ALTER TABLE`. The reader view does not show it. The swap of a reload leaves it behind, as it does a kept column.

- **An ordinary column** is a kept column. It stays, the history takes it before the history keeps a row, and it holds `NULL` in a stored row that an `append_dedup` load updates (`src/kept-columns.test.ts`). A row that a load inserts takes the `DEFAULT` of the column, if it has one. The rows that an overwrite or a reload in place replaces are such rows too (a run). A `NOT NULL` column makes the table not fit: an `append` or `append_dedup` load makes the column nullable, and an overwrite swaps in a table without it ([fit](./src/sql-server-fit.ts), [writer](./src/sql-server-writer.ts)).
- **A computed column or a `rowversion` column** is not a kept column, because SQL Server computes its value. No load writes it, and the history does not have it. A load can still evolve the table and refresh the views over it (`src/kept-columns.test.ts`).

The limits, which runs on the same server showed:

- **A stream field with the name of a computed column of the host** fails each run of a copy that evolves its table with error 2705, `Column names in each table must be unique`, until the host drops its column. An overwrite swaps in a table without the column of the host, so it loads.
- **A computed column that reads a stream column** stops the evolve that changes the type of that column. The copy fails with error 5074, also when the stream column comes back with another type. The runs used `append_dedup`; an `append` copy runs the same evolve ([source](./src/sql-server-writer.ts)).
- **A computed column that calls a function that reads data** cannot be in an `OUTPUT` clause. By the text of the error, SQL Server assumes that a function without `SCHEMABINDING` reads data. A commit that writes records into the raw table of an `append_dedup` copy, or of an overwrite whose table fits, then fails with error 4186, also when it only adds a row.
- **The period columns of a system-versioned table**, declared `HIDDEN`, are not left out as computed columns are. After a host turns `SYSTEM_VERSIONING` on, each load fails: with error 13599 for `append` and `append_dedup`, and with error 207 for `overwrite`. No run had period columns that are not `HIDDEN`.
- **A host that changes the type of its own column**, also from `nvarchar(50)` to `nvarchar(100)`, expires earlier positions. The history follows only the [widenings](#commit-numbers-and-positions) of the types that elt declares. The next load of an `append_dedup` copy then expires each position before its commit.

### Remove a kept column by hand

The raw table keeps a column until a swap leaves it behind or a person removes it. Remove it after a load has made the reader view without the column, and while no pass runs, because a running load can still name the column in its next statement ([source](./src/sql-server-deduplicating-writer.ts)).

Before the `DROP COLUMN`, set `_elt_row_hash` to `NULL` in each row that holds a value of the column. Without this `UPDATE`, the [row hash](./CONTEXT.md) of a row can still count the removed value when the column comes back. When the source then sends the same row, with no deletion of its key, an `append_dedup` load that swaps no table in skips the row, and the column stays `NULL` in it.

First drop each `CHECK` and each index of a host on the column, because SQL Server [drops no column that one of them uses](https://learn.microsoft.com/en-us/sql/t-sql/statements/alter-table-transact-sql), and each view `WITH SCHEMABINDING` that reads it. Each of them fails the `DROP COLUMN` with error 5074 (runs). Run the two statements in one transaction:

```sql
BEGIN TRANSACTION;
UPDATE _warehouse.raw_items SET _elt_row_hash = NULL WHERE note IS NOT NULL;
ALTER TABLE _warehouse.raw_items DROP COLUMN note;
COMMIT;
```

When SQL Server refuses the `DROP COLUMN`, it rolls back the transaction, also with `XACT_ABORT` off (runs with error 5074, and with the lock timeout 1222). Without the transaction, the `UPDATE` stays. It loses no value. But when the column comes back and the source sends a row whose row hash is still `NULL`, an `append_dedup` load with `replace` writes the row as a new version, also when no value changed (a run).

A [nested column](./CONTEXT.md) has a `CHECK` with `ISJSON`, and SQL Server gives the `CHECK` its name. While it is there, `DROP COLUMN` fails with error 5074. Drop the `CHECK` first. The subquery takes only one `CHECK` on the column, so it fails while a `CHECK` of a host is there too:

```sql
BEGIN TRANSACTION;
UPDATE _warehouse.raw_items SET _elt_row_hash = NULL WHERE parts IS NOT NULL;
DECLARE @drop nvarchar(max) = (
  SELECT N'ALTER TABLE _warehouse.raw_items DROP CONSTRAINT ' + QUOTENAME(k.name)
  FROM sys.check_constraints AS k
  JOIN sys.columns AS c ON c.object_id = k.parent_object_id AND c.column_id = k.parent_column_id
  WHERE k.parent_object_id = OBJECT_ID(N'_warehouse.raw_items') AND c.name = N'parts'
);
EXEC sp_executesql @drop;
ALTER TABLE _warehouse.raw_items DROP COLUMN parts;
COMMIT;
```

The next load succeeds, and the column can come back later. A stored row then holds `NULL` in the column until a load writes the value again. With the `UPDATE`, these loads write it (runs):

- **An overwrite, or a reload after a `RESET`**, for each row that it loads, with each dedup policy. A reload of a partition covers only the rows of that partition.
- **`append_dedup` with `replace`**, in a row that no open reload covers: when the source sends the row again.
- **`append_dedup` with `cursor_newer`**, in a stored row that no open reload covers: only when the source sends the row with a greater cursor. With the same cursor, the column stays `NULL` in the row, also when another value differs. `cursor_newer` is the default for a stream that does not define its own cursor.
- **`append`** adds a row for each record, with its value. The column stays `NULL` in the rows that the table already stores, with and without the `UPDATE`.

Without the `UPDATE`, the same loads write the value, but not in a stored row whose row hash still counts the removed value and is the same as the hash of the record. That row stays as it is, with `NULL` in the column (runs). The stored hash does not count the removed value when a load wrote the row while the column was away, or when the hash is `NULL` after an evolve of another column (see "Shape changes" above).

In two cases, the load writes the value also when the two hashes are the same (runs):

- **The load swaps a table in**, so it keeps no stored row. Examples are an overwrite that is the first load with the column again, and a reload of the whole stream that opened while the column was away and is still open when the column comes back. That reload starts again.
- **A deletion of the key comes before the record** in an `append_dedup` copy, and no open reload covers the row. Under `replace`, the two can be in one commit. With each dedup policy, a deletion that an earlier commit applied removed the row, so the record enters as a new row.

Also know these facts:

- **The values that only the raw table held are gone**, also for earlier positions. The history keeps its own column with the values that it holds. When the column is back, a valid position before the removal reads the old value of a row only when a commit after that position and before the removal replaced or deleted the row, because the history then holds the row with the value. The commit can be one of a load, or of an evolve that converted another column of the row (see "Shape changes" above). In each other row the position reads `NULL`: for example, in a row that no commit replaced or deleted before the removal, and at a position between the last commit that replaced the row and the removal (runs with `append_dedup`, with each dedup policy, and for the evolve also with `append`, all with and without the `UPDATE`).
- **SQL Server does not refuse the `DROP COLUMN`** while the reader view still shows the column, but Postgres does. Each read of the reader view then fails with error 207, and the next load refuses the view. Drop the view, and the next load makes it again, with the exception that [Reader views](#reader-views) gives.

## Deduplication

An `append_dedup` copy keeps one row for each key, as in [elt-postgresql](../postgresql/README.md#locks-and-commits). The key is the key of the stream, or the `primaryKey` of the copy.

- The stage keeps each operation in the order of the source: a record, or a deletion of its key (`_elt_op`). A deletion carries the key values and its key hash, and no row hash. Under `cursor_newer` it also carries its cursor, in the cursor column.
- The rows match by `_elt_key_hash`, the SHA-256 of the JSON array of the key values, with a unique index on it. Thus two keys that differ only in case, such as `A` and `a`, stay two rows ([ADR 0004](./docs/adr/0004-a-key-is-indexed-by-its-hash.md)).
- A commit first reduces its stage to one operation for each key hash. `replace` applies the operations in the order of the source: only the operations after the last deletion of a key count, a deletion with no record after it removes the key, and the last record wins. `cursor_newer` ranks the records and deletions of a key together by their cursors: the greatest cursor wins, and the first on ties. Thus a record wins over an older deletion of its key, and a deletion wins over the older records before and after it ([elt ADR 0032](../../elt/docs/adr/0032-a-deletion-older-than-the-stored-row-deletes-nothing.md)).
- Then one statement changes the table and keeps the history: `INSERT INTO <history> SELECT … FROM (MERGE <table> USING <reduced stage> … OUTPUT deleted.*) WHERE committed_in IS NOT NULL` ([ADR 0005](./docs/adr/0005-a-commit-is-one-merge-whose-output-keeps-the-replaced-rows-in-the-history.md)). Under `replace`, a deletion deletes its row, a record after a deletion of its key replaces the row, and another record replaces the row when its row hash differs. Under `cursor_newer`, a deletion deletes its row only when its cursor is greater than the cursor of the row, and a record replaces the row only when its row hash differs and its cursor is greater. Thus on a tie the row stays. Only a record updates a row: a deletion that the guard refuses has nulls and no row hash, so the `UPDATE` clause requires a record. A record of a new key is inserted. An inserted row outputs a `deleted` row of nulls, which the history does not keep.
- A record with the row hash of the stored row leaves the row, its `loaded_at` and its `committed_in` as they are, and the history keeps nothing. A nested value counts in the row hash as its canonical JSON text, so the same object with its keys in another order makes no new version (`src/nested-values.test.ts`). A commit that changes no row takes back its commit row, so it gives no position.
- A text cursor compares by its UTF-8 bytes: `CONVERT(varchar(max), cursor COLLATE Latin1_General_100_BIN2_UTF8)`, as `COLLATE "C"` does in Postgres. Thus `B` comes before `a`, and `Ａ` (U+FF21) comes before an emoji.
- The index of the key hash is named after the table, its key and the types of the key (`_elt_key_<hash>`). After a change that gives the copy another key, or a change of the type of a key field, the stored hashes are of the old key values, so the table no longer fits, and the copy fails with no change to the table; clear the copy to load it again.
- A stored row with a null key or cursor fails the load with `Existing deduplication keys and cursors must be non-null`, as in Postgres.

## Commit numbers and positions

One numbering orders the commits of the whole database, in the schema `_warehouse`, as in Postgres. The tables and the rules are those of [elt-postgresql](../postgresql/README.md#commit-numbers-and-positions): `_elt_commits`, `_elt_loads`, `_elt_epoch` with `min_valid` and `expired_by`, positions `<epoch>:<number>`, the history of each table, the widening rule, retention, and the clear that forgets.

How SQL Server is different:

- A commit number is the `rowversion` of the commit's row in `_elt_commits`, which the commit inserts before it changes a row. `MIN_ACTIVE_ROWVERSION()` gives the lowest number that a transaction still holds, so each number below it is settled: the high-water mark is `MIN_ACTIVE_ROWVERSION() - 1`. No lock and no sequence is necessary ([ADR 0002](./docs/adr/0002-a-commit-number-is-the-rowversion-of-its-commit-row.md)).
- Numbers are not dense. Writes of other `rowversion` columns of the database and commits that rolled back are gaps, which a reader skips, as in Postgres.
- A transaction that changes no row deletes its commit row before it commits, so it takes no number that a reader sees.
- The widenings of SQL Server, which `ALTER COLUMN` converts with no loss: `BIGINT`, `BIT`, `DATE`, `DECIMAL`, `DATETIME2`, `DATETIMEOFFSET` and `TIME` to `NVARCHAR(MAX)`; `BIGINT` to a `DECIMAL(p, s)` with p − s ≥ 19; `DATE` to `DATETIME2`; `DATETIME2`, `DATETIMEOFFSET` and `TIME` to more digits of a second; `DECIMAL(p, s)` to a `DECIMAL(q, t)` with t ≥ s and q − t ≥ p − s. `FLOAT` does not widen to text, because the conversion keeps 6 digits; `VARBINARY` does not either. `BIGINT` does not widen to `FLOAT`, because past 2^53 it loses digits. Any other change of type sets `min_valid`, as in Postgres, and so does each changed shape of a nested column, whose type stays `NVARCHAR(MAX)`.

A reading as of a position:

- Each reader view reads its table as of the position in `SESSION_CONTEXT(N'elt.position')`: the rows of the table with `committed_in <= P`, and the rows of the history with `committed_in <= P < replaced_in`. A session that sets nothing reads the table as it is now. A view built on a reader view reads as of the same position ([ADR 0010](./docs/adr/0010-a-reading-sets-its-position-in-the-session-context-and-reads-row-versions.md)).
- `await destination.reading(position?)` gives `{ sql, position, at }` or `{ expired }`, as in Postgres. With no position, it reads the newest position. `sql` is a `SqlServerQueryable` of its own session, in a `SNAPSHOT` transaction, so a commit after the reading begins shows in no read. Dispose the reading to end the session.
- The position is a read-only key of the session context, so the reader cannot change it: a change fails with error 15664. Below the newest commit that the snapshot sees, the key holds the number of the position. At the newest commit, it holds the largest `bigint`, which reads each table as it is now, because a key with no value cannot be read-only ([ADR 0010](./docs/adr/0010-a-reading-sets-its-position-in-the-session-context-and-reads-row-versions.md)).
- A reading fails with error 3961, which ends its transaction, when it reads an object whose metadata changed after the reading began, such as a view that a changed declaration made again. A start of a pipeline whose declarations did not change changes no object of the database, so it fails no reading ([ADR 0017](./docs/adr/0017-a-start-writes-no-description-that-sql-server-already-holds.md)).
- A position of another epoch, past the newest commit, or before `min_valid` gives `{ expired }` with the reason, such as a clear that forgot the rows. A commit inside a pass, or a text that is not a position, is a `TypeError`.
- After the copies, a clear removes the rows and parts of a `ComputedDataset` whose input is gone or changed, in one commit that expires each position before it, so its history keeps none of them. It asks the rule for nothing ([ADR 0063 of `@eltjs/elt`](../../elt/docs/adr/0063-a-clear-removes-what-the-derived-datasets-made-of-the-rows-it-removes.md)).

## Checkpoints

The destination keeps the [checkpoints](../../elt/README.md#checkpoints) of its incremental copies in the warehouse's schema, in the tables `zukhruf_checkpoints` and `zukhruf_checkpoint_states` of a `CheckpointStore` of `@zukhruf/checkpoint` over a `SqlServerDatabase` of `@zukhruf/database/sqlserver`, on the connection of each load. The store makes the two tables at its first operation. See [ADR 0018](./docs/adr/0018-the-checkpoints-are-kept-on-the-connection-of-the-load.md).

- The store's transaction runs on the load's connection, as a commit of the load does, so a stage's merge runs in the write of the checkpoint commit, and its rows and its checkpoint commit together, exactly once.
- The store keys each row by the SHA-256 of its names, as `binary(32)`, so a key of any length fits. `SqlServerQueryable.query` of sdk-microsoft-sql-server takes text, numbers, bytes and `null` for it.
- No lease keeps a copy. A second run of a copy claims its checkpoint, and the older run's next commit throws `CheckpointFencedError` and writes nothing.
- `pipeline.reset` and `pipeline.clear` open the store on a connection of their own.

## The warehouse

The host applies the objects of a warehouse whose shape no stream decides before the first pass, and again after each upgrade of elt-sqlserver. `warehouse` is their declaration of `@zukhruf/schema-drift/sqlserver`, with the ledger in `_warehouse`, as `warehouse` of [elt-postgresql](../postgresql/README.md) is ([ADR 0020](./docs/adr/0020-the-host-applies-the-warehouse-declaration-that-the-destination-exports.md)):

```ts
import { warehouse } from '@eltjs/elt-sqlserver';
import { SqlServerDatabase } from '@eltjs/sdk-microsoft-sql-server';

{
  await using dataSource = new SqlServerDatabase(login).dataSource();
  await warehouse.apply(dataSource, { rows: 'keep' });
}
```

- It holds the schemas `_warehouse` and `marts`; the numbering (`_elt_epoch`, `_elt_loads`, `_elt_commits` and its index); `_elt_writers` and `_elt_reloads`; `_elt_shapes`, which keeps the [recorded shape](./CONTEXT.md) of each nested column; `_elt_files`; and the tables of the sync history, `derived_status` and `derived_lineage`.
- A load, a clear, `install()`, the file storage, the refresh of a `View` or a `ComputedDataset`, and `checkpoints()` only check it, and throw `SchemaDriftError`, of the failure type `config`, which names each missing or stale object. The destination runs no DDL on these objects.
- With `rows: 'keep'`, the apply makes a table of an older shape again and keeps its rows.
- Thus, in a warehouse that lacks a declared table, such as `_warehouse._elt_shapes`, each load fails with a `SchemaDriftError` that names the table, until the host applies `warehouse`. That apply, with `rows: 'keep'`, keeps the rows of each stream and the sync history (`src/index.test.ts`).
- The apply makes `_elt_shapes` empty: it records no shape for a list or an object that a table already stores. While a row holds a value of such a column, each load of its copy fails with a `StoredRowsRefusedError`, such as `column part is nvarchar(max) with no recorded shape in the table, and is text[] in the stream`, until you clear the copy (`src/nested-values.test.ts`). No clear is necessary when the column is `NULL` in every row, when the copy overwrites its table, or when the stream declares `listsEveryRow` and its copy does not load with `append`. See "Shape changes" in [Locks and commits](#locks-and-commits).
- A declaration holds no rows. The first load writes the row of `_elt_epoch`, and a load into a copy of the database, such as one restored from a backup, starts a new epoch.
- The views of the sync history and the catalog in `marts` are not in the declaration: a SQL Server declaration cannot describe them yet (zukhruf #6949). `install()` publishes them. In the same transaction it records the streams that each connection copies now in `_warehouse.connection_streams`. `stream_status`, and the `current_as_of` of `sync_status`, regard only those streams ([ADR 0055 of elt](../../elt/docs/adr/0055-the-status-of-a-connection-regards-only-the-streams-that-it-copies-now.md)).
- The tables, views and indexes of each stream, view and computed dataset are not in it either: a load and a refresh make them.
- A database user or role that reads as of a position with its own session needs the numbering and nothing else of `_warehouse`. The host grants it with `grantReading(dataSource, 'reader')` after each apply, since an apply that makes a table again drops its grants. Who may read `marts` is a grant of the database, such as `GRANT SELECT ON SCHEMA::marts`. A user that does not exist fails the grant.
- `warehouseSchema` is the name of the schema, `'_warehouse'`.

## Reader views

As in [elt-postgresql](../postgresql/README.md#reader-views): `table(name)` names the view `marts.<name>` over `_warehouse.raw_<name>`. `committed_in`, `_elt_row`, `_elt_row_hash`, `_elt_key_hash` and `replaced_in` are internal, and the reader view does not show them.

- The destination takes a view of that name for its own when the view reads exactly the raw table and its [history](#commit-numbers-and-positions), and shows only columns that the raw table stores. So it knows the reader view of the earlier columns of a stream, and makes it again.
- Any other relation of that name is refused before the load reads, and stays as it was. Examples are a view of a host over the raw table alone, and one that reads another table too. The `TypeError` names it (`src/kept-columns.test.ts`).
- Limit: a view of a host that reads exactly those two relations, with only stored columns, is taken for the destination's own ([source](./src/sql-server-reader-view.ts)).
- When the reader view is missing, for example because a host dropped it, the next load makes it again, also when the load brings no row (`src/kept-columns.test.ts`). The exception is a load that does not evolve the table, whose first commit goes into the hidden table of a reload, such as after a `RESET` at its start, and whose raw table takes the rows in place at the end. It ends with no reader view, and the next load that does not start with a reload makes the view (a run on SQL Server 2025, 17.0.5065.9).

## Declare a view

As in [elt-postgresql](../postgresql/README.md#declare-a-view). The view lives in `marts`, and the bare names of its SQL are found in `marts`, as in Postgres. Thus the SQL reads the reader views. SQL Server resolves a bare name inside a view through the schema of the view and then `dbo`, for each user; the default schema of the user takes no part ([probe of 2026-11-20](./docs/adr/0006-a-change-of-a-table-refreshes-the-views-over-it.md#probe-2026-11-20-a-bare-table-name-inside-a-view)). Name a relation of another schema with its schema, such as `_warehouse.raw_drive_items`. A missing relation is error 208 (`Invalid object name`), and the view waits only when the pipeline makes that relation: a reader view or a raw table of a copy into the same database, a view that refreshed before it, or a relation of a computed dataset that refreshed before it (its view, its raw table and those of its parts). A view over a relation that the pipeline does not make fails the refresh with the error of SQL Server. So does a view that cannot tell what it reads and is before the dataset that makes the relation in `derived`.

- The view refreshes after the derived datasets that its SQL reads, wherever they are in `derived` ([elt ADR 0060](../../elt/docs/adr/0060-the-pipeline-orders-its-derived-datasets-by-what-they-read.md)). SQL Server tells which ones: one batch makes the SQL as a view with a name of its own, reads its references from `sys.dm_sql_referenced_entities`, and rolls back (`src/sql-server-views.ts`). So the name of a CTE is not a read, and a name in another case is. A read through a stored view that the pipeline does not declare, or through a T-SQL function, counts too. While a relation that the SQL reads is not there, the view refreshes after the dataset that makes it.
- A view cannot tell what it reads when its SQL reads a synonym, another database, or a view or function whose text the login cannot see, such as one `WITH ENCRYPTION`. It cannot tell either when it calls a CLR function, a function that names a relation that is not there, a method of an `xml` column or a partition function (`$PARTITION`). The same is true when it reads an external table, or a table with a security policy or with a computed column whose function reads data. A bare name that finds a table of `dbo` cannot tell while the dataset of that name was not made yet. Name the relation itself in place of a synonym. Else put the datasets that the view reads before it in `derived`.
- elt cannot see that the view reads a dataset in the cases below. The view can then refresh before the dataset, and a computed dataset that reads the view can keep rows of an earlier refresh.
  - The host replaces a stored view or a function that the pipeline does not declare while the process runs. Start the process again after such a change.
  - The SQL names the table only in a text, as in `OPENQUERY` or `OBJECT_ID('marts.notes')`. Read the dataset by its name in the SQL of the view.
  - A security policy of a table reads the dataset, and the login of the pipeline does not see the policy, because it is in another schema where the login has only `SELECT`. Grant the login `VIEW DEFINITION` on the policy.
- The view asks once in a process, because the pipeline keeps an answer that holds all that the view reads. A view that cannot tell asks again at each refresh of the derived datasets, at most three times. A question opens a session of its own. 40 questions took 3.0 s to 4.7 s on a local SQL Server 2025, with a median of 3.1 s, and 40 sessions that run `SELECT 1` took 2.8 s to 2.9 s (2026-12-28).
- A question waits for no lock. While a load or a publication changes a relation that the SQL reads, the view may not tell. So SQL Server never ends a load for a deadlock with a question, and a question holds its own locks for about 2 ms.
- When a question cannot reach the server, no view asks that database again until a refresh of a view reached it. Thus a server that gives no answer costs one wait of 15 s, and not one for each view.
- A question needs the rights that a refresh needs, and no more: `CREATE VIEW` in the database and `ALTER` on `marts`.
- A refresh compares the stored definition (`OBJECT_DEFINITION`) with the new text, from the name of the view to its end: SQL Server keeps `CREATE OR ALTER VIEW` as `CREATE   VIEW` (probe of 2026-11-20). When they are the same, it leaves the view as it was. When they differ, `CREATE OR ALTER VIEW` changes the view in place, so it keeps its object and its grants, and `sp_refreshview` refreshes each view over it, so a view over `*` shows the new columns ([ADR 0006](./docs/adr/0006-a-change-of-a-table-refreshes-the-views-over-it.md)).
- A view that the refresh makes again must have exactly the columns that the declaration describes. The descriptions become `MS_Description` extended properties. A view over `*` gets a new column of its table when the change of the table refreshes it, and the next refresh of the view then writes the description of that column.
- While a view waits, its refresh drops the view of its name that an earlier declaration made, and each view over it, deepest first, as elt-postgresql drops a view with `CASCADE`. SQL Server keeps a view over a dropped view, and each read of it then fails with error 4413, so the refresh drops that view too. A view of the pipeline over it waits, or is made again by its own refresh. A view that someone made over it is gone.
- The publication and the withdrawal take the lock of `marts`, each in a transaction of its own.

## Declare a computed dataset

As in [elt-postgresql](../postgresql/README.md#declare-a-computed-dataset). A computed dataset keeps one output row for each key, in the table `_warehouse.raw_<name>`, beside its history. Readers query the view `marts.<name>`. The columns are the key, `input_hash`, `rule`, `status`, `error`, and the columns of the rule. A `text` column of a rule is `NVARCHAR(MAX)`, an `integer` column is `BIGINT`, a `blob` column is `VARBINARY(MAX)`, and a `vector(n)` column is `VECTOR(n)`. The key is `NVARCHAR(MAX)`, and the table is unique on the hash of the key ([ADR 0004](./docs/adr/0004-a-key-is-indexed-by-its-hash.md)). The refresh, its commits, its positions and its status follow elt-postgresql.

- The raw table also has `_elt_row`, its clustered key ([ADR 0003](./docs/adr/0003-a-raw-table-numbers-its-rows-with-an-identity-column.md)), `committed_in`, `_elt_row_hash` and `_elt_key_hash`. The constructor refuses a rule column whose name is one of these, the key, an engine column or `replaced_in`, or the name of another rule column, without case, as SQL Server compares two names.
- Each settled call of the rule is one commit: one `MERGE` on `_elt_key_hash` of the rows whose row hash changed, whose `OUTPUT` the history keeps ([ADR 0005](./docs/adr/0005-a-commit-is-one-merge-whose-output-keeps-the-replaced-rows-in-the-history.md)). A row whose values did not change keeps its commit, and a call that changes no row takes no commit number. The row hash counts a vector by its JSON text.
- When the stored columns of the raw table differ from its declaration, for example a vector of other dimensions, the refresh makes the table again in one commit: `CREATE OR ALTER VIEW` keeps the reader view, and `sp_refreshview` refreshes each view over it ([ADR 0006](./docs/adr/0006-a-change-of-a-table-refreshes-the-views-over-it.md)). When each change of type is a [widening](./CONTEXT.md), the history keeps each old row and takes the new shape. Otherwise, such as for `VECTOR(3)` to `VECTOR(4)`, it keeps none of them, because the commit expires each position before it, as a reload of a stream does. These tables have no [kept columns](#kept-columns): an ordinary column that the declaration does not have, such as one that a host added, is a difference too, and the table that the refresh makes does not have it. A computed or `rowversion` column of a host is no difference ([source](./src/computed-dataset.ts)).
- The dataset reads each relation of `from` through its reader view in one statement. A table of `from` must be loaded by a copy into the same database.
- The refresh selects from each relation only the columns in the rule's `reads` that it has.
- When `from` holds only tables, a refresh that ends `current` keeps its position in `_warehouse.zukhruf_checkpoints`: the consumer group is the dataset's name, the stream is the SHA-256 of its declaration, and the partition is `'0'`. The position holds the epoch, the high-water mark of the commit numbers taken before the reads, the rule's `fingerprint()` and its `reads`, and the identity (`object_id` and `create_date`) of each input's raw table and history and of each table, history and view of the dataset. It also holds the newest commit number (`@@DBTS`) after the last write, the mark of the outputs. The next refresh is `current` at once, with its counts as they were, when the epoch, the fingerprint and the `reads` are the same, no mark is before `min_valid`, each of those relations has the same identity, no input row has a `committed_in` after the mark, no history row of an input has a `replaced_in` after it, no refresh of the dataset, of any program, committed after the mark of the outputs, and the refresh is not the one after the passes while the dataset has `failed` rows. Otherwise it compares every input. A `View` in `from` keeps no log of its changes, so such a dataset compares every input at each refresh. See [ADR 0021](./docs/adr/0021-a-computed-refresh-keeps-its-position-and-skips-while-no-input-changed.md). The position, its claim and commit, and the skip rule are `refreshComputed`'s in @eltjs/elt ([elt ADR 0046](../../elt/docs/adr/0046-a-computed-refresh-keeps-a-consumer-position-over-the-change-log-of-its-inputs.md)); the destination gives it the change log of its inputs.
- `qualifiedName` is `marts.<name>`. A `View` that reads the dataset, its raw table or a relation of its parts refreshes after the dataset, and waits while the dataset waits and has not made them.
- `indexes` declares the nonclustered indexes of the raw table: `{ type: 'nonclustered', columns }` (see "Store vectors" above for a vector index). The constructor refuses, with a `TypeError`, a column that the table does not have, and an index key that SQL Server refuses: `NVARCHAR(MAX)`, `VARBINARY(MAX)` or `VECTOR` (errors 1919 and 1978). Thus of the engine columns only `committed_in` can be a key.
- The destination names each index `ix_elt_` and the first 16 hex digits of the SHA-256 of its declaration. Each refresh, before it writes a row, reads the indexes of the table with that start from `sys.indexes`, drops each one that is no longer declared and makes each declared one that is missing, one statement at a time and outside a transaction, since SQL Server makes a vector index only there. No row is written or computed again, and an index of another name, such as a person's own, stays ([ADR 0013](./docs/adr/0013-a-computed-dataset-declares-its-indexes-and-the-destination-reconciles-them.md)). A person's index is gone after a changed declaration makes the table again; a declared one is made again.

A `TableRule` gives many parts for one input, as in [elt-postgresql](../postgresql/README.md) and [elt ADR 0026](../../elt/docs/adr/0026-a-rule-can-give-many-parts-for-one-input.md). The raw table then keeps one output row for each key, with no rule column, and the parts table `_warehouse.raw_<name>_parts` keeps one row for each part. Readers query the view `marts.<name>_parts`: the key, `seq` (`INT`, from 0), the content columns and the place columns.

- The parts table also has `_elt_row`, its clustered key, `committed_in`, `_elt_row_hash` and `_elt_key_hash`. It is unique on `_elt_key_hash` and `seq`, because the key is `NVARCHAR(MAX)` (ADR 0004). The key hash of a part is the key hash of its output row.
- The commit of a settled call writes the output rows and their parts. A part whose row hash did not change keeps its commit. The changed parts are one `MERGE` on `_elt_key_hash` and `seq`, and the parts beyond the new count of their row are one `DELETE`; the history keeps each part that they replace or remove. A row that is `empty` or `failed` has no parts, and a removed input removes its parts in the commit that removes its output row.
- The two tables are one declaration: when either one differs from its declaration, the refresh makes both again in one commit, and `sp_refreshview` refreshes the views over each.
- `partIndexes` declares the indexes of the parts table, as `indexes` does for the raw table. Only a `TableRule` takes it.
- The constructor refuses a column of the rule named `seq` as well, in any case. `validate` refuses a copy that makes `<name>_parts` or `raw_<name>_parts`.
- `derived_status` counts the output rows, one for each key, not the parts.

## Write a kind of derived dataset in another package

A package can declare its own kind of derived dataset for a SQL Server database, for example the passages of [`@eltjs/vectorizer`](../../vectorizer/README.md). elt-sqlserver gives it the parts that its own kinds use, as [elt-sqlite](../sqlite/README.md#write-a-kind-of-derived-dataset-in-another-package) does:

- `connectDestination(destination)` gives a `SqlServerDataSource` of the database of the destination, with `XACT_ABORT ON`, as each writer of the destination uses. The caller disposes it (`await using`). The login stays private.
- `sameDatabase(destination, into)` tells whether a destination of a connection loads into the database of `into`: the same address, and the same user or the same credential object. Two logins of one database, such as those of two users, count as two databases. `View` and `ComputedDataset` use it to find the copies that make their relations, and it is `sameStore` of `knownReads`.
- `holdClaim(transaction, claim, dataset)` rejects with a `TakenError` once a run with another definition took the dataset. `claim` is the one of the `trigger` of `refresh`, and `dataset` is the relation with its schema, for example `marts.docs_passages`. Call it first in each transaction that changes a relation of the dataset: no other run can take the dataset until that transaction ends. A kind that holds a session lock for its whole refresh, as the passages of `@eltjs/vectorizer` do, calls it once, after it gets that lock.
- `new SqlServerDerivedStatus(session, dataset, kind, clock, claim)` writes the row of the dataset in `_warehouse.derived_status`. `dataset` is the relation with its schema, for example `marts.docs_passages`. `kind` is `'view'` or `'computed'`. Run the whole refresh in `record(refresh, { signal })`, as `View` and `ComputedDataset` do: when the refresh rejects, it writes `failed` with the error and rejects with that same error, and it records nothing for a stop. Inside it, call `refreshing(counts)`, `current({ ...counts, rule })` or `waiting()`, outside a transaction of the session. `rule` is the fingerprint of the rule that made the rows, or null when no rule makes them.
- `recordSkipped(into, { dataset, kind, by, claim, clock })` writes the row of a dataset that the pipeline skipped, on a session of its own. It is all that the `skip` of a kind does.
- `rawTable(name)` gives the name of the raw table of the relation `name` under the [naming rule](../../elt/README.md#names), for example `raw_docs_chunks_parts` for the parts of the computed dataset `docs_chunks`.
- `quote(name)` quotes a name for T-SQL: in brackets, with each `]` inside doubled.
- `literal(text)` gives a Unicode string literal of T-SQL: in `N''`, with each `'` inside doubled, for text that a statement cannot take as a parameter, such as the text of a view or of `EXEC`.
- `withdrawView(transaction, name)` removes the view `marts.<name>` and every view over it, deepest first, under the lock of `marts`, as a `View` does when its inputs are gone. Call it in a transaction. A kind that keeps a base table in `marts` calls it when a view stands at the name of its table, for example the `View` that a host declared before the passages of `@eltjs/vectorizer`: `DROP TABLE` of a view fails with error 3705.
- `marts` and `warehouseSchema` are the names of the two schemas (`'marts'` and `'_warehouse'`). `inMarts(name)` and `inWarehouse(name)` give the quoted, schema-qualified name of a relation in each, for example `[marts].[docs_passages]`.

A relation that the kind makes for readers is in `marts`. The `into` of the kind is the `SqlServerDestination` of its database. Its `relations` name each relation that it makes there, with its schema and without brackets, for example `marts.docs_passages`. A `View` after it that reads one waits while it is missing.

## Sync history

`SqlServerSyncHistory({ login })` is the sync history of a pipeline that loads into SQL Server, with the tables, views and rules of [elt-postgresql](../postgresql/README.md#sync-history): `_warehouse.sync_attempts`, `extraction_coverage`, `stream_upstreams`, `connection_streams`, `derived_status` and `derived_lineage`, and the views `sync_attempts`, `extraction_coverage`, `sync_status`, `stream_status`, `derived_status`, `derived_lineage` and `catalog` in `marts`. The host applies the tables with `warehouse` (see [The warehouse](#the-warehouse)); `install()` checks them, then publishes the views with their descriptions and records the streams that each connection copies now, in one transaction. Each attempt has a session of its own that holds a session lock of `sp_getapplock` on the attempt, so the next attempt of its connection finds a pass whose process stopped and records it as `failed` (elt-postgresql ADR 0009). Until that attempt, the views show the pass as `running`; those of elt-postgresql show it as `failed` at once (its ADR 0020, #9885). The `catalog` reads the `MS_Description` extended properties. It lists each view and each base table of `marts` with its columns; `kind` is `view`, `table` or `column`. elt keeps each table of its own in `_warehouse`, so a base table of `marts` is one that its owner keeps for readers, such as the passages and passage vectors of a vectorizer ([ADR 0019](./docs/adr/0019-a-vector-index-is-kept-on-a-base-table-in-marts-by-its-owner.md)); its owner describes it with `MS_Description`. The sync history keeps no row versions, so a session that reads as of a position before the newest commit fails each of its views with error 245 and the message `The sync history cannot be read as of a position: it keeps no row versions`; a reading at the newest commit reads them. `readPassStatus(login)` gives the latest pass of the database and the latest outcome of each stream of each connection, with the name of the connection, as it does for Postgres. It reads them in one statement, so it needs no `SNAPSHOT` transaction, and it reads the failed passes of a database that keeps no row versions.

## Derived status

As in [elt-postgresql](../postgresql/README.md#derived-status), from elt ADR 0025: one row of `_warehouse.derived_status` for each view and computed dataset, named with its schema, which readers see as `marts.derived_status`. The host applies the table with `warehouse`, and the sync history publishes the view. A `View` writes its row through `DerivedStatus` of elt, in a transaction of its own that holds the lock of the table; the row of `marts.record_count` has the dataset `marts.record_count`. `ComputedDataset` writes its rows in the same way, and takes the settled inputs off `pending` inside the transaction of each commit, with `GREATEST(pending - count, 0)`.

`readDerivedStatus(login)` gives `{ complete, datasets }`, as `readDerivedStatus(url)` of [elt-postgresql](../postgresql/README.md#sync-history) does. While `marts.derived_status` is of a version with no `skipped_by`, it gives `{ complete: false, datasets: [] }`. It stays so until the host applies the warehouse declaration again; until then a run throws `SchemaDriftError`.

`readDerivedStatus(login, { of: ['marts.queries'] })` gives only the named datasets and all that they read, at any depth, each with the names that it `reads` and its `fingerprint`, and in `missing` each name that no refresh recorded or whose relation is gone. The pipeline keeps them in `_warehouse.derived_lineage`, and readers see them as `marts.derived_lineage`. A view that reads a synonym or another database is not known. See [Derived datasets of a destination](../../elt/README.md#derived-datasets-of-a-destination) and [ADR 0065](../../elt/docs/adr/0065-the-pipeline-records-what-each-derived-dataset-is-made-from.md) of elt.

## Errors

| Error                                                                                                                          | When                                                                                                                                                                                                                                                                                                         | The caller's next step                                                     |
| ------------------------------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | -------------------------------------------------------------------------- |
| `TypeError`                                                                                                                    | A declaration that the destination cannot hold, such as a reader name of a relation that the sync history publishes, or a `vector(n)` column with n > 1,998                                                                                                                                                  | Change the declaration                                                     |
| `TypeError`                                                                                                                    | A field that declares more than 128 levels, when the run configures its copy: `Field "part" nests 129 levels, and SQL Server reads JSON of at most 128`                                                                                                                                                      | Declare fewer levels, or give the field as text                            |
| `TypeError`                                                                                                                    | A nested value that does not have its declared shape, such as an object with an undeclared key, a missing key or a value of another type: `Field "part" requires struct(city text) (not null)`. Also a value of an open object that nests deeper than 128 levels. The copy fails                             | Correct the record or the schema of the stream                             |
| `StoredRowsRefusedError` of `@eltjs/elt`                                                                                       | The stored rows do not fit the new shape of a stream. Its `refusal` is `'type'` when a new type, shape or key refuses them, and `'conflict'` when they break a constraint, such as a new `NOT NULL`. The rows and the checkpoint stay (see "Shape changes" in [Locks and commits](#locks-and-commits))       | Clear the copy to load it again, or change the stream so that the rows fit |
| `TypeError`                                                                                                                    | The name of a [reader view](#reader-views) belongs to a relation that is not the destination's own: `… is not a view of exactly …; drop it or reset the warehouse` (`src/kept-columns.test.ts`)                                                                                                              | Drop that relation, or give the copy another reader name                   |
| `TypeError`                                                                                                                    | A view over a table does not fit a change of the table (`… reads … and does not fit its change: …`), or is `WITH SCHEMABINDING` and stops it (`… WITH SCHEMABINDING stops the change of …`). The error names the view (`src/evolve.test.ts`). See "Shape changes" in [Locks and commits](#locks-and-commits) | Change the view, or drop it                                                |
| `RangeError`                                                                                                                   | A negative retention                                                                                                                                                                                                                                                                                         | Give a retention of zero or more                                           |
| `TargetOwnedError` of elt                                                                                                      | A second writer of a table                                                                                                                                                                                                                                                                                   | Clear the target with the copy that owns it                                |
| `DerivedDatasetError` of elt, or `DerivedDatasetsError` for more than one                                                      | A dataset failure, such as SQL or an index that SQL Server refuses, or a later run with another definition that [took the dataset](../../elt/README.md#when-a-derived-dataset-fails) (`TakenError`). A watch yields it as a `DatasetFailure` and goes on                                                     | Fix the SQL or the index; for a `TakenError`, run one version on the store |
| `SqlServerSetupError`, with the failure type `config`                                                                          | No row versioning for readers, an engine older than SQL Server 2025                                                                                                                                                                                                                                          | Run the `ALTER DATABASE` of the message, or use SQL Server 2025            |
| `SqlServerAuthenticationFailedError` or `SqlServerDatabaseDoesNotExistError` of `@zukhruf/sql`, with the failure type `config` | A login that the server refuses: wrong credentials, a disabled login, a database that it may not open                                                                                                                                                                                                        | Fix the login                                                              |
| An error 229, 230, 262, 297 or 300 of SQL Server, with the failure type `config`                                               | A login that may not do what a statement needs, such as `CREATE TABLE` for the checkpoints                                                                                                                                                                                                                   | Grant the login the permission that the message names                      |
| `SchemaDriftError` of `@zukhruf/schema-drift`, with the failure type `config`                                                  | The host did not apply `warehouse`, or applied the declaration of an older version: its `objects` name each missing or stale object                                                                                                                                                                          | Apply `warehouse` (see [The warehouse](#the-warehouse))                    |

As in [elt-postgresql](../postgresql/README.md#when-something-fails). Also:

- A database with no row versioning for readers fails the first load with the failure type `config`.
- An engine older than SQL Server 2025 fails the first load with the failure type `config`.
- A value that a column refuses fails its commit. The error names the column and the key.
- A vector of other dimensions than its rule column fails its output row, with an error that names both counts. The run and the other rows succeed.

## What the package does not do

- **It does not drop a column that the stream lost.** The raw table keeps it, so a raw table only gains columns until the swap of a reload, or a person, removes some. See [Kept columns](#kept-columns) and [ADR 0006 of elt](../../elt/docs/adr/0006-a-stream-whose-fields-change-keeps-its-rows-and-its-checkpoint.md).
- **It gives no search API.** The retriever of `@zukhruf/retrieval` searches the vectors ([ADR 0019](./docs/adr/0019-a-vector-index-is-kept-on-a-base-table-in-marts-by-its-owner.md)).
- **It does not keep its history in system-versioned temporal tables.** Their times do not order the commits ([ADR 0001](./docs/adr/0001-the-sql-server-destination-takes-the-declarations-of-elt-postgresql.md)).

## Who uses it

| Consumer                                  | How                                                                                                                                                                                                                                                                                                                                            | Record                          |
| ----------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------- |
| datahub, `packages/semantic-layer/elt`    | `SqlServerDestination`, `View`, the `warehouse` declaration that the host applies, `grantReading` for its own reader login, `diskAnn()` for the DiskANN index of its two `@eltjs/vectorizer` Vectorizers, the history                                                                                                                          | datahub e40e4377                |
| `@eltjs/vectorizer`, subpath `/sqlserver` | declares its datasets with `ComputedDataset` and `View` (`packages/vectorizer/src/sqlserver/vectorizer.ts`), and keeps its passages and passage vectors as kinds of derived dataset of its own, with `SqlServerDerivedStatus`, `connectDestination` and `TableIndexes` (`packages/vectorizer/src/sqlserver/passages.ts`, `passage-vectors.ts`) | #5401, #5608 (commit 6955ea8c7) |

What this package takes from other packages:

| Package            | What it gives                                                                                                                                                                                                                                                                                                                 |
| ------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `@eltjs/elt`       | gives the `Destination` port, `Rule` with the `vector` column ([ADR 0007](./docs/adr/0007-a-rule-column-can-be-a-vector-with-a-fixed-number-of-dimensions.md)), and the rules that three destinations share ([ADR 0012](./docs/adr/0012-the-rules-that-the-destinations-share-move-into-elt-before-the-third-destination.md)) |
| `@eltjs/embedding` | gives `Vector` values of its `dimensions`                                                                                                                                                                                                                                                                                     |
| `@zukhruf/vectors` | `toSql` and the `VECTOR(n)` type of a column                                                                                                                                                                                                                                                                                  |
| `@zukhruf/testing` | `SqlServer`, the database of the tests (SQL Server 2025 in Docker; its DiskANN index is a preview that needs an `int` clustered key, so the tests make it on a table with one)                                                                                                                                                |

## The same concepts in other systems

| Here                                 | Airbyte destination-mssql                                     | Fivetran SQL Server | dlt mssql                             | Debezium JDBC sink (SQL Server) | Meltano target-mssql (storebrand) |
| ------------------------------------ | ------------------------------------------------------------- | ------------------- | ------------------------------------- | ------------------------------- | --------------------------------- |
| one JSON batch through `OPENJSON`    | `INSERT` statements, or `BULK INSERT` from Azure Blob Storage | not documented      | `INSERT` of at most 1,000 rows        | prepared statements             | a bulk insert into a `#` table    |
| `MERGE` on `_elt_key_hash`           | deduped sync modes; the mechanism is not documented           | not documented      | `delete-insert` (default) or `upsert` | `MERGE` on the primary key      | `MERGE` from the `#` table        |
| text as `NVARCHAR(MAX)`              | `VARCHAR(MAX)` for its own columns                            | `NVARCHAR`          | JSON as `nvarchar`                    | `NVARCHAR`                      | not documented                    |
| `DATETIMEOFFSET` for an instant      | `DATETIMEOFFSET`                                              | `DATETIMEOFFSET`    | not documented                        | `TIMESTAMP`                     | not documented                    |
| evolve: add, keep, cast with a check | adds, drops and alters columns (`MSSQLQueryBuilder.kt`)       | not documented      | adds columns                          | adds columns only               | not documented                    |
| `VECTOR(n)` rule column              | none                                                          | none                | none                                  | "Vector types are unsupported"  | none                              |

Sources: [Airbyte](https://docs.airbyte.com/integrations/destinations/mssql) and its [`MSSQLQueryBuilder.kt`](https://github.com/airbytehq/airbyte/blob/ab668d2438f7cbf1a170860bb70e6c143c0c05ff/airbyte-integrations/connectors/destination-mssql/src/main/kotlin/io/airbyte/integrations/destination/mssql/v2/MSSQLQueryBuilder.kt#L288-L298), [Fivetran](https://fivetran.com/docs/destinations/sql-server), [dlt mssql](https://dlthub.com/docs/dlt-ecosystem/destinations/mssql) and [merge loading](https://dlthub.com/docs/general-usage/merge-loading), [Debezium JDBC sink](https://debezium.io/documentation/reference/stable/connectors/jdbc.html), [storebrand/target-mssql `sinks.py`](https://github.com/storebrand/target-mssql/blob/main/target_mssql/sinks.py), [pgai vectorizer](https://github.com/timescale/pgai/blob/main/docs/vectorizer/api-reference.md).

## Why no package does the job

Checked on 2026-11-19 (Node.js 26.13.0; npm search for `sql server destination`, `mssql elt`, `mssql etl loader`, `singer target mssql`, `airbyte mssql`, `mssql vector`, `mssql bulk upsert`, `dlt mssql`, and the `@stdlib` scope for `sqlserver`):

| Candidate                                    | Downloads a week | Why it does not do the job                                                                                          |
| -------------------------------------------- | ---------------- | ------------------------------------------------------------------------------------------------------------------- |
| Node.js built-ins                            | n/a              | No SQL Server client, no TDS. A search of the exports of every built-in module found nothing                        |
| `mssql` 12.7.15 (on tedious 20.3.9)          | 4,980,600        | The driver, not a destination. The destination reaches it through `@zukhruf/sql`, as the SQL Server SDK of elt does |
| `faros-airbyte-cdk` 0.23.67                  | 3,301            | A connector kit of Airbyte for JavaScript; it gives no SQL Server destination                                       |
| `airbyte-faros-destination` 0.23.67          | 1,748            | It writes to the Faros API, not to SQL Server                                                                       |
| `@prisma/adapter-mssql` 7.10.1               | 127,540          | A driver adapter of an ORM                                                                                          |
| Airbyte, dlt, Meltano, Debezium destinations | n/a              | Java, Kotlin and Python programs; none keeps elt's positions, history or derived datasets                           |

`@zukhruf/vectors/sqlserver` is adopted for the vector form (its ADR 0007, "SQL Server gets JSON text with the digits that keep each value").

## API

```ts
// @eltjs/elt-sqlserver
type SqlServerLogin = {
  server: string;
  port?: number;
  database: string;
  trustServerCertificate?: boolean;
  signIn:
    | { kind: 'password'; user: string; password: string }
    | { kind: 'credential'; credential: TokenCredential };
};

class SqlServerDestination extends Destination<SqlServerTable, 'sqlserver'> {
  constructor(options: {
    login: SqlServerLogin;
    retention?: Temporal.Duration; // 30 days unless set
  });
  readonly retention: Temporal.Duration;
  table(
    name: string, // the reader name: marts.<name> over _warehouse.raw_<name>
    configure?: (columns: SqlServerColumns) => readonly SqlServerColumn[],
  ): SqlServerTable;
  location(target: SqlServerTable): string; // 'raw_<name>'
  positions(after?: string): Promise<readonly string[] | { expired: string }>;
  reading(position?: string): Promise<SqlServerReading | { expired: string }>;
  files(): FileStorage; // of @eltjs/elt, in _warehouse._elt_files; the caller disposes it
}

class SqlServerTable extends Target {
  constructor(name: string, columns?: readonly SqlServerColumn[]);
  readonly name: string; // the reader name
  readonly raw: string; // raw_<name>
  readonly columns: readonly SqlServerColumn[]; // empty: inferred from the stream
}

class SqlServerColumns {
  static fromSchema(schema: Stream['jsonSchema']): readonly SqlServerColumn[];
  text(field: string): SqlServerColumn;
  integer(field: string): SqlServerColumn;
  int64(field: string): SqlServerColumn; // BIGINT from decimal text
  real(field: string): SqlServerColumn;
  boolean(field: string): SqlServerColumn;
  date(field: string): SqlServerColumn;
  timestamp(field: string): SqlServerColumn;
  localTimestamp(field: string, precision: number): SqlServerColumn; // DATETIME2, text past 7
  blob(field: string): SqlServerColumn;
}

class SqlServerColumn {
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
  get storageType(): string; // as sys.columns spells it: 'nvarchar(max)', 'decimal(38,10)'
  primaryKey(): SqlServerColumn;
  notNull(): SqlServerColumn;
  from(file: FileReference): SqlServerColumn;
  parse(parser: DocumentParser): SqlServerColumn;
}

class View {
  constructor(options: {
    into: SqlServerDestination;
    name: string;
    description: string;
    columns: Readonly<Record<string, string>>;
    sql: string;
  });
  readonly columns: Readonly<Record<string, string>>;
}

class ComputedDataset<Input> {
  constructor(
    options: {
      into: SqlServerDestination;
      name: string;
      description: string;
      from: readonly (SqlServerTable | View)[];
      indexes?: readonly SqlServerIndex[]; // of _warehouse.raw_<name>
    } & (
      | { compute: Rule<Input, RuleColumns, readonly string[]> }
      | {
          compute: TableRule<
            Input,
            RuleColumns,
            RuleColumns,
            readonly string[]
          >;
          partIndexes?: readonly SqlServerIndex[]; // of _warehouse.raw_<name>_parts
        }
    ),
  );
}

// DatasetIndex and VectorMetric ('cosine' | 'euclidean' | 'dot') are of @eltjs/elt.
type SqlServerTableIndex = DatasetIndex<'nonclustered', { build: DiskAnn }>;
// = { type: 'nonclustered'; columns: readonly [string, ...string[]] }
//   | { type: 'vector'; column: string; metric: VectorMetric; build: DiskAnn }
// The indexes of a computed dataset: the nonclustered ones only.
type SqlServerIndex = Exclude<SqlServerTableIndex, { type: 'vector' }>;

type DiskAnn = { method: 'diskann' };
function diskAnn(): DiskAnn; // SQL Server has no options for the build

// The declared indexes of one table, which reconcile makes or drops in place.
class TableIndexes {
  constructor(options: {
    owner: string; // who declares them, as each refusal names it
    table: string; // schema-qualified
    columns: readonly { name: string; type: string }[]; // the SQL Server types
    indexes: readonly SqlServerTableIndex[];
  });
  reconcile(connection: SqlServerQueryable): Promise<void>;
}

// Removes the view marts.<name> and every view over it, deepest first, inside
// the transaction, under the lock of marts.
function withdrawView(
  transaction: SqlServerQueryable,
  name: string,
): Promise<void>;

class SqlServerSyncHistory {
  constructor(options: { login: SqlServerLogin });
}

// Grants the database user or role SELECT on the numbering, and nothing else
// of _warehouse. The host calls it after each apply of warehouse.
function grantReading(
  session: Pick<SqlServerQueryable, 'query'>,
  role: string,
): Promise<void>;

// The fixed objects of a warehouse, which the host applies before the first
// pass: warehouse.apply(dataSource, { rows: 'keep' }).
const warehouse: SqlServerDeclaration; // of @zukhruf/schema-drift/sqlserver

type SqlServerReading = AsyncDisposable & {
  readonly sql: SqlServerQueryable; // of @zukhruf/sql/sqlserver: one SNAPSHOT transaction on a connection of its own
  readonly position: string;
  readonly at: Temporal.Instant; // when the commit of the position was made
};

function readPassStatus(login: SqlServerLogin): Promise<{
  readonly pass: PassStatus | null;
  readonly streams: readonly StreamPassStatus[];
}>;

// DerivedStatuses is of @eltjs/elt, exported again here: { complete, datasets }.
// So is DerivedDatasetStatus, the type of each of its datasets.
function readDerivedStatus(login: SqlServerLogin): Promise<DerivedStatuses>;
function readDerivedStatus(
  login: SqlServerLogin,
  options: { readonly of: readonly string[] },
): Promise<TracedDerivedStatuses>;

class SqlServerSetupError extends Error {} // failure type config

// For a kind of derived dataset in another package:
function connectDestination(destination: SqlServerDestination): MssqlDataSource; // of @zukhruf/sql/mssql; the caller disposes it
function sameDatabase(
  destination: Destinations<SqlServerTable>[Engine], // a destination of a connection
  into: SqlServerDestination,
): boolean;
// Rejects with TakenError once a run with another definition took the dataset.
function holdClaim(
  transaction: SqlServerQueryable,
  claim: Claim, // of @eltjs/elt
  dataset: string, // its relation, such as marts.lengths
): Promise<void>;
class SqlServerDerivedStatus extends DerivedStatus {
  constructor(
    queryable: SqlServerQueryable, // outside any transaction
    dataset: string,
    kind: 'view' | 'computed',
    clock: PipelineClock,
    claim: Claim,
  );
  settled(transaction: SqlServerQueryable, count: number): Promise<void>;
  // of DerivedStatus: record(refresh, { signal }), waiting(), refreshing(counts), current({ ...counts, rule }?), skipped(by)
}
function recordSkipped(
  into: SqlServerDestination,
  skipped: {
    readonly dataset: string; // its view, such as marts.lengths
    readonly kind: 'view' | 'computed';
    readonly by: string; // the name of the dataset that failed
    readonly claim: Claim;
    readonly clock: PipelineClock;
  },
): Promise<void>;
function rawTable(name: string): string; // raw_<name>, under the naming rule
function quote(name: string): string; // [name]
function literal(text: string): string; // N'text'
const marts = 'marts';
const warehouseSchema = '_warehouse';
function inMarts(name: string): string; // [marts].[<name>]
function inWarehouse(name: string): string; // [_warehouse].[<name>]
```

## Ezz's rulings

Of 2026-11-19, except where a ruling gives another date.

1. **The order.** The SQL Server destination is built last. First the rules that the destinations share move into elt, from the two copies and checked against this paper; then the open defects and the gaps ([ADR 0012](./docs/adr/0012-the-rules-that-the-destinations-share-move-into-elt-before-the-third-destination.md)).
2. **The value of a vector column** is a `Vector` of `@zukhruf/vectors`, and `@eltjs/elt` takes that package ([ADR 0007](./docs/adr/0007-a-rule-column-can-be-a-vector-with-a-fixed-number-of-dimensions.md)).
3. **The login.** The destination takes the `SqlServerDatabase` of `@eltjs/sdk-microsoft-sql-server`, and the SDK gets write sessions.
4. **The type of a vector column.** `@zukhruf/vectors` gives the type for a kind of vector and a count of dimensions, such as `sqlType(Vector, 1536)`.
5. **Indexes.** A computed dataset declares its indexes, and the destination reconciles them with `sys.indexes` at each refresh; `afterCreate` is removed (2026-11-21, [ADR 0013](./docs/adr/0013-a-computed-dataset-declares-its-indexes-and-the-destination-reconciles-them.md), which supersedes [ADR 0008](./docs/adr/0008-a-computed-dataset-runs-the-sql-of-the-host-each-time-it-makes-its-raw-table.md)).
6. **Keys.** A unique index on `_elt_key_hash` ([ADR 0004](./docs/adr/0004-a-key-is-indexed-by-its-hash.md)).
7. **The release.** The package is public after its tests pass, so the next green push of `main` publishes it, and datahub installs it from npm.
8. **One search API.** The retriever of `@zukhruf/retrieval` is the one search API, and the search function `marts.<name>_nearest` is removed (2026-12-01, [ADR 0019](./docs/adr/0019-a-vector-index-is-kept-on-a-base-table-in-marts-by-its-owner.md), which supersedes [ADR 0014](./docs/adr/0014-each-vector-index-has-a-search-function-in-marts.md)).

## Probes

Each decision above that depends on the behavior of the server has a probe, whose output is in its ADR. The first seven ran on 2026-11-20, on Azure SQL Database (datahub BILLING) and on SQL Server 2025 (RTM-CU11) in Docker, except where a line says otherwise. Two results corrected a decision: ADR 0006 (a schema-bound view) and ADR 0002 (the mark of a database copy on Azure SQL Database).

- Done: `MIN_ACTIVE_ROWVERSION()` read before a `SNAPSHOT` transaction: a commit at or below the mark is always visible to the snapshot. Holds ([ADR 0002, probe](./docs/adr/0002-a-commit-number-is-the-rowversion-of-its-commit-row.md#probe-2026-11-20-the-high-water-mark-and-a-snapshot-transaction)).
- Done: `MERGE` with `OUTPUT` into the history, through composable DML, on a table with a `VECTOR` column and a DiskANN index. Holds; the index was on Azure SQL only, because SQL Server 2025 in Docker has none ([ADR 0005, probe](./docs/adr/0005-a-commit-is-one-merge-whose-output-keeps-the-replaced-rows-in-the-history.md#probe-2026-11-20)).
- Done: `OPENJSON … WITH (v NVARCHAR(MAX) '$.v')` with `CAST(v AS VECTOR(1536))` for a batch of 64 vectors. Holds; a base64 column must be `varchar(max)` for `BASE64_DECODE` ([ADR 0011, probe](./docs/adr/0011-a-batch-travels-as-one-json-parameter-that-openjson-reads.md#probe-2026-11-20)).
- Done: `sp_rename` of a table while a view reads it, then `sp_refreshview`; and the error of a `SCHEMABINDING` view. The refresh holds; a `SCHEMABINDING` view stops a swap, a drop and a change of a column that it reads, but not an `ADD` or a change of a column that it does not read, so ADR 0006 now says the destination names those views in its own error ([ADR 0006, probe](./docs/adr/0006-a-change-of-a-table-refreshes-the-views-over-it.md#probe-2026-11-20-sp_rename-sp_refreshview-and-schemabinding)).
- Done: `is_read_committed_snapshot_on` and `snapshot_isolation_state` of the datahub database. Both on ([ADR 0010, probe](./docs/adr/0010-a-reading-sets-its-position-in-the-session-context-and-reads-row-versions.md#probe-2026-11-20)).
- Done: How SQL Server resolves a bare table name inside a view in the schema `marts`, when the user that runs the query has another default schema. The schema of the view, then `dbo`, never the default schema of the user; the user with another default schema ran in Docker only ([ADR 0006, probe](./docs/adr/0006-a-change-of-a-table-refreshes-the-views-over-it.md#probe-2026-11-20-a-bare-table-name-inside-a-view)).
- Done: Whether a point-in-time restore of Azure SQL changes `recovery_fork_guid` in `sys.database_recovery_status`, so a restored database can start a new epoch. First in Docker (Ezz, 2026-11-19): on SQL Server 2025 each restore changes it and the numbers repeat after the restore point; Azure SQL Database has no `sys.database_recovery_status` ([ADR 0002, probe](./docs/adr/0002-a-commit-number-is-the-rowversion-of-its-commit-row.md#probe-2026-11-20-recovery_fork_guid-after-a-restore)). A point-in-time restore on Azure SQL Database (a scratch server in Ezz's own subscription, Ezz, 2026-11-20) changes `database_id`, `create_date` and `physical_database_name` of `sys.databases`, which a plain database user can read, and the numbers repeat; the rename to the original name keeps `database_id` and `physical_database_name`, and a change of service objective also changes `physical_database_name`. On Azure SQL Database the epoch keeps all three and starts a new epoch when any one changes, because a missed restore gives wrong rows and a needless new epoch only a full read ([ADR 0002, probe](./docs/adr/0002-a-commit-number-is-the-rowversion-of-its-commit-row.md#probe-2026-11-20-an-azure-sql-database-point-in-time-restore)).
- Done: A vector index of a computed dataset on Azure SQL Database (a scratch server in Ezz's own subscription, 2026-11-21), through a real pipeline: the DiskANN index on the `bigint` `_elt_row`, the `MERGE` and its `OUTPUT deleted.*` on the indexed table, the names in `sys.indexes`, a change of the metric on a filled table with no recompute, and a reading as of a position. Each holds. `VECTOR_SEARCH` through `marts.<name>` runs with no index, so the search reads the raw table ([ADR 0013, Azure probe](./docs/adr/0013-a-computed-dataset-declares-its-indexes-and-the-destination-reconciles-them.md#probe-2026-11-21-vector-indexes-on-azure-sql-database)).
- Done: The search function of a vector index on Azure SQL Database (a scratch server in Ezz's own subscription, 2026-11-21): an inline table-valued function with `SELECT TOP (@k) WITH APPROXIMATE` over `VECTOR_SEARCH` on the raw table keeps the `Vector Index Seek`, also when the caller joins a reader view, and a user with `SELECT` on `marts` only calls it and may not read `_warehouse`. A real pipeline then made the function with its index, made it again for a new metric, and dropped it with the index ([ADR 0014, Azure probe](./docs/adr/0014-each-vector-index-has-a-search-function-in-marts.md#probe-2026-11-21-a-search-function-on-azure-sql-database)).
- Done: A DiskANN index on a base table of `marts` keyed by `NVARCHAR(450)` with a binary collation, on Azure SQL Database (2026-12-01, #6866, probes P-A and P-D): the index is made on 19,900 rows, a `MERGE` that updates, inserts and deletes works after it, and a user with `SELECT` on `marts` only runs `VECTOR_SEARCH` on the table ([ADR 0019](./docs/adr/0019-a-vector-index-is-kept-on-a-base-table-in-marts-by-its-owner.md)).
- Done: Which changes of another session fail a `SNAPSHOT` reading with error 3961, on SQL Server 2025 in Docker (2026-11-24): `sp_updateextendedproperty` with the same value, `CREATE OR ALTER VIEW` with the same definition and `CREATE INDEX` do; a `GRANT`, a `CREATE TABLE` of another table and a `#temp` table do not ([ADR 0017, probe](./docs/adr/0017-a-start-writes-no-description-that-sql-server-already-holds.md#probe-2026-11-24-what-makes-a-snapshot-reading-fail)).

## Recipes

- [Load a stream into SQL Server and read it as of a position](./docs/recipes/load-a-stream-and-read-it-as-of-a-position.md)
- [Store files in the database and read their text](./docs/recipes/store-files-in-the-database-and-read-their-text.md)
- [Read the lists and objects of a stream with T-SQL](./docs/recipes/read-the-lists-and-objects-of-a-stream.md)

## Decisions

- [ADR 0001](./docs/adr/0001-the-sql-server-destination-takes-the-declarations-of-elt-postgresql.md): the SQL Server destination takes the declarations of elt-postgresql.
- [ADR 0002](./docs/adr/0002-a-commit-number-is-the-rowversion-of-its-commit-row.md): a commit number is the rowversion of its commit row.
- [ADR 0003](./docs/adr/0003-a-raw-table-numbers-its-rows-with-an-identity-column.md): a raw table numbers its rows with an identity column.
- [ADR 0004](./docs/adr/0004-a-key-is-indexed-by-its-hash.md): a key is indexed by its hash.
- [ADR 0005](./docs/adr/0005-a-commit-is-one-merge-whose-output-keeps-the-replaced-rows-in-the-history.md): a commit is one `MERGE` whose output keeps the replaced rows in the history.
- [ADR 0006](./docs/adr/0006-a-change-of-a-table-refreshes-the-views-over-it.md): a change of a table refreshes the views over it.
- [ADR 0007](./docs/adr/0007-a-rule-column-can-be-a-vector-with-a-fixed-number-of-dimensions.md): a rule column can be a vector with a fixed number of dimensions.
- [ADR 0008](./docs/adr/0008-a-computed-dataset-runs-the-sql-of-the-host-each-time-it-makes-its-raw-table.md): a computed dataset runs the SQL of the host each time it makes its raw table. Superseded by ADR 0013.
- [ADR 0009](./docs/adr/0009-each-lock-is-an-application-lock-of-sql-server.md): each lock is an application lock of SQL Server (superseded in part by ADR 0018, ADR 0020 and [ADR 0062 of elt](../../elt/docs/adr/0062-a-source-says-whether-the-writer-of-an-upstream-is-there-and-the-time-of-a-stream-never-goes-back.md)).
- [ADR 0010](./docs/adr/0010-a-reading-sets-its-position-in-the-session-context-and-reads-row-versions.md): a reading sets its position in the session context and reads row versions.
- [ADR 0011](./docs/adr/0011-a-batch-travels-as-one-json-parameter-that-openjson-reads.md): a batch travels as one JSON parameter that `OPENJSON` reads (superseded in part by ADR 0023).
- [ADR 0012](./docs/adr/0012-the-rules-that-the-destinations-share-move-into-elt-before-the-third-destination.md): the rules that the destinations share move into elt before the third destination.
- [ADR 0013](./docs/adr/0013-a-computed-dataset-declares-its-indexes-and-the-destination-reconciles-them.md): a computed dataset declares its indexes and the destination reconciles them (superseded in part by ADR 0019).
- [ADR 0014](./docs/adr/0014-each-vector-index-has-a-search-function-in-marts.md): each vector index has a search function in `marts` (superseded by ADR 0019).
- [ADR 0015](./docs/adr/0015-the-file-storage-compares-the-names-of-its-files-by-their-bytes.md): the file storage compares the names of its files by their bytes.
- [ADR 0016](./docs/adr/0016-a-session-that-runs-nothing-for-a-minute-runs-select-1.md): a session that runs nothing for a minute runs `SELECT 1`. Superseded by ADR 0022.
- [ADR 0017](./docs/adr/0017-a-start-writes-no-description-that-sql-server-already-holds.md): a start writes no description that SQL Server already holds.
- [ADR 0018](./docs/adr/0018-the-checkpoints-are-kept-on-the-connection-of-the-load.md): the checkpoints are kept on the connection of the load (superseded in part by ADR 0020, and on 2026-12-18 by [checkpoint ADR 0021](https://github.com/JanuaryLabs/zukhruf/blob/main/packages/checkpoint/docs/adr/0021-the-store-provisions-its-two-tables-at-its-first-operation-and-keeps-their-rows.md): the checkpoint store makes its two tables).
- [ADR 0019](./docs/adr/0019-a-vector-index-is-kept-on-a-base-table-in-marts-by-its-owner.md): a vector index is kept on a base table in `marts` by its owner.
- [ADR 0020](./docs/adr/0020-the-host-applies-the-warehouse-declaration-that-the-destination-exports.md): the host applies the warehouse declaration that the destination exports (superseded in part on 2026-12-18: the checkpoint store makes its two tables, [checkpoint ADR 0021](https://github.com/JanuaryLabs/zukhruf/blob/main/packages/checkpoint/docs/adr/0021-the-store-provisions-its-two-tables-at-its-first-operation-and-keeps-their-rows.md)).
- [ADR 0021](./docs/adr/0021-a-computed-refresh-keeps-its-position-and-skips-while-no-input-changed.md): a computed refresh keeps its position, and skips while no input changed.
- [ADR 0022](./docs/adr/0022-the-destination-works-through-sql-server-data-source-of-zukhruf-sql.md): the destination works through `SqlServerDataSource` of `@zukhruf/sql`.
- [ADR 0023](./docs/adr/0023-a-list-a-struct-and-an-open-object-are-each-canonical-json-text-in-one-nvarchar-max-column.md): a list, a struct and an open object are each canonical JSON text in one `NVARCHAR(MAX)` column.
- [ADR 0024](./docs/adr/0024-a-commit-reads-the-owner-of-its-target-by-its-key.md): a commit reads the owner of its target by its key.

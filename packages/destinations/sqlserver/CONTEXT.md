# elt-sqlserver

A host wants the data that elt copies in a SQL Server or Azure SQL database, with typed columns, which readers query while the loads run, and the vectors of its computed datasets in a column that Azure SQL can search. The SQL Server destination loads each stream into a raw table in `_warehouse`, keeps a reader view of each raw table in `marts`, and keeps the views and computed datasets that the pipeline derives from them. It keeps the checkpoints of its copies, and its sync history keeps its data, in the same database. The words that all of elt uses, for example pass, commit, writer and checkpoint, are in the glossary of [elt](../../elt/CONTEXT.md). The words that this context shares with [elt-postgresql](../postgresql/CONTEXT.md) have the same meaning; this glossary gives each one again only where SQL Server makes it different.

## Language

**Schema**:
One of the two SQL Server schemas of a database, which the destination fixes, as in elt-postgresql. `marts` holds each relation that readers query: the views, and the base tables that members keep there, such as the passages and passage vectors of a vectorizer (ADR 0019). `marts.catalog` lists them all. `_warehouse` holds each table of elt: the raw tables, their histories and file chunks, the writers, the checkpoints, the numbering and the sync history. A host names no schema.
_Avoid_: Database (a database holds the two schemas), owner

**Warehouse declaration**:
The declaration `warehouse` of `@zukhruf/schema-drift/sqlserver` of each object whose shape no stream decides: the two schemas, the numbering, the writers, the reloads, the files, the sync history, `derived_status` and `derived_lineage`. The host applies it before the first pass; the destination only checks it. The checkpoint store makes its own two tables in `_warehouse` at its first operation. The views of the sync history and the catalog in `marts` stay with `install()`, since a SQL Server declaration cannot describe them yet. See [ADR 0020](./docs/adr/0020-the-host-applies-the-warehouse-declaration-that-the-destination-exports.md).
_Avoid_: Migration (the declaration has no steps), schema (a schema is one of the two SQL Server schemas)

**Login**:
What the destination connects with: the address of a database, and a sign-in by password or by credential. It holds credentials, so no location names it.
_Avoid_: URL (SQL Server has no URL form that `mssql` reads), connection (a connection is one session of the login)

**Raw table**:
The table that a copy loads, `_warehouse.raw_<name>` for the reader name `<name>`, for example `_warehouse.raw_drive_items`. It can hold kept columns beside the columns of the stream. Readers query its reader view.
_Avoid_: Staging table, source table

**Kept column**:
A column that a raw table stores and its stream no longer has, as the glossary of [elt](../../elt/CONTEXT.md) defines it with "Returning column". In SQL Server:

- An evolve makes it nullable and takes it out of the reader view, and so out of `marts.catalog`.
- A row that a later record replaces has `NULL` there, and the history takes the row with the value that it had.
- It leaves the raw table when a reload swaps a new table in, for example in an overwrite whose stream lost the column.
- An ordinary column that a host adds to the raw table is also a kept column. A computed column or a `rowversion` column is not, because SQL Server computes its value.

The evidence is in the [tests of kept columns](./src/kept-columns.test.ts) (#10386).
_Avoid_: Dropped column (the raw table still stores it), internal column (the destination's own)

**Reader view**:
The view `marts.<name>` that a load keeps of its raw table, for example `marts.drive_items`. The host gives its name, the reader name, to `table`. Each copy has one. It shows the external schema of the stream: its columns and `loaded_at`. An evolve or a swap of the raw table makes the view again with the columns that the stream has now, so it shows no kept column ([test](./src/kept-columns.test.ts), #10386). The internal columns are for the SQL of the destination only.
_Avoid_: Mart (a mart is the schema `marts`), view (a view is a derived dataset)

**View**:
A derived dataset that SQL Server computes on each read, such as `marts.unread_count`: a `View` that a pipeline declares in `derived`. It appears when its query compiles. It waits while a relation that the pipeline makes is missing (error 208), and then no view of its name stays in `marts`, nor a view over it. A refresh that finds the same definition (`OBJECT_DEFINITION`) leaves the view as it was. See the glossary of [elt](../../elt/CONTEXT.md).
_Avoid_: Reader view (a reader view is the view of one raw table)

**Internal column**:
A column that only the SQL of the destination reads: `committed_in`, `_elt_row`, `_elt_row_hash`, `_elt_key_hash`, and `replaced_in` of a history.
_Avoid_: Hidden column (SQL Server's `HIDDEN` is a property of a period column), system column

**Nested column**:
The one `NVARCHAR(MAX)` column of a raw table that holds a list, a struct or an open object, as its canonical JSON text; the glossary of [elt](../../elt/CONTEXT.md) defines these words. Its `CHECK` with `ISJSON` accepts only a JSON array for a list, and only a JSON object for a struct or an open object. It cannot be a key ([source](./src/sql-server-column.ts), [test](./src/nested-values.test.ts), #10098).
_Avoid_: JSON column (the column does not have the type `json` of SQL Server, which stores 2.5e-20 as 0, #10127), array column, child table (the items are not rows)

**Recorded shape**:
The spelling, as the glossary of [elt](../../elt/CONTEXT.md) defines it, that the destination keeps in `_warehouse._elt_shapes` for each nested column of a raw table, a hidden table or a history, for example `struct(city text, floor integer?)`. `sys.columns` gives the type of a nested column as `nvarchar(max)`, the type of any text, so it cannot tell one shape from another. `marts.catalog` shows the recorded shape as the `data_type` of the column of the reader view ([source](./src/sql-server-shapes.ts), [test](./src/nested-values.test.ts), #10098).
_Avoid_: Schema version, column type (the type of a nested column is always `NVARCHAR(MAX)`), fingerprint

**Row number**:
`_elt_row`, the `BIGINT IDENTITY` column that is the clustered key of each raw table and hidden table, also the raw table of a computed dataset. A difference and a reload tell a row apart by it.
_Avoid_: Row id (SQLite's `rowid`), physical locator (`%%physloc%%`), ctid

**Row hash**:
`_elt_row_hash`: the SHA-256 of the values of a row, computed when the row is staged. A vector counts by the JSON text that the stage carries, and a nested value by its canonical JSON text, so another order of its keys gives the same hash ([source](./src/sql-server-history.ts), [test](./src/nested-values.test.ts)). A commit that finds the stored row with the same hash leaves it as it is.
_Avoid_: Checksum, `CHECKSUM()` (a 32-bit hash of SQL Server), version

**Key hash**:
`_elt_key_hash`: the SHA-256 of the key values of a row, computed when the row or a deletion of its key is staged. The unique index of a deduplicating table and of a computed dataset is on it, because a key column of `NVARCHAR(MAX)` cannot be an index key. The index is named after the table and its key, so a table whose hashes are of another key does not fit.
_Avoid_: Surrogate key (the key hash is derived from the key, not made by the store), `HASHBYTES`

**Stage**:
The table `_warehouse._elt_stage_<load>_<target hash>`, where one stream of a load keeps its operations until its next commit, in the order of the source: each record, and each deletion of a key (`_elt_op`). The rows of a commit that belong to the partitions that a reload reloads go to `_warehouse._elt_reload_stage_<load>_<target hash>`. The id of the load keeps the stages of two loads of one target apart, and each connection of the data source of the load sees them (ADR 0022).
_Avoid_: Buffer, staging table, table variable

**Reduced stage**:
The stage of a deduplicating commit as one operation for each key hash. Under `replace` it is the result of its operations applied one at a time, in the order of the source. Under `cursor_newer` it is the record or deletion of each key with the greatest cursor, the first on ties ([elt ADR 0032](../../elt/docs/adr/0032-a-deletion-older-than-the-stored-row-deletes-nothing.md)). It is the source of the `MERGE` of the commit.
_Avoid_: Deduplicated stage, batch

**Hidden table**:
The table `_elt_next_<hash>` that a reload commits into. When the stream ends with no failure, the load gives its rows to the raw table by difference if the shapes agree, and swaps it in with `sp_rename` if not.
_Avoid_: Shadow table, temp table

**Evolve**:
The change in place of a raw table that no longer has the shape of its stream, when the copy does not overwrite: `ALTER TABLE` adds and converts columns in one commit of the load, and the rows stay. A column that the stream no longer has stays as a kept column, and a returning column whose type or recorded shape is another is made again, empty ([test](./src/kept-columns.test.ts), #10386). The evolve never converts a value to, from or between the shapes of nested columns: it makes any other column with a changed shape again when no row holds a value of it, and otherwise the stored rows are refused. Then a stream that lists every row reloads, unless its copy appends, and any other copy fails with a `StoredRowsRefusedError` ([source](./src/sql-server-writer.ts), [test](./src/nested-values.test.ts), #10098).
_Avoid_: Migration, schema drift (the cause of an evolve, not the change)

**Open reload**:
A reload whose hidden table a run made and the end of no stream gave to the raw table yet. The next run continues it. For a reload of some partitions, `_warehouse._elt_reloads` keeps which ones.
_Avoid_: Pending reload, partial reload

**Dependent view**:
A view that reads a raw table, its history, its reader view or a view, directly or through other views. SQL Server finds the tables of a view by name, so a change of the table, or a new definition of the view, refreshes the dependent view with `sp_refreshview`. A view `WITH SCHEMABINDING` stops the change.
_Avoid_: Downstream object, dependency

**Swap wait**:
The time, at most 3 seconds (`SET LOCK_TIMEOUT 3000`), that a change of a stored table waits for readers to let go before it fails the copy.
_Avoid_: Timeout (a request timeout is a setting of the driver)

**Extended property**:
The `MS_Description` property of a table, view or column, which SQL Server keeps as its description. The descriptions of the source become extended properties.
_Avoid_: Comment (Postgres's word), annotation, metadata

**Commit row**:
The row that a commit inserts into `_warehouse._elt_commits` before it changes a row. Its `rowversion` is the number of the commit.
_Avoid_: Commit record, log entry

**Commit number**:
The `rowversion` of a commit row, as a `BIGINT`. Numbers only go up, and they are not dense: writes of other `rowversion` columns and commits that rolled back are gaps.
_Avoid_: Sequence value, version (a version is a row of a table or of its history)

**High-water mark**:
`MIN_ACTIVE_ROWVERSION() - 1`: each commit number at or below it is settled, committed or rolled back. A reader reads it before it begins its snapshot.
_Avoid_: Newest commit, watermark, `@@DBTS` (the last rowversion given, also one that a transaction still holds)

**Numbering**:
The commit numbers of a database, in `_warehouse`: `_elt_commits`, `_elt_loads` and `_elt_epoch`. Every `SqlServerDestination` of the database shares it.
_Avoid_: Version, log

**Epoch**:
The id that names the numbering of a database. A new database, one whose `_warehouse` was dropped, or another copy of a database, such as one restored from a backup, has a new epoch.
_Avoid_: Generation, version, database GUID

**Copy mark**:
The value that names the copy of a database that numbered its commits, which `_elt_epoch` keeps as `mark`: `recovery_fork_guid` on SQL Server, and `database_id`, `create_date` and `physical_database_name` of `sys.databases` on Azure SQL Database. A load that reads another mark starts a new epoch, because a restored copy gives numbers again that the original gave.
_Avoid_: Database id, fingerprint, version

**Position**:
`<epoch>:<number>`: the last commit of a closed load, when no other load of the database has commits before and after it. A reader at a position sees no part of a pass.
_Avoid_: Offset, cursor (eca keeps a cursor), checkpoint, LSN (the log sequence number of SQL Server)

**History**:
The table `_elt_history_<hash>` beside a raw table, which keeps each row that a commit replaced or removed, with its values of the kept columns ([test](./src/kept-columns.test.ts), #10386) and with `replaced_in`. The `OUTPUT` of the statement that replaced or removed the row writes it; a swap writes each row of the table that it replaces.
_Avoid_: Temporal table, history table of system versioning, audit log

**Widening**:
A change of the type of a column that `ALTER COLUMN` converts so that each old value maps to one value of the new type exactly, such as `BIGINT` to `DECIMAL(38, 0)` or to `NVARCHAR(MAX)`. `FLOAT` to `NVARCHAR(MAX)` is not a widening: the conversion keeps 6 digits. A change of the recorded shape of a column, also from or to a column that has none, is never a widening ([source](./src/sql-server-history.ts), [test](./src/nested-values.test.ts)). The history converts its column for a widening, at an evolve and at a swap, and each position stays readable.
_Avoid_: Promotion, compatible change

**Min valid**:
`min_valid` in `_warehouse._elt_epoch`: the oldest commit that a reading can read as of. Each position before it is expired.
_Avoid_: Low-water mark, `CHANGE_TRACKING_MIN_VALID_VERSION` (its model, not its name here)

**Retention**:
How long the history keeps a position readable: a `Temporal.Duration` set on the destination, 30 days unless set.
_Avoid_: TTL, `HISTORY_RETENTION_PERIOD` (a setting of a temporal table)

**Row versioning**:
`READ_COMMITTED_SNAPSHOT` and `ALLOW_SNAPSHOT_ISOLATION` of the database: readers read the last committed version of each row, and a reading reads one snapshot. The destination needs both.
_Avoid_: MVCC (the general term), `NOLOCK` (a dirty read)

**Reading**:
A `SNAPSHOT` transaction, of its own connection, that sees the database as of one position: its session context holds `elt.position` as a read-only key, which each reader view reads and the reader cannot change. At the newest position, the key holds the largest `bigint`, which reads each table as it is now.
_Avoid_: Snapshot (a reading has one, but a snapshot alone shows commits inside a pass), time travel, `FOR SYSTEM_TIME AS OF`

**Reader role**:
A database user or role of the host that calls `positions()` and `reading()` with its own session. After each apply of the warehouse declaration, the host grants it `SELECT` on the numbering, and nothing else of `_warehouse`, with `grantReading`; who may read `marts` is a grant of the database. See [ADR 0020](./docs/adr/0020-the-host-applies-the-warehouse-declaration-that-the-destination-exports.md).
_Avoid_: Reader (any session that queries `marts` is a reader), grantee

**Application lock**:
A lock of `sp_getapplock` on a name, owned by a session or by a transaction. Each lock of the destination is one ([ADR 0009](./docs/adr/0009-each-lock-is-an-application-lock-of-sql-server.md)), except the lock on the owner of a target: a commit and a clear lock its key in `_warehouse._elt_writers` until they end, and the first commit of a load then also takes an application lock of the target ([ADR 0024](./docs/adr/0024-a-commit-reads-the-owner-of-its-target-by-its-key.md)).
_Avoid_: Advisory lock (Postgres's word), mutex (a lock of `@zukhruf/mutex`, which the destination does not use since elt 32d406bf)

**Held transaction**:
A transaction that stays open on one connection for more than one statement: the SNAPSHOT transaction of a reading, and the transaction that holds the lock of an attempt of the sync history for the pass. Every other statement borrows a connection of a data source for that statement only (ADR 0022).
_Avoid_: Held session (no session is held outside a transaction)

**Vector column**:
A `vector(n)` column of a rule: n float32 values that a model made. The destination keeps it as `VECTOR(n)`, at most 1,998 dimensions, and sends each value as the JSON text of `@zukhruf/vectors/sqlserver`. `sys.columns` gives its dimensions in `vector_dimensions`, so a column of other dimensions does not fit its declaration.
_Avoid_: Embedding (the model's output before it is a column), blob

**Declared index**:
An index that the destination keeps on one table, named `ix_elt_<hash>` from its declaration and reconciled with `sys.indexes` by `TableIndexes`, so an index of another name, such as a person's own, stays. A computed dataset declares nonclustered indexes over key columns on its raw table (`indexes`) or its parts table (`partIndexes`), which each refresh reconciles. The owner of a base table in `marts`, such as a member of a vectorizer, declares a DiskANN vector index there, over a vector column with its metric and `diskAnn()`: on a table of `_warehouse`, no reader of `marts` could search it (ADR 0019).
_Avoid_: Hook, `afterCreate` (removed), post-hook (dbt's word), physical property (SQLMesh's word for more than indexes), search function (`marts.<name>_nearest`, removed by ADR 0019)

**Parts table**:
The table `_warehouse.raw_<name>_parts` that a computed dataset of a table rule keeps beside its raw table, with one row for each part, for example `_warehouse.raw_document_chunks_parts`. Readers query the view `marts.<name>_parts`. It has a row number, the key, `seq`, the content and place columns of the rule, and the key hash, and it is unique on the key hash and `seq`.
_Avoid_: Chunk table (a part is not always a chunk), child table

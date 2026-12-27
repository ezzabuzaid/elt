# elt-sqlite

A host wants the data that elt copies in one SQLite file, which a reader can query with `node:sqlite` and `readOnly: true`, or with `sqlite3 -readonly` of a current SQLite, such as Homebrew's. The `sqlite3` that macOS ships (3.54.0) cannot open the file after the last writer closed it. The SQLite destination keeps the stream of each copy as a raw table, a reader view over it, and a catalog that describes each view and column. It also has the two kinds of derived dataset: `View` and `ComputedDataset`. The words that all of elt uses, for example pass, refresh, rule and key, are in the glossary of [elt](../../elt/CONTEXT.md).

## Language

**SQLite file**:
The file that one `SQLiteDestination` writes.
_Avoid_: Database (a database can be many files), store, import (Context Compiler's word for what one connector loads)

**Write-ahead log**:
The journal of the SQLite file. SQLite adds each commit to the `-wal` file, and deletes the `-wal` and `-shm` files when the last connection closes. Readers never wait for a commit, and a commit never waits for readers.
_Avoid_: WAL mode, journal mode

**Raw table**:
The table that a copy loads, `raw_<name>` for the reader view `<name>`, for example `raw_documents`. The destination names it from the reader name, in the same file as the reader view. It can hold kept columns beside the columns of the stream.
_Avoid_: Staging table, source table

**Kept column**:
A column that a raw table stores and its stream no longer has, as the glossary of [elt](../../elt/CONTEXT.md) defines it with "Returning column". In SQLite:

- An evolve keeps its type and its values, removes its `NOT NULL`, `CHECK` and key, and takes it out of the reader view and the catalog.
- A row that a load inserts has `NULL` there, and so does a row that a record replaces. The history takes the replaced row with the value that it had.
- A swap leaves it behind, for example in an overwrite whose reader view still shows the column. An overwrite of a raw table that fits the stream, with its reader view, swaps nothing and keeps it.
- An evolve empties a returning column of another type or shape, and gives one of the same type and shape its stored values again. An integer and a 64-bit integer count as the same type.
- An ordinary column that a host adds to the raw table is also a kept column. A generated column is not, because SQLite computes its value.

The evidence is in the [tests of kept columns](./src/kept-columns.test.ts) and the [writer](./src/sqlite-writer.ts) (#10386).
_Avoid_: Dropped column (the raw table still stores it), internal column (the destination's own)

**Nested column**:
The one `TEXT` column of a raw table that holds a list, a struct or an open object, as its canonical JSON text; the glossary of [elt](../../elt/CONTEXT.md) defines these words. Its `CHECK` accepts only a JSON array for a list, and only a JSON object for a struct or an open object. It cannot be a key ([source](./src/sqlite-column.ts), [test](./src/nested-values.test.ts)).
_Avoid_: JSON column (SQLite has no JSON type), array column, child table (the items are not rows)

**Reader view**:
The view that a copy makes over its raw table, for example `documents`. The host gives its name, the reader name, to `table`. Each copy has one. Readers query it. It shows the external schema of the stream. When the columns of the stream change, an evolve or a swap makes the view again, and the new view shows no kept column ([test](./src/kept-columns.test.ts), #10386).
_Avoid_: View (a `View` is a derived dataset)

**External schema**:
The columns that a reader sees of a stream: its columns and `loaded_at`, or the key, the engine columns and the rule columns of a computed dataset. A reader view, a reading, `asOfSelect` and `asOfDefinitions` show exactly these. The internal columns `committed_in`, `_elt_row_hash`, `replaced_in` and `_rowid_` are for the SQL of the destination only.
_Avoid_: Public columns, visible columns

**Catalog**:
The view `catalog` that lists each described view of the SQLite file and its described columns. It lists no table ([source](./src/sqlite-warehouse.ts)). Its declaration, `catalog`, holds the view and `_elt_descriptions`; the warehouse declaration holds it, and a file that only takes published views applies it alone.
_Avoid_: Schema, metadata

**View**:
A derived dataset that SQLite computes on each read, from its SQL. It names no inputs: its SQL reads them.
_Avoid_: Reader view, materialized view

**Wait**:
A derived dataset waits while a relation that it reads is not there, and its refresh does not fail. A view waits for what a copy of the pipeline, or a derived dataset before it, has not made yet: a reader view, a raw table, or a relation that the derived dataset names as its own, such as one of the parts of a computed dataset or the FTS5 table of a keyword index. The refresh then makes no view. A computed dataset waits for each table and view of its `from`, and keeps the output rows that it made. A clear at that time removes them all, because nothing tells what they were made of.
_Avoid_: Skip (the pipeline skips a dataset that reads a failed one, which then keeps its data), pending

**Computed dataset**:
A derived dataset that keeps one output row for each key in the table `raw_<name>`. Readers query it through the view `<name>`. Each refresh is a load of the SQLite file, so its commits have numbers and its table has a history.
_Avoid_: Cache, index, materialized view

**Output row**:
The row that a computed dataset keeps for one key: the key, the input hash, the rule identity, the status, the error, and the columns of the rule.
_Avoid_: Result, record

**Status**:
`computed` when the rule made a value, `empty` when it found nothing to keep, and `failed` when it failed on the input. The refresh after the next pass tries a `failed` row again.
_Avoid_: State (a checkpoint holds state), outcome

**Input hash**:
The SHA-256 of the input of an output row. A changed input hash makes the output row again.
_Avoid_: Checksum, fingerprint, sha256 (the ref of a stored file is also named by a SHA-256)

**Declaration**:
The `CREATE TABLE` statement of the raw table of a computed dataset. When the stored table is different, a refresh makes the table again.
_Avoid_: Schema version, migration

**Stage**:
The `TEMP` table where one stream keeps its operations until its next commit. Only its connection sees it.
_Avoid_: Buffer, batch, staging table (a stage is not in the SQLite file)

**Hidden table**:
The table `_elt_next_<hash>` that a reload commits into. When the stream ends with no failure, a raw table that fits the stream takes its rows by difference, also when it has kept columns. In a reload of the whole stream, the hidden table takes the place of a raw table that does not fit, or whose reader view shows other columns ([source](./src/sqlite-writer.ts)).
_Avoid_: Shadow table, temp table

**Recorded shape**:
The spelling, as the glossary of [elt](../../elt/CONTEXT.md) defines it, that the destination keeps in `_elt_shapes` for each nested column of a raw table or a hidden table, for example `struct(city text)`. The `CREATE TABLE` text says only that such a column holds a JSON array or object, so the destination records the shape in the transaction that makes the table. A kept column keeps its recorded shape. When the recorded shape is missing or is not the declared one, an evolve empties a returning column; for any other column, it refuses the stored rows only if one of them holds a value of that column ([source](./src/sqlite-shapes.ts), [test](./src/nested-values.test.ts), [test of kept columns](./src/kept-columns.test.ts), #10098, #10386).
_Avoid_: Schema version, column type (the type of a nested column is always `TEXT`), fingerprint

**Checkpoint tables**:
The tables `zukhruf_checkpoints` and `zukhruf_checkpoint_states` that keep the checkpoints of the copies in the destination's file. The checkpoint store makes them at its first operation; the warehouse declaration does not hold them.
_Avoid_: Checkpoint file, state database

**Warehouse declaration**:
`warehouse`, the declaration of each object of a destination's file whose shape no stream decides: the numbering, `_elt_writers`, `_elt_copies`, `_elt_reloads`, `_elt_shapes`, `_elt_files`, `_elt_histories`, the catalog, and the sync history with its views. The host applies it before the first load; the destination only checks it, and throws `SchemaDriftError` when an object is missing or stale.
_Avoid_: Schema, migration, system tables

**Sole writer**:
A `SQLiteSyncHistory` whose host knows that no other process runs a pass of its connections. Its install fails the passes that it finds unfinished.
_Avoid_: Leader (the leader of a flight is one host that can be a sole writer), owner

**Epoch**:
The id that names the numbering of the commits of a SQLite file. A file that is made again has a new epoch, and its numbers start again.
_Avoid_: Generation, version

**Position**:
`<epoch>:<number>`: the last commit of a closed load, when no other load has commits before and after it. A load is a pass of a connection or a refresh of a computed dataset. A reader at a position sees no part of a pass or of a refresh. A reading of a commit that is not a position fails.
_Avoid_: Offset, cursor (eca keeps a cursor), checkpoint

**Row hash**:
`_elt_row_hash`: the SHA-256 of the values of the columns of a row, an internal column. An evolve that changes the storage type of a column, or that empties a returning column, sets it to null in each row that had a value there, until a commit writes the row again. An evolve that only loses a column changes no row hash: the hash of a row last written with a value there still counts that value ([source](./src/sqlite-writer.ts)). A deduplicating load that finds a stored row with the same row hash leaves that row as it is, and so does a difference.
_Avoid_: Checksum, version, input hash (a computed dataset keeps an input hash)

**Difference**:
How an overwrite or a reload replaces the rows of a raw table. It compares the rows as multisets by row hash: the k-th copy of some values matches the k-th copy of the same values. A row with a match stays, with its commit. A row of the raw table with no match goes into the history. A new row with no match enters.
_Avoid_: Diff, merge (a commit merges the stage), sync

**History**:
The table `_elt_history_<hash>` that keeps the rows of a raw table that commits changed or removed. Each row has `replaced_in`, an internal column, the number of the commit that changed or removed it, and the values that it had in the kept columns ([test](./src/kept-columns.test.ts)). The file of a row of the history stays, in the SQLite file and in a file storage.
_Avoid_: Audit log, archive, changelog

**Reading**:
A read-only connection to the SQLite file as of one position. Each raw table, reader view and view shows the rows that the commit of the position left. A raw table and its reader view show the columns that the reader view has when the reading opens, also at an older position ([source](./src/sqlite-as-of.ts)). The sync history cannot be read in it.
_Avoid_: Snapshot (SQLite gives each read transaction a snapshot), time travel, version

**Views of a position**:
The `TEMP` views `<prefix>_<name>` that show an attached SQLite file as of one position in a connection of the reader, as `asOfDefinitions` gives them. They read the file when they are read. When the file no longer reads the position exactly, each read fails.
_Avoid_: Copy, snapshot, mirror

**Retention**:
How long the history keeps a position readable after its commit: 30 days by default, set on the `SQLiteDestination`. Each commit deletes the history rows that only positions older than the retention read, the commits before min valid, and the closed loads that have no commit left.
_Avoid_: TTL, expiry (an expired position is the result), vacuum

**Min valid**:
`min_valid` of `_elt_epoch`: the oldest position that a reading reads exactly. Each commit moves it to the newest position that is older than the retention, and a clear sets it to its own commit; `expired_by` names which one set it last. It never passes the newest position. A position older than it is expired.
_Avoid_: Low-water mark, horizon, oldest version

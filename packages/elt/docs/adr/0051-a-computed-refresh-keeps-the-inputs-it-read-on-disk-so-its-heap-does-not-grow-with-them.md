# A computed refresh keeps the inputs it read on disk, so its heap does not grow with them

Status: Accepted 2026-12-21 (backlog #9403).

Decision-makers: Ezz asked on 2026-12-21 for a fix of the cause in core, for every destination, not a workaround in one ("for elt we need proper coherence fix and not workaround").

## Context and Problem Statement

`refreshComputed` took `inputs: () => Promise<ReadonlyMap<string, Input> | null>`. Each destination read every row of every relation of the dataset, called `rule.read` on it, and built a `Map` of every input. The refresh then kept every input in `addressed` while it read the identities, and every due input in `due` until its call ran. So the heap of a refresh grew with the size of the inputs, not with `rule.batch`.

On 2026-12-19 agent-backlog's `silver_backlog_calls`, a computed dataset over a table of 1,005,156 tool calls with their result text, died with "JavaScript heap out of memory" at 4 GB after 3 minutes; the stack ended in `Statement.all` of node:sqlite. elt-postgresql read through a cursor but still filled the `Map`; elt-sqlserver read each relation with one `query`. A fix in one destination cannot bound the heap while the core holds every input.

## Decision

1. **The destination streams rows, not inputs.** `refreshComputed` takes `rows: InputRows`, `(take: (row: LoadedRow<string>) => void) => Promise<boolean>`. The destination gives `take` each row of each relation, in the order of `from`, with only the columns that the rule reads, as it reads them: `StatementSync.iterate()` in elt-sqlite, the cursor of postgres.js in elt-postgresql, and `stream` of `@zukhruf/sql/mssql` in elt-sqlserver. It gives `false` when a relation is gone, as `null` said before. `take` is synchronous and adds no I/O of the network, but it keeps each row on the local disk, a V8 serialize and an `INSERT`, while the read of its relation is open, so that read takes longer than when the rows stayed in the heap.
2. **The core reads each row and keeps it in a TEMP table of SQLite.** `ReadInputs` calls `rule.read` on each row and keeps the first row of each key, `INSERT OR IGNORE`, as V8 serializes it, in a TEMP table of an anonymous temporary file: `open(':memory:')` with `PRAGMA temp_store = FILE`, as the `SqliteSnapshotIndex` of ADR 0045 keeps a snapshot. The system removes the file when the connection closes or the process dies. The first relation still wins a key, now in one place and not in each destination.
3. **The refresh keeps the head of each input, not the input.** The identity pass reads the rows back in order, `rule.concurrency` at a time, and keeps for each key only its input hash and rule identity. That is what the stored-output holders of ADR 0039, `prepare(keys, reuse)`, the trigger's tried set and the counts need. `due` keeps heads only.
4. **A call reads its inputs again by key from the file.** A call of a batch reads the row of the first key of each address of its batch from the TEMP table and calls `rule.read` on it again. So the inputs in the heap are those of the calls that run, as ADR 0041 bounds their rows. `rule.read` must give the same input for the same row; a row that it no longer reads fails the refresh with a `TypeError`.
5. **A refresh computes the inputs it read.** The input hash of a row and the input that the rule computes come from the same kept row, so a stored row always holds the output of its input hash. An input that a copy changes while the rule computes is computed as the refresh read it, and the refresh after the next commit makes it again, since its hash changed (ADR 0046).

The precedents:

- **dlt** extracts the rows of a resource into files of a load package on the local disk before it normalizes and loads them, so a pipeline handles more data than memory (`dlt/extract`, `dlt/common/storages/load_package.py`).
- **Airbyte** destinations buffer records on disk in a staging file and flush by size (the `SerializedBufferingStrategy` of the Java CDK), not by holding the stream in memory.
- **Spark and Flink** keep their state bounded: Spark spills a shuffle or a sort to local disk when its memory fills, and Flink's RocksDB state backend keeps keyed state on local disk.
- **SQLite's own sorter** spills to temporary files; ADR 0045 already uses it for the snapshot of a pass.

## Considered Options

- **A streaming read in the destination only.** `iterate()` in elt-sqlite drops the array of rows, about half the peak, but the core still builds and spreads a `Map` of every input. Rejected: the heap still grows with the inputs.
- **Keep the bodies in the heap.** The present design. Rejected: it fails at 1 M rows of text, and every larger dataset fails sooner.
- **Read each batch's inputs again from the destination by key.** A destination cannot select a row by its key: `rule.read` makes the key in JavaScript from the row, and a view has no row locator such as a rowid. Each call would scan every relation. Rejected.
- **Read every relation a second time while the rule computes.** The read would stay open for as long as the rule runs, hours for a model, holding a snapshot in SQLite and a lock that blocks a copy's DDL in Postgres and SQL Server. Rejected.
- **Keep the inputs on disk, in a TEMP table of SQLite.** Selected. The read of the destination adds a local disk write for each row and no round trip, the inputs on disk are one snapshot, and the heap holds one head per key.

## Consequences

- The heap of a refresh holds, for each input, its key, input hash and rule identity, and the destination's map of stored outputs, which holds the same three for each output row. The inputs in the heap are those of the calls that run. A refresh of 8,000 inputs of 25,000 characters, 200 MB of text, runs in a heap of 96 MB; before this decision it ran out of it.
- A refresh writes its inputs to a temporary file of the size of the rows that it reads, in SQLite's temporary folder (`SQLITE_TMPDIR`, else `TMPDIR`, else `/var/tmp`, `/usr/tmp`, `/tmp`).
- Each row is serialized once, read back once for its identity, and read back again once for each call that computes it.
- A destination that streams no rows yet, such as a new one, implements `rows` and never calls `rule.read` itself.

## Confirmation

- `packages/destinations/sqlite/src/computed-memory.test.ts`, in a child process with `--max-old-space-size=96`, loads 8,000 notes of 25,000 characters and refreshes a computed dataset of their lengths, in batches of 10. Every row is computed. On the code before this decision the process stops with "Reached heap limit Allocation failed - JavaScript heap out of memory".
- The same file shows that a refresh computes the input it read when a copy changes it while the rule computes, and that the refresh after the pass makes it again.

# A computed refresh keeps its position, and skips while no input changed

Status: Accepted 2026-12-10 (elt backlog #7810, Step A, step 3 of 3).

Updated 2026-12-10 (#7810 step 4): the position, its claim and commit, and the skip rule moved into `refreshComputed` of `@eltjs/elt` ([elt ADR 0046](../../../../elt/docs/adr/0046-a-computed-refresh-keeps-a-consumer-position-over-the-change-log-of-its-inputs.md)), at strike 3 of the Rule of Three, as ADR 0012 decided for the rules that the destinations share. The position is now `{ fingerprint, inputs, outputs }` with an identity, an epoch and a mark for each input; the identity of an input is the identity of its raw table and of its history. `SqlServerChangeLog` gives the facts of the database; one statement answers whether any input changed, and a refresh after the passes asks for failed rows in a second one. `computed-position.ts` is gone.

Decision-makers: Ezz decided Step A of #7810 on 2026-12-10. The elt-sqlserver implementer session of 2026-12-10 chose the identity of a relation.

As in [elt-postgresql ADR 0018](../../../postgresql/docs/adr/0018-a-computed-refresh-keeps-its-position-and-skips-while-no-input-changed.md), which this destination follows as [ADR 0001](./0001-the-sql-server-destination-takes-the-declarations-of-elt-postgresql.md) says. Each refresh of a `ComputedDataset` read every row and every column of each relation of `from` (`SELECT *`), then asked the rule for the identity of every input. The database already keeps a change log: each loaded row has `committed_in`, the number of its commit ([ADR 0002](./0002-a-commit-number-is-the-rowversion-of-its-commit-row.md)), each row that a commit replaces or removes goes into a history with `replaced_in` ([ADR 0005](./0005-a-commit-is-one-merge-whose-output-keeps-the-replaced-rows-in-the-history.md)), and `MIN_ACTIVE_ROWVERSION()` gives the high-water mark below which each number is settled.

## Decision

1. **A refresh selects only the columns that the rule reads** (`Rule.reads`) of each relation that has them. A relation that has none of them gives each of its rows as a row with no column, as T-SQL selects at least one column.
2. **A refresh that ends `current` keeps a position** `{ epoch, mark, fingerprint, inputs, outputs }`: the epoch of the numbering, the high-water mark (`settledMark`) taken before the reads, the rule's `fingerprint()`, and the identity of each input's raw table and history and of each table, history and view of the dataset. It is a partition of a `@zukhruf/checkpoint` consumer group in `_warehouse`, as [elt ADR 0038](../../../../elt/docs/adr/0038-a-copys-checkpoint-is-a-partition-of-a-consumer-group-kept-by-the-destination-and-a-commit-writes-the-stage-in-its-transaction.md) keeps a copy's checkpoint: the group is the dataset's name, the stream is the SHA-256 of its declaration (the statements of its tables, its description, the key and the rule's columns, its indexes), and the partition is `'0'`. The refresh opens `SqlServerCheckpointStore` on the connection of its load, as `SqlServerDestination.load` does ([ADR 0018](./0018-the-checkpoints-are-kept-on-the-connection-of-the-load.md)). A refresh that stops, fails or waits stores nothing, and a fenced commit of the position, from an older refresh, is ignored.
3. **The identity of a relation is its `object_id` and its `create_date`** in `sys.objects`. A relation that is dropped and made again, or a table that a reload swaps in by `sp_rename`, is a new object. An `object_id` is unique only among the objects that exist, so the `create_date` also tells apart an object made again with the `object_id` of one that was dropped.
4. **The next refresh ends `current` at once**, with `status.current()` and no counts, when every one of these holds: the position exists; its epoch is the database's, and its mark is not before `min_valid`; the fingerprint is the same; every input and output relation exists with the same identity; no input's raw table has a row with `committed_in` after the mark, and no input's history a row with `replaced_in` after it; and the refresh is a commit refresh, or the dataset has no `failed` row. One statement answers the last two. Otherwise the refresh compares every input, projected.
5. **A `View` in `from` keeps no log**, so a dataset that reads one compares every input at each refresh, and keeps no position.

The name of a history, the first 40 hex digits of the SHA-256 of the target's qualified name, was written in three places (the writer, the parts table and the computed dataset); the gate is the fourth, so `TargetHistory` takes the target's qualified name and derives the name itself, as in elt-postgresql.

Precedents: SQL Server's own change tracking reads `CHANGETABLE(CHANGES t, @last_sync_version)` and reinitializes when the version is before `CHANGE_TRACKING_MIN_VALID_VERSION`; a Snowflake stream keeps an offset for its consumer; Snowflake dynamic tables and dbt (`--full-refresh`) rebuild when the position is no longer valid.

## Considered Options

- **Change tracking of SQL Server on each raw table.** The destination already numbers each commit and keeps each replaced row, so change tracking would be a second log, written at each commit.
- **The `object_id` alone.** It names an object only while the object exists.
- **The options that elt-postgresql ADR 0018 weighed**: a table of the destination for the positions, a clear at the remake of the tables, and a position that moves at each skip. The same reasons hold here.

## Consequences

- A refresh claims its partition at each run, one transaction, and a refresh that compares writes its position after `current`.
- A rule whose `read` changes with no change to its `fingerprint()` skips until an input changes.
- A skip does not run the retention of the dataset's histories, nor reconcile its indexes. The next refresh that compares runs both.
- `committed_in` of a raw table has no index of its own, so the check of an input scans its raw table on the server, and sends no row. The history has its index on `replaced_in`.
- The first refresh after a declaration change, a drop or a reload swap of an input table compares every input.

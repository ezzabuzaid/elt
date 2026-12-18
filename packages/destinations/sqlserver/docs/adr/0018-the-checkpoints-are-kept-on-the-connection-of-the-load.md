# The checkpoints are kept on the connection of the load

Superseded in part on 2026-12-18 (zukhruf #9064) for the checkpoint tables: `warehouse` no longer holds the statements of `SqlServerCheckpointStore.declaration(…)`, which `@zukhruf/checkpoint` 0.8.649 removed. The one `CheckpointStore` over a `@zukhruf/database` database makes its two tables at its first operation ([checkpoint ADR 0021](https://github.com/JanuaryLabs/zukhruf/blob/main/packages/checkpoint/docs/adr/0021-the-store-provisions-its-two-tables-at-its-first-operation-and-keeps-their-rows.md)). The host no longer applies them in `warehouse`, so the part that ADR 0020 decided is superseded too. The rest of this decision holds.

Superseded in part on 2026-12-11 (#7826) by [ADR 0022](./0022-the-destination-works-through-sql-server-data-source-of-zukhruf-sql.md): the checkpoints are kept on the data source of the load, and the store's commit runs the write of the stage in its transaction. The stage is a table of `_warehouse`, not a `#temp` table, and `sqlServerSession` is gone: the host applies `warehouse` on a `SqlServerDataSource`.

Superseded in part on 2026-12-02 (#2625, #6877) for who makes the checkpoint tables. The host applies them before the first load, in `warehouse`, the declaration of `@zukhruf/schema-drift/sqlserver` that the destination exports, which holds the statements of `SqlServerCheckpointStore.declaration('_warehouse')` with the other fixed objects of the warehouse and its ledger in `_warehouse`; the host applies it through `sqlServerSession(connection)` ([ADR 0020](./0020-the-host-applies-the-warehouse-declaration-that-the-destination-exports.md)). A load and `checkpoints()` only check the tables, and throw `SchemaDriftError`, of the failure type `config`, when one is missing or stale ([checkpoint ADR 0014](https://github.com/JanuaryLabs/zukhruf/blob/main/packages/checkpoint/docs/adr/0014-a-store-checks-its-tables-when-it-opens-and-the-host-applies-the-declaration-that-the-store-exports.md); [elt-postgresql ADR 0014](../../../postgresql/docs/adr/0014-the-host-applies-the-warehouse-declaration-that-the-destination-exports.md)).

Status: Accepted 2026-11-28 (backlog #6281).

Decision-makers: the zukhruf session mutex-8c, from the evidence of [elt ADR 0038](../../../elt/docs/adr/0038-a-copys-checkpoint-is-a-partition-of-a-consumer-group-kept-by-the-destination-and-a-commit-writes-the-stage-in-its-transaction.md).

`SqlServerCheckpointStore({ login })` kept the checkpoints in `_warehouse._elt_checkpoints`, with a lease row for each copy (ADR 0009). A stage keeps its rows in `#temp` tables of the load's connection (`sql-server-writer.ts`), so the store could not commit them: the stage committed, and the checkpoint was saved after it, at least once (#2015).

## Decision

The destination keeps the copies' checkpoints in the warehouse's schema with `SqlServerCheckpointStore` of `@zukhruf/checkpoint/sqlserver`, opened on the load's connection (`sql-server-checkpoint-session.ts`). The store's transaction runs as `SqlServerLoad.transaction` does, so a stage's merge, numbered by `SqlServerLoad.number`, runs in the write of the checkpoint commit, and its rows and its checkpoint commit together. The store keys its rows by `binary(32)` hashes and counts with integers, so `SqlServerConnection.query` takes text, numbers, bytes and `null`. No lease keeps a copy: a newer claim fences the older run (checkpoint ADR 0008). `checkpoints()` opens the store on a connection of its own, for a reset or a clear.

## Considered Options

- **A store that the host gives, on a connection of its own.** It cannot see the load's temporary tables, so every commit stays at least once.

## Consequences

- Each commit of an incremental copy is exactly once. The old tables and files are not read, migrated or dropped.
- A second run of a copy takes over at once, and the older run stops at its next commit with `CheckpointFencedError`.

## Confirmation

`src/checkpoints.test.ts` of the destination: a run that a newer run claimed lands nothing at its next commit, and the newer run keeps its rows and its checkpoint.

# The checkpoints are kept in the file of the destination, on the connection of the load

Superseded in part on 2026-12-18 (zukhruf #9064) for who makes the checkpoint tables: the one `CheckpointStore` over a `@zukhruf/database` `SqliteDatabase` makes its two tables at its first operation ([checkpoint ADR 0021](https://github.com/JanuaryLabs/zukhruf/blob/main/packages/checkpoint/docs/adr/0021-the-store-provisions-its-two-tables-at-its-first-operation-and-keeps-their-rows.md)). The checkpoints are still kept in the file of the destination, on the connection of the load.

Superseded in part on 2026-12-02 (#2625, #6877) for who makes the two tables. The host applies them to the file before the first load, with the other fixed objects of the file: `warehouse`, which the destination exports, holds the statements of `SqliteCheckpointStore.declaration` of `@zukhruf/schema-drift/sqlite` ([ADR 0012](./0012-the-host-applies-the-warehouse-declaration-that-the-destination-exports.md)). A load and `checkpoints()` only check the tables, and throw `SchemaDriftError`, of the failure type `config`, when one is missing or stale ([checkpoint ADR 0014](https://github.com/JanuaryLabs/zukhruf/blob/main/packages/checkpoint/docs/adr/0014-a-store-checks-its-tables-when-it-opens-and-the-host-applies-the-declaration-that-the-store-exports.md); [elt-postgresql ADR 0014](../../../postgresql/docs/adr/0014-the-host-applies-the-warehouse-declaration-that-the-destination-exports.md)).

Status: Accepted 2026-11-28 (backlog #6281).

Decision-makers: the zukhruf session mutex-8c, from the evidence of [elt ADR 0038](../../../elt/docs/adr/0038-a-copys-checkpoint-is-a-partition-of-a-consumer-group-kept-by-the-destination-and-a-commit-writes-the-stage-in-its-transaction.md).

`SQLiteCheckpointStore({ path })` kept the checkpoints in a file of their own, with a lock for each copy (ADR 0005). A stage keeps its rows in `temp` tables of the load's connection (`sqlite-writer.ts`), so the store could not commit them: the stage committed, and the checkpoint was saved after it, at least once (#2015).

## Decision

The destination keeps the copies' checkpoints in its own file, in the tables `zukhruf_checkpoints` and `zukhruf_checkpoint_states` of `SqliteCheckpointStore` of `@zukhruf/checkpoint/sqlite`, opened on the load's connection. A stage's merge is synchronous, as `SqliteWrite` is: it runs in the store's `BEGIN IMMEDIATE`, as a savepoint of `@zukhruf/sqlite-transaction`, so its rows and its checkpoint commit together. `isReserved` names the two tables, so a reader that follows the data of a file skips them. The checkpoint file and its `.locks` file are no longer used.

## Considered Options

- **A store that the host gives, on a connection of its own.** It cannot see the load's temporary tables, so every commit stays at least once.

## Consequences

- Each commit of an incremental copy is exactly once. The old tables and files are not read, migrated or dropped.
- A second run of a copy takes over at once, and the older run stops at its next commit with `CheckpointFencedError`.

## Confirmation

`src/checkpoints.test.ts` of the destination: a run that a newer run claimed lands nothing at its next commit, and the newer run keeps its rows and its checkpoint.

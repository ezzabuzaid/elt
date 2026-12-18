# The checkpoints are kept on the connection of the load

Superseded in part on 2026-12-18 (#9299) for the class of the load's queryable. `PostgresLoad.queryable` is `PostgresJsReservedQueryable` of `@zukhruf/sql/postgres-js` over the load's reserved connection, since `@zukhruf/sql` 0.8.666 gives `PostgresJsQueryable` only the pool; every call and every transaction still runs on that one connection ([sql ADR 0019](https://github.com/JanuaryLabs/zukhruf/blob/main/packages/sql/docs/adr/0019-a-data-source-lends-one-connection-with-reserve-which-the-borrower-releases-or-destroys.md)).

Superseded in part on 2026-12-18 (zukhruf #9064) for the store: the checkpoints are kept with the one `CheckpointStore` of `@zukhruf/checkpoint` over a `@zukhruf/database` `PostgresDatabase`, since `@zukhruf/checkpoint` 0.8.649 removed `PostgresCheckpointStore` and its `/postgres` subpath; the store makes its two tables at its first operation ([checkpoint ADR 0021](https://github.com/JanuaryLabs/zukhruf/blob/main/packages/checkpoint/docs/adr/0021-the-store-provisions-its-two-tables-at-its-first-operation-and-keeps-their-rows.md)). The checkpoints are still kept on the connection of the load.

Status: Accepted 2026-11-28 (backlog #6281).

Superseded in part on 2026-12-11 (#7827) for how the store's transaction runs. The store runs on `PostgresLoad.queryable`: `PostgresJsQueryable` of `@zukhruf/sql/postgres` over the load's reserved connection (its ADR 0014), whose transaction sends `BEGIN` with its first statement and `COMMIT` with the statements that its work left unawaited, on that connection. `PostgresLoad` lets go of the numbering gate when that transaction fails (`src/numbered-commits.test.ts`, the test of a checkpoint commit that fails as it takes its number). `postgres-checkpoint-session.ts` no longer has the load's variant.

Decision-makers: the zukhruf session mutex-8c, from the evidence of [elt ADR 0038](../../../elt/docs/adr/0038-a-copys-checkpoint-is-a-partition-of-a-consumer-group-kept-by-the-destination-and-a-commit-writes-the-stage-in-its-transaction.md).

`PostgresCheckpointStore({ url })` kept the checkpoints of every connection in `_warehouse._elt_checkpoints` on a connection of its own, with a session lock for each copy (ADRs 0001 and 0010). A stage keeps its rows in `TEMP` tables that only the load's `max: 1` connection sees (`postgres-writer.ts`), so the store could not commit them: the stage committed, and the checkpoint was saved after it, at least once (#2015).

## Decision

The destination keeps the copies' checkpoints in `_warehouse` with `PostgresCheckpointStore` of `@zukhruf/checkpoint/postgres`, opened on the load's connection (`postgres-checkpoint-session.ts`). The store's transaction runs as `PostgresLoad.transaction` does, with `BEGIN` and `COMMIT` on that connection, and it lets go of the numbering gate when it fails. A stage's merge, numbered by `PostgresLoad.number`, runs in the write of the checkpoint commit, so its rows and its checkpoint commit together. `checkpoints()` opens the store on a connection of its own, for a reset or a clear.

## Considered Options

- **A store that the host gives, on a connection of its own.** It cannot see the load's temporary tables, so every commit stays at least once.

## Consequences

- Each commit of an incremental copy is exactly once. The old tables and files are not read, migrated or dropped.
- A second run of a copy takes over at once, and the older run stops at its next commit with `CheckpointFencedError`.

## Confirmation

`src/checkpoints.test.ts` of the destination: a run that a newer run claimed lands nothing at its next commit, and the newer run keeps its rows and its checkpoint.

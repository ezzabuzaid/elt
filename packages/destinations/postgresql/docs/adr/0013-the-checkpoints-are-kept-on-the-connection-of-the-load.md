# The checkpoints are kept on the connection of the load

Status: Accepted 2026-11-28 (backlog #6281).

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

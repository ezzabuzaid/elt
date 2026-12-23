# A clear empties the target in the transaction that resets its checkpoint

Status: Accepted 2026-12-23 (backlog #9700). It replaces the last sentence of point 6 of [ADR 0038](./0038-a-copys-checkpoint-is-a-partition-of-a-consumer-group-kept-by-the-destination-and-a-commit-writes-the-stage-in-its-transaction.md).

Decision-makers: Ezz, on 2026-12-23: "Fix it now", and then "Build it as shown".

`pipeline.clear()` first resets the checkpoint of a copy, and then empties its target, in two transactions. ADR 0038 says of a crash between them that the next run reads the rows again. That is right for an overwrite and for a deduplicated copy. An append loads each row a second time, and no later run repairs it, since the state is the same as after `pipeline.reset()`, which keeps the rows on purpose. A clear that fails between the two steps does the same as a crash. Reproduced on elt-sqlite and elt-parquet on 2026-12-23. A clear that the destination refuses, since another copy owns the target, has lost the checkpoint too.

## Decision

`Clearing` has `reset`, the mirror of the `checkpoint` that a stage gets in `commit` and `complete`. A destination empties the target in the write that it gives `reset`.

```ts
type Clearing<E extends Engine> = {
  readonly writer: string;
  readonly clock: PipelineClock;
  readonly connection: string;
  // Resets the checkpoint of the copy, which fences a live run, in the
  // transaction that write gets.
  readonly reset: (write: Write<E>) => Promise<void>;
};
```

- A full refresh keeps no checkpoint. Its clear takes the same path, and `reset` then only runs the write.
- A destination that refuses the clear, such as with `TargetOwnedError`, throws in the write. The checkpoint then stays too.
- The stored files go after the commit, as today: `committed` gets the values that the target keeps.
- `pipeline.clear()`, `pipeline.reset()` and each stored shape stay the same.

`ConsumerGroup.reset` of `@zukhruf/checkpoint` runs the write in its transaction (its ADR 0023). There, a claim that comes during a reset waits for its end. So the first run of a copy that starts during a clear does not save a checkpoint for rows that the clear then removes.

## Considered Options

- **Empty the target first, and reset after.** A crash between them leaves a checkpoint past rows that are gone.
- **A mark that a clear is open, which the next run finishes.** Each destination keeps the checkpoints in the store that holds its rows, or beside it, so one transaction can do both.

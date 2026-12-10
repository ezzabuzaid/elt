# A stream commit sends its merge with the checkpoint writes, and waits four times

Status: Accepted 2026-12-10 (backlog #7644, change 1).

Decision-makers: Ezz approved change 1 of #7644 on 2026-12-10: the commit transaction of a stream in three flights, with the commit of `@zukhruf/checkpoint` that no longer waits for each statement (its ADR 0016). The elt-postgresql implementer session of 2026-12-10 chose the shape below.

A round trip is the time from a statement to its reply. A flight is what the client sends before it must wait for a reply, so each flight after the first costs one round trip: 98 ms from a MacBook to devbox (#7643). Postgres answers the statements of one connection in the order they arrive, and postgres.js sends a statement before the reply of the one before when the caller does not wait for it (pipelining).

The commit of one stream with its checkpoint is one transaction on the reserved connection of the load (ADR 0013, ADR 0016). Up to this decision it waited 11 times on a warm session, because the writer and the history waited for each statement of the merge: the fence, the numbering, a read of the target's and the history's columns, the history keep of the rows that a DELETE removes, the DELETE, the same read again, the history keep of the rows that an upsert replaces, the upsert, the TRUNCATE of the stage with the retention of the history, the checkpoint writes and the COMMIT. On 2026-12-08, before #7644 change 2 and the commit of `@zukhruf/checkpoint` 0.8.428, it waited 18 times (report `elt-pass-round-trips.md` of the #7644 study, section "T3 Commit transaction").

## Decision

1. `BEGIN` and the fence of the checkpoint go in the first flight. The store compares the epoch before the `write` of the commit runs (`@zukhruf/checkpoint` ADR 0008).
2. The `write` sends the numbering, the claim or the ownership check, the last rows of the stage, and the read of the columns of the target and of its history, in the second flight. It waits for their replies and checks the numbering before anything else of the commit can fail (`postgres-numbering.ts`).
3. From those replies the `write` makes every other statement of the merge: the `ALTER` that makes the history follow the target when the shape changed, the keep and DELETE of each reset partition, the merge itself (for a deduplicated load: the keep of the deleted rows, the DELETE, the keep of the replaced rows and the upsert), the TRUNCATE of the stage and the retention of the history. It sends them in that order and resolves without waiting for their replies. The store then sends its own writes in the same flight (the third). The order of the statements, and thus the order of the locks (the fence row lock, the commit gate, the number lock, the loads `FOR SHARE`), does not change.
4. The history follows the target from the one read of step 2. The second read of the same columns in the same transaction is gone. When the commit claims the target, the claim makes the history follow, and no read is sent.
5. The `COMMIT` goes out once the store's writes have replied, in the fourth flight. `PostgresLoad.transaction` raises when the `COMMIT` answers `ROLLBACK`.
6. When a statement of the third flight fails, Postgres refuses each statement after it with `25P02`, the writes of the store included. The store throws that `25P02`. The writer then waits for the replies of its own statements and throws the error of the first one that failed. The failure type of the copy is thus that of its real cause: a `40P01` deadlock stays `transient`, and a `23514` check violation stays `system` (`postgres-failure-type.ts`).
7. A commit without a checkpoint sends the same statements with its `COMMIT` in one flight, as before.

## Considered Options

- **Wait for each statement.** This was the shape before this decision: 11 waits on a warm session.
- **Wait for the merge in the `write`, then let the store send its writes.** The `write` would surface its own error with no extra code, but the commit waits five times.
- **The `COMMIT` in the third flight too.** The store waits for the replies of its writes before its transaction work resolves, because it waits once for each batch of state changes (`@zukhruf/checkpoint` ADR 0015 and ADR 0016). Only the store knows which of its statements is the last, so a `COMMIT` in that flight needs a change of the `PostgresSession` port of `@zukhruf/checkpoint`. That is not part of this decision.
- **Server-side checks, so the numbering needs no wait.** The numbering, the ownership check and the fence would raise their own SQLSTATE in SQL. This gives one or two flights, but it moves the checks of the client into SQL. That is not part of this decision.
- **A `write` that sends the merge and resolves, with the merge's own error kept.** This option was selected.

## Consequences

- A commit with its checkpoint waits four times on a warm session. On a new session it waits once more for each prepared statement that the session runs for the first time, for its Describe. A large checkpoint state waits once more for each batch after the first, as in `@zukhruf/checkpoint` ADR 0015.
- The `write` resolves before its statements reply, so the store's writes go out with the merge. A failure of the merge reaches the copy with its own error, not with the `25P02` of the store.
- `merge` of a writer gives its statements unsent, and `FollowedHistory.keep` gives its statement unsent, as `FollowedHistory.remove` and the replace of an overwrite already did.
- A shape change of the target inside a load is followed in the commit that sees it, from the read of step 2. In a commit in which the follow expires each position before it, the history keeps no row of that commit, and the retention of the same commit deletes such rows anyway.

## Confirmation

Tests in `src/round-trips.test.ts`, through a TCP proxy that counts the flights of each transaction from the protocol messages:

- "a stream's commit with its checkpoint, on a warm session, waits four times…": 11 flights for each commit after the first before this decision, 4 after.
- "a merge statement that fails in the flight of the checkpoint's writes fails the copy with its own error…": a hand-made `CHECK` on the raw table refuses the upsert, and the copy fails with `23514`, not `25P02`.

Mutation proof (write-test `mutate.mjs`, mutants in memory, 2026-12-10): a `write` that does not keep the merge's error failed the second test (`25P02`); a `write` that waits for the merge, and a read of the columns after the numbering, each failed the first test.

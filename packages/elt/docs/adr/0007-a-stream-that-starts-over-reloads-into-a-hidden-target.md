# A stream that starts over reloads into a hidden target

Superseded in part on 2026-12-26 (#10386) for what `complete()` does with the hidden target. `complete()` compares the stored target with the stream. After a reload of the whole stream, a target that fits stays and takes the rows of the hidden target by difference. The hidden target takes the place of the target only when the target does not fit or is missing. A reload of some partitions never swaps: it replaces the rows of those partitions by difference, and fails when the target does not fit ([ADR 0024](./0024-a-reset-of-a-partition-reloads-it-into-a-hidden-target.md)).

Superseded in part on 2026-11-28 (#6281) for the saved `{ state, reloading }`. Each partition's position carries `reloading`, and the completion of the reload commits it `false`, the first partition in the transaction of the swap ([ADR 0038](./0038-a-copys-checkpoint-is-a-partition-of-a-consumer-group-kept-by-the-destination-and-a-commit-writes-the-stage-in-its-transaction.md)).

Superseded in part on 2026-11-22 (#5170): `blob().from(file)` and the chunk tables of the destinations are gone, so no file chunk stays while a reload is open. A file storage in the database, the next step of #5170, keeps the bytes of files in the destination.

A SQL Server table can be too large to reload in one commit, and its change history can expire. Before, a `RESET` of the full stream, a restart for a new schema, or a stale table replaced the rows at the first commit. Thus readers saw a part of the table while the reload ran, and a source could send no `STATE` until the reload was complete.

Thus a reload goes into a hidden target. A reload opens when the load prepares the stream (a stored target that does not fit, or a reload that the last run left open), or when a `RESET` of the full stream comes. Its commits, also its checkpoints, go to the hidden target. `complete()` puts that target in the place of the target after the stream ends with no failure. `reloadMode()` is the one decision table of each destination.

The engine saves each checkpoint as `{ state, reloading }`. Thus a reload that fails resumes from its last checkpoint. A hidden target that no checkpoint continues is dropped. A new `RESET` or a clear discards it.

## Considered Options

- **Replace the rows at the first commit.** Readers see a part of the table during the reload.
- **Load into a hidden target and swap it in when the stream ends.** This option was selected.

## Consequences

- Postgres makes the hidden table `_elt_next_<hash>` at the first commit of the reload. It swaps it in at `complete()`, with a lock timeout of 3 seconds. A swap that times out fails the copy, and the next run continues the reload.
- SQLite makes the same hidden table and renames it in at `complete()`, with its reader view. File chunks that rows of either table refer to stay while a reload is open.
- A `RESET` of a partition still replaced only that partition at the next commit. ADR 0024 reloads it into the hidden target too.

Sources: elt 312d8a29, c77d75db.

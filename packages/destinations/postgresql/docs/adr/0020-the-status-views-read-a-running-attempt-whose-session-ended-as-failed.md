# The status views read a running attempt whose session ended as failed

Status: Accepted 2026-12-24 (context-compiler #8890).

Decision-makers: Ezz, who approved that a running attempt whose session is gone reads as `failed` (2026-12-24); the implementer of context-compiler #8890, from the evidence, on the rest.

Only the next attempt of a connection recorded an attempt whose session ended as `failed` ([ADR 0009](./0009-a-running-attempt-holds-a-lock-of-its-session.md), [ADR 0016](./0016-a-pass-holds-one-reserved-connection-so-a-lost-session-fails-the-pass.md)). When no watch runs, no next attempt comes, and readers saw `running` without end. But Postgres shows in `pg_locks` which attempts a live session holds, and each role can read `pg_locks`.

## Decision

`sync_status`, `stream_status` and `extraction_coverage` read an attempt with the status `running` as `failed` when no session holds its lock. The views and the next attempt of the connection use the same error and the same failure type, `endedSession`. No stored row changes until that next attempt.

- **The lock.** The views compare each part of the lock's identity: `locktype` `advisory`, the current database, `objsubid` 2 for a lock of two `int4` keys, and the two keys as `oid`, because `pg_locks` shows a negative key as its unsigned value.
- **The snapshot.** `pg_locks` gives the locks of now, and the rows are of the snapshot of the query. A pass that recorded its outcome after the snapshot holds no lock, but its row still says `running`. Thus the views read the `xmax` of the row after the locks. When the snapshot does not see that transaction, the attempt still ran in the snapshot, and it reads `running`.
- **The end.** `completed_at` is the start of the attempt. A `failed` pass has an end (`PassStatus`), and the time when the session ended is not known.
- **The coverage.** `extraction_coverage` follows, because `readPassStatus` reads the error of a failed stream from its `failures`.
- **The history.** `sync_attempts` shows the stored row.

## Considered Options

- **A process that records ended attempts without a new pass.** Something must run it, and the problem occurs when nothing runs.
- **A test of each lock with `pg_try_advisory_xact_lock` in the view, as the next attempt does.** A read then takes a lock, and two readers at the same time see each other as the owner.
- **The locks alone, with no look at `xmax`.** A reader whose snapshot is older than the outcome of a pass reads a pass that succeeded as `failed`.
- **`now()` as the end.** The end then moves with each read.
- **The views compare the locks.** This option was selected.

## Consequences

- A host applies the declaration again. Until then, `install()` and each load throw `SchemaDriftError`.
- The apply drops the three views and makes them again, so a reader keeps its access only through the default privileges of `marts`.
- A standby does not show the locks of the primary, so read the views on the primary server.
- Two running attempts whose IDs have the same hash still read `running` while either session lives (ADR 0009).

## Confirmation

`src/ended-sessions.test.ts`, on Postgres 18: eight live passes, with hashes of both signs, read `running`; a pass reads `failed` after `pg_terminate_backend`, while its row says `running`, and the next attempt records it; an attempt with the same ID in a different database is not the owner; a snapshot from before an outcome reads `running`; and a role that can read only `marts` reads the same.

Measured on Postgres 18 with 10,000 attempts of 20 connectors, 5 streams each and 20 attempts `running`, as the median of 15 reads: `sync_status` took 680 ms (675 ms before) and `stream_status` 699 ms (682 ms before). A read of all 50,000 rows of `extraction_coverage` took 319 ms (27 ms before). With the JIT compiler off, a separate run took 40 ms to 90 ms (13 ms before), so most of the added time is the JIT compiler.

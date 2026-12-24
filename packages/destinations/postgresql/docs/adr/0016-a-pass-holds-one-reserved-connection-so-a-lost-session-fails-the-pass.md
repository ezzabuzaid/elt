# A pass holds one reserved connection, so a lost session fails the pass

Superseded in part on 2026-12-24 (context-compiler #8890) for how readers see the attempt after a lost session. The status views read it as `failed` at once, and only the stored row stays `running` until the next attempt of its connection ([ADR 0020](./0020-the-status-views-read-a-running-attempt-whose-session-ended-as-failed.md)).

Status: Accepted 2026-12-09 (backlog #7647, fix 2).

Updated 2026-12-09 by [elt ADR 0043](../../../../elt/docs/adr/0043-a-transient-failure-is-retried-by-run-and-by-a-watch-and-a-system-failure-fails-at-once.md) (#3187): `57P01` and `CONNECTION_CLOSED` are `transient`, not `system`. A run, not only a watch, now retries the copies or the pass that lost their session and resolves, and `src/lost-session.test.ts` asserts that.

Decision-makers: Ezz, who approved the reserved connection of the load and of the pass record (2026-12-09); the elt session of #7647, from the evidence, on the rest.

A load kept its stages in `TEMP` tables, and the sync history kept the lock of a running attempt, on a postgres.js session of `max: 1` (`PostgresSession`). When the backend of that session ends, for example because Postgres restarts or the link drops, postgres.js opens a new connection for the next statement and tells nobody. The new session has no stages, no attempt lock and no prepared statements. On 2026-12-08 every copy of a pass failed with `42P01` (a stage that is not there) and `3F000`, and the attempt of the pass could be recorded on a session that did not hold its lock (ADR 0009). The stage held rows that were applied and not committed, so a load that goes on in a new session cannot be correct.

## Decision

The load and the pass record each hold one reserved connection of postgres.js (`sql.reserve()`). postgres.js does not replace a reserved connection, so each statement after a lost session fails with `57P01` (the server ended the backend) or `CONNECTION_CLOSED`. Both are `system` (`postgres-failure-type.ts`).

- **The load.** `PostgresLoad.open` checks the warehouse and records the load in `sql.begin` on the session of `max: 1`, then reserves that session's one connection. A reserved connection has no `sql.begin`, and neither step leaves anything on the session. The stages, each commit (`BEGIN` and `COMMIT`, as before) and the checkpoints (ADR 0013) run on the reserved connection. Dispose closes the load, releases the connection and ends the session.
- **The pass record.** `PostgresSyncHistory.begin` reserves the one connection of its session. The begin transaction (the failure of ended attempts, the attempt, its lock and its coverage), `finish` and `fail` run on it, each in `BEGIN` and `COMMIT`. Dispose releases the connection and ends the session. `recordChecks` and `install` keep their short sessions: they hold no session state.
- **The retry.** A failed copy is `system`, so a watch loads it again from its committed checkpoint (elt [ADR 0042](../../../../elt/docs/adr/0042-a-system-failure-of-the-sync-history-fails-the-pass-that-met-it-not-the-watch.md)). Exactly once (elt ADR 0038), the fencing of a checkpoint and the failure of each stream alone stay as they are.
- **Types.** `Transaction` is `postgres.ReservedSql`. The functions that the load and the sessions share take `postgres.ISql`, the type that postgres.js gives for what a session, a transaction and a reserved connection have in common.

## Considered Options

- **Keep the session and make the stages again on the new session.** The stage held rows that were applied and not committed, so a commit after it is partial. Debezium and Airbyte restart the unit of work from its checkpoint.
- **Retry each statement in elt-postgresql.** A statement inside a transaction, or after the `TEMP` state is gone, cannot run again alone. The unit is the pass.
- **Stages that are not `TEMP`, which a new session sees.** This changes ADR 0002 and the rule that a crash leaves nothing behind.
- **An option of postgres.js that stops the reconnect of a session.** postgres.js 4.2.0 has none. `sql.reserve()` is the API for a connection of one owner.
- **One reserved connection for the load and one for the pass record.** This option was selected.

## Consequences

- A lost session fails each copy of the pass with its own cause, and never with `42P01` or `3F000`.
- After a lost session, the close of the load at dispose fails too. elt records that error only on the copies that did not end. The next load of the same owner closes the load (`openLoad`).
- After a lost session, `finish` and `fail` fail, and elt gives the pass as failed with that `system` error (elt ADR 0042). The attempt stays `running` until the next attempt of its connection, which records it as `failed` because no session holds its lock. This replaces the consequence of ADR 0009 that the outcome of such a pass replaces its `failed` record: no outcome is recorded on a new session.
- ADR 0013 and the comments that say the load's `max: 1` connection mean the reserved connection.
- The source still reads after the session is lost, until the next statement of the load fails. To stop the read at once, the load must signal elt core. That is a change of the core API, and is not part of this decision.
- A watch retries the streams that failed in one pass at one jittered time (elt ADR 0042, since elt 4e29c06e). After a lost session, the streams of the pass thus load again in one pass.

## Confirmation

`src/lost-session.test.ts`: `pg_terminate_backend` ends the load's backend during a read, and each copy fails `system` with `57P01` or `CONNECTION_CLOSED`, and the next run loads every stream. It ends the backend of the pass record during a read, and the run rejects with `57P01` or `CONNECTION_CLOSED` as `system`, and the next run records that attempt as `failed`. Under a watch, the pass with the lost session fails in the same way, and the later passes load every stream. With the session in place of the reserved connection, the load fails with `42P01` and `3F000`, and the run with the lost record resolves.

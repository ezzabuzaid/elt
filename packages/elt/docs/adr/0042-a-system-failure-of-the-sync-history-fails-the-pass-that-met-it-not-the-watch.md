# A system failure of the sync history fails the pass that met it, not the watch

Status: Accepted 2026-12-09 (backlog #7647, context-compiler #7613).

Superseded in part on 2026-12-27 (#10113) by the update of that day in [ADR 0043](./0043-a-transient-failure-is-retried-by-run-and-by-a-watch-and-a-system-failure-fails-at-once.md), for two values of decision 5: the delay is at most 5 minutes, not 30, and in a watch the limit of 5 in a row holds only for `system` failures.

Updated 2026-12-18 (#7560): the upkeep that this decision names beside the change signals is gone. The Notes source no longer launches Notes, so no source kept an upkeep, and ADR 0021 is superseded; the rule for a failed change signal is unchanged.

Updated 2026-12-09 (#7647 hardening 1): the jitter of decision 5 is drawn once for each failed pass of a connection, not once for each stream. The streams that failed in one pass, with the same count of failures in a row, share one retry time, so they load again in one pass with one load and one record of the history. Streams that failed in different passes keep their own retry times. With one draw for each stream, the streams of one pass retried at different random times, and one retry became up to one pass for each stream. Jitter spreads the clients that failed together, here the connections that share a warehouse; the streams of one pass are one unit of work, as an Airbyte attempt retries its streams as a whole. Red before the change: elt's test "streams whose copies failed for a system reason in one pass share one retry" retried only one of its two streams, and elt-postgresql's lost-session watch test healed only alpha in the next pass.

Updated 2026-12-09 by [ADR 0043](./0043-a-transient-failure-is-retried-by-run-and-by-a-watch-and-a-system-failure-fails-at-once.md) (#3187): a connection error of the history, such as `CONNECT_TIMEOUT`, is now of the type `transient`, not `system`. A watch handles a `transient` failure of the history as this ADR handles a `system` one, and `run()` now tries a pass again whose history failed for a transient reason, so decision 4 no longer holds.

Updated 2026-12-09 by [elt-postgresql ADR 0016](../../../destinations/postgresql/docs/adr/0016-a-pass-holds-one-reserved-connection-so-a-lost-session-fails-the-pass.md) (fix 2 of #7647): the consequence that a lost session of a load still makes the other copies of its pass fail with 42P01 no longer holds. The load holds a reserved connection that postgres.js does not replace, so after a lost session each copy of the pass fails with 57P01 or `CONNECTION_CLOSED`, never with 42P01. ADR 0043 gives both errors the type `transient`.

Decision-makers: Ezz approved hardening 1 of #7647, gave the missing table of a history the type `config`, and chose equal jitter for the retries. The session that built it chose the outcome of each failure point from the evidence below.

Before this decision, `Pipeline.watch` took each error of the sync history as an error that no reader would see. Such an error stopped every connection, and the watch rejected with it (ADR 0011, ADR 0031). Two calls of the history open a new database session each time: `begin`, at the start of each pass, and `checked`, at each check that finds a stream unchanged.

On 2026-12-07 at 23:58, the link from the MacBook to devbox dropped for about a minute. A `psql` from the same Mac also timed out at 23:58. The Context Compiler sync watch then logged `error: write CONNECT_TIMEOUT devbox.tailf1764a.ts.net:5432` and exited. launchd restarted it three times, and each start failed until the link came back (context-compiler #7613). One transient fault stopped the pass of every connector, and each first load started again.

The probes of the research report `dropped-connection-failure-path.md` (2026-12-09) reproduced it on a local Postgres behind a TCP proxy that went dark after the first pass:

- `a-watch-blackhole.ts`: a stream that changed during the outage. The watch rejected after 4 s with `CONNECT_TIMEOUT` at `PostgresSyncHistory.begin` ← `Pipeline #pass` ← `#watch`.
- `c-derived.ts` with `MODE=watch`: a stream that did not change. The watch rejected with `CONNECT_TIMEOUT` at `PostgresSyncHistory.recordChecks` ← `SyncHistory.checked` ← the check loop of `#watch`.
- Controls: a reset between passes, and a stall of a connection that was already open, did not stop the watch. Only a new connection made during the outage did.

The reason of the old rule, "no reader would see that error otherwise", holds for an error that only a person can fix. It does not hold for a history that lives in the warehouse that the link cannot reach. While the link is down, no reader can read the warehouse either. Once the link is back, the next record of the history shows the outcome.

## Decision

1. **A sync history types its own errors.** `SyncHistory.failureType(error)` is abstract, as `Destination.failureType` and `FileStorage.failureType` are, because only the history knows which errors of its store mean that a person must change the setup (ADR 0029). The three histories of elt give the type that their destination gives. They also give `config` for a table or a column of the history that is not there: Postgres 42P01 and 42703, SQLite error code 1 (SQLITE_ERROR, such as "no such table"), and SQL Server errors 208 and 207. A history runs only its own statements on the tables that it declares, and it has no TEMP table that a lost session takes away. So a missing table comes back only when the host applies the declaration again, or at the next install of the SQLite history, and never by a retry. The SQL Server numbers were not probed, and no test produces them.
2. **A `system` failure of the history fails only the pass or the check that met it.** For each failure point of a watch:
   - `begin` fails: the pass read nothing and committed nothing. The watch yields the pass with the error of the history as a `system` failure of each copy. The retry of ADR 0011 then loads each copy again.
   - `finish` fails after the copies committed: each copy committed once (ADR 0038), and the watch keeps those commits. The attempt stays `running`, and the next `begin` of the connection records it as failed: elt-postgresql's `failEnded` finds that no session holds its lock. The watch yields the pass with the committed counts and the error of the history as a `system` failure of each copy, so the retry records a new outcome.
   - `checked` fails: the check is skipped. Checks are upserts, so the next check that the history records says as much.
   - The record of a failure fails, such as a failed change signal, a failed upkeep or the failure that stopped a connection: the failure waits, and the watch records it again with the delays of a retry, until the history records it. A stop of the watch drops a failure that still waits. The exception is the failure that stopped a connection: the watch then rejects with the `SuppressedError` of ADR 0011, because no reader would see that failure otherwise.
3. **A `config` failure of the history stops every connection, as before.** The watch rejects with the error of the history. When the history cannot record a failure for a `config` reason, the watch rejects with a `SuppressedError`. An `EscalatedFailure` still passes every bulkhead (ADR 0037): a pass whose `finish` failed still rejects with its escalated failure.
4. **`run()` does not change.** A pass whose history failed still rejects the run with the error of the history. A retry in `run()` is backlog #3187.
5. **Each retry waits a random time in the second half of its delay.** The delays of ADR 0011 (10 s, ×3 for each failure in a row, at most 30 minutes) become the ceilings of `Backoff` of `@zukhruf/async`, with the equal jitter of AWS: a wait from d/2 to d, so 5 to 10 s, then 15 to 30, 45 to 90 and 135 to 270 s. This replaces the exact 10 s of ADR 0011. Connectors that share one warehouse fail together when its link drops, and without jitter they would all reconnect at the same moment (a thundering herd). The limit of 5 failures in a row of a copy stays. The retries of a failure that waits for its record have no limit, because a lost record cannot be read again later.

The precedents:

- **Airbyte.** A failed attempt is tried again as a whole, from its last committed state, with new connections: at most 5 complete failures in a row, with a back-off from 10 s with base 3, capped at 1800 s. Other connections are not affected (`AirbyteWorkerRetryConfig.kt`, airbyte-platform f69abdf9).
- **Kafka Connect.** A `RetriableException` from `SinkTask.put` pauses the partitions and delivers the same batch again. Any other throwable stops only that task, not the worker. The retry delay has jitter "to prevent thundering herd", up to `errors.retry.delay.max.ms` (60000) (`ConnectorConfig.java`, `WorkerSinkTask.java`, `WorkerTask.java`, apache/kafka 8b917e40).
- **Debezium (Postgres).** An `IOException` or `SQLException` in the cause chain is a communication error, so it can be retried, unless its SQLSTATE is 28xxx (authentication) or 55000. The whole task restarts on new connections from the last committed offset, after `retriable.restart.connector.wait.ms` (10 s) (`ErrorHandler.java`, `CommonConnectorConfig.java`, debezium 58119432).
- **AWS Architecture Blog, "Exponential Backoff and Jitter".** Equal jitter keeps half of each delay and draws the other half at random. It spreads the retries of clients that failed together and never retries at once.

The majority rule: a transient connection error fails the unit of work that met it. That unit starts again on new connections from its last committed position, after a back-off. The supervising process keeps running, and only an authentication or setup error stops a unit for good. Here the unit is the pass, because a pass reads again from its committed checkpoint.

ADR 0011 and ADR 0031 said that "an error that the sync history could not record stops every connection". This ADR narrows that rule to the `config` failures of the history.

## Considered Options

- **Keep the rule: any error of the history stops the watch.** One transient fault then stops every connector, as on 2026-12-07, and a host that restarts the watch fails again at its start until the link is back.
- **The host restarts the watch of one connector.** This works around elt in the host. Every pass of every connector would still fail at the same `begin`.
- **A retry of each statement inside the history.** A statement in a transaction cannot be replayed alone, and the attempt lock is a lock of the session. The unit has to be the pass.
- **Every error of the history is `system`, also a missing table.** A watch would then try a pass again without end on a table that only the host can bring back. Three tests of elt-sqlite (a dropped history table stops the watch) show that this is a setup error.
- **Full jitter (0 to d).** A retry could come at once after the failure. Equal jitter keeps at least half of Airbyte's delay.

## Consequences

- A link that drops for a minute no longer stops a watch. The passes that start during the outage are yielded with a `system` failure of the history, and they load again on the retries.
- A host sees each pass that its history could not record, with the error, as it sees a failed copy. A pass whose `finish` failed shows committed counts and a failure.
- The history shows a gap while it cannot be reached: the pass that met the outage has no record, or stays `running` until the next `begin`.
- A failure that waits for its record holds back what waits on it: the checks of its connection for a failed change signal, and the next run of an upkeep.
- A retry comes 5 to 10 s after the first failure, not after exactly 10 s. elt-sqlite's test of the first retry asserts at least 5 s.
- `run()` still rejects on a history error (#3187), and a lost session of a load still makes the other copies of its pass fail with 42P01 (hardening 2 of #7647).

## Confirmation

The tests are black-box, against real Postgres 18 through the elt-postgresql test harness, with a real `Pipeline` and a test-local source whose change signal the test moves. The pipeline reaches Postgres through a `Proxy` of `@zukhruf/chaos`, with `connect_timeout=1`.

- `packages/destinations/postgresql/src/history-outage.test.ts`:
  - "under a watch, a pass whose sync history cannot be reached fails alone as a system failure, and its retry loads the change once the link is back". After the first pass, a `Timeout` toxic of 0 drops each byte to the server, and the stream changes. Red on the old code: the watch rejected with `write CONNECT_TIMEOUT` at `PostgresSyncHistory.begin` ← `#pass` ← `#watch`. Green: the watch yields the pass with count 0 and one `system` failure (`CONNECT_TIMEOUT`). After the toxic is removed, the retry loads both rows.
  - "under a watch, a check whose sync history cannot be reached is skipped, …". The stream is unchanged, so the next check is the first that the history records. A test-local toxic drops the bytes and tells when the client gave up on the connection. Red on the old code: the watch rejected with `CONNECT_TIMEOUT` at `recordChecks` ← `SyncHistory.checked`. Green: the watch goes on and loads the next change.
  - "under a watch, a sync history whose role may no longer record a pass stops the watch with its own error". The history runs as its own role, and its INSERT on `sync_attempts` is revoked after the first pass. The watch rejects with SQLSTATE 42501. Green before and after: it guards rule 3.
  - "the Postgres sync history calls a store without its declaration or without a table of it config, and a server it cannot reach system". The test uses real errors: a `SchemaDriftError` from `install` on an empty database, a 42P01 from `begin` after `sync_attempts` was dropped, and `CONNECT_TIMEOUT` through the dark proxy.
- The old code was run as it was, before the change, for the red runs above.
- Mutations, in memory with `mutate.mjs` of coding:write-test, on the built `dist/core/pipeline.js` and on `postgres-sync-history.ts`. Each one was CAUGHT: any history error of a pass rejects the watch (the old rule); any history error of a check rejects the watch; the history failure of a pass typed `config` (no retry); a config failure of the history that no longer stops the watch; no `failureType` on the Postgres history; a missing table typed `system`.
- The watch tests of elt (`index.test.ts`, 107 tests) and the elt-sqlite tests where the history cannot record a failure, a pass or a check pass unchanged. The missing-table rule of decision 1 keeps them `config`.

Sources: backlog #7647, context-compiler #7613, #3187; the research report `dropped-connection-failure-path.md` (2026-12-09) and its probes `a-watch-blackhole.ts` and `c-derived.ts`; ADRs 0011, 0029, 0031, 0037 and 0038.

# A stopped pass ends within 8 seconds over any link

Status: Accepted 2026-12-27 (Context Compiler backlog #9491). Extended 2026-12-28 to the install and the checks of the sync history and to the close of the file storage (backlog #11704).

Decision-makers: the task of backlog #9491 asks that a stop ends a pass within 10 seconds, also in the middle of a large file and over a silent link. The session that built it chose the limit below from measurements.

The background sync of the Context Compiler gets a SIGTERM and has 30 s before macOS kills its process. A pass that saved an attachment of 183 MB did not end in them. A pass of 32 streams, stopped over a proxy in front of a `postgres:18`, showed what it waited for:

- The save of the file did not hear the stop, so it sent the rest of the file: 107 s for 24 MiB at 0.5 MB/s.
- The `TEMP` stages of the open streams went one after the other, one round trip each: 17 s at a round trip of 0.4 s.
- On a link that went silent, the drops and then the record of the end each waited 120 s for the statement limit ([ADR 0019](./0019-a-statement-ends-within-a-time-limit-so-a-silent-network-path-fails-the-pass.md)).

## Decision

1. **Each statement of the file storage stops with the signal of its operation.** `save` and `retain` of a `FileStorage` take the signal of the pass, as [ADR 0050 of elt](../../../../elt/docs/adr/0050-a-destination-stops-its-statements-when-the-signal-of-the-pass-aborts.md) gives it to a load. Each statement of the storage commits on its own, and a stopped save leaves only pending chunks, which no reader sees and which the next reconcile removes.
2. **The session of the file storage waits 1 s for the answer to a cancel, not 5 s** (`cancel_timeout` of postgres.js). The server cannot answer before it has all of a chunk, which a slow link still holds. Nothing needs the answer. The next statement connects again.
3. **The stages of the open streams are dropped together**, with no wait for each answer.
4. **Each session of a pass or of a refresh ends within 8 s after its signal aborted** (`OwnedSession` of `postgres-session.ts`), whatever it still sends: the cancel, the ROLLBACK, the drops, the close of the load, the record of the end and the close of the connection. The session of the load and the session of the sync history count from the same abort, so the 8 s hold for both together. Then the session destroys its connection. `SyncHistory.begin` takes the signal of the pass and the clock of the pipeline for this. So do `install`, which runs before the first pass of a run or a watch, and the record of a check of a watch, which the watch leaves behind 1 s after its stop.
5. **A file storage that closes while it connects closes that connection** and does not wait for it. A stop ends the wait of the operation that needed the connection, not the connect, which the operations share.
6. **A statement of the file storage that was canceled while its own signal did not abort runs again, one time.** The operations of the storage share one session and send their statements with no wait for each answer. Postgres cancels what a session runs when the cancel comes, so the cancel of a statement that just ended hits the one behind it, which can be of another pass. A canceled statement changed nothing. A server that cancels a statement for its own reason, such as its `statement_timeout`, does so again, and the statement then fails.

Why 8 s: a host that must stop within 10 s then does, with 2 s for its own work. The end of a pass that was stopped at a round trip of 0.4 s is recorded in that time: the pass of 32 streams took 4.9 s with no file on its way, 6.1 s in the middle of a file of 175 MiB at 0.6 MB/s, and 7.3 s in one of 24 MiB at 0.33 MB/s. At a round trip of 0.8 s the limit cut the record.

## Considered Options

- **Leave the drops out after an abort**, since the end of a session drops its `TEMP` tables. A probe against `postgres:18` refused it: the end of a session with the stages of 500 streams dropped them all, but with those of 4,000 streams it failed with `out of shared memory` and left 8,000 tables ([ADR 0002](./0002-no-transaction-stays-open-between-commits.md)).
- **Close each connection at the abort**, as pgx does by default. The end of the pass is then never recorded, and a backend that waits for a lock keeps it (ADR 0050 of elt).
- **A lower statement limit after the abort.** The statements of a pass after its stop run one after the other, so their limits add up.
- **One limit that the pipeline counts.** The pipeline cannot close the sessions of a destination, so it would leave them behind, and they would hold the process for up to 125 s.
- **One statement of the file storage at a time**, as elt-sqlserver sends them, in place of decision 6. A cancel then never has another statement behind it. A load saves its files one after the other, so 200 small files over a round trip of 0.1 s took the same time (29.7 s, and 30.0 s with the statements sent together). But 200 saves at the same time took 21.5 s in place of 0.3 s, and 200 reads, 14 side by side as `DocumentText` makes them on a machine of 14 cores, took 42.5 s in place of 3.5 s.
- **One limit for each session, from the same abort.** This option was selected. It also covers the refresh of a view and of a computed dataset.

## Consequences

- When the limit cuts the record of the end, the attempt stays `running` until Postgres sees that its session ended. The next pass of the connection then records it as `failed`, as after a kill ([ADR 0009](./0009-a-running-attempt-holds-a-lock-of-its-session.md)). The status `cancelled`, the counts of the attempt and the answer of the source on its upstreams are lost. The committed rows and their checkpoints stay.
- The limit does not know why a pass has not ended. A source that needs more than 8 s to end after the stop has the same result over a healthy link: the attempt stays `running`, and the next pass records it as `failed`, not as `cancelled`.
- A run that was stopped while its sync history installs rejects with the reason of the stop, and a watch ends. No attempt had begun, so the history shows none.
- When it cuts the close of the load, the load stays open in the numbering until the next load of the connection closes it.
- A stop that comes while a slow server still runs the ROLLBACK or the drops cuts them after 8 s. Postgres then finishes them when it sees the connection end.
- A cancel of a statement of the file storage that gets no answer within 1 s closes the connection that the operations of the storage share, so a save of another pass that runs on it fails as `transient` and is tried again.
- The server can commit a chunk that the link still held after the next pass removed the rest of the stopped file. The reconcile lists each name of its scope, also one with no first chunk, so the pass after that removes it.
- SQL Server: the save and the retain of its file storage stop with the signal, but the statements of a load do not (backlog #9468), and its sessions have no limit after the abort. The close of its file storage stops the check of the table, but waits for a login that still runs. Its stages are tables of `_warehouse`, not `TEMP` tables, so nothing but the drop removes them before the next load after the retention. SQLite runs each statement on the thread of the pipeline, so a save stops between two chunks, and nothing can go silent.

## Confirmation

`src/stopped-pass.test.ts`, in a real `Pipeline` and Postgres behind a proxy:

- A run stopped in a file of 40 MiB over 4 MB/s with a round trip of 0.4 s ends in time as `cancelled`. A reader sees the file of the run before it, and the next run stores all of the new one.
- The same run over a link that goes silent ends in time. The next run records the stopped attempt as `failed` and stores all of the file.
- A run stopped with 100 open streams over a round trip of 0.2 s ends in time as `cancelled` and leaves no stage.
- A run stopped while a computed dataset runs its rule over a link that goes silent ends in time. A stopped run starts no other refresh.
- A run stopped while its file storage connects over a link that goes silent ends in time, with the close of the storage.
- A run and a watch that start over a link that is silent end in time after their stop, and record no attempt.
- A watch stopped while its history records a check over a link that goes silent leaves no session of the history behind.
- A run whose link is reset in the middle of a file, and a run that shares its storage with a stopped one, fail that attempt as `transient`, and the next attempt stores the file.
- A save that the cancel of another save hits stores its file.
- A run removes a pending chunk with no first chunk.

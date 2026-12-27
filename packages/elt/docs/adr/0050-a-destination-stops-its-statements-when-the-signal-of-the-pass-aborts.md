# A destination stops its statements when the signal of the pass aborts

Superseded in part on 2026-12-27 (Context Compiler backlog #9491) for what runs after the abort. The save and the retain of a file storage now take the signal of the pass too, and stop on it. `SyncHistory.begin` takes the signal and the clock of the pipeline: the signal still stops no statement of the history, but the Postgres destination and its history give what runs after the abort 8 s together ([elt-postgresql ADR 0022](../../../destinations/postgresql/docs/adr/0022-a-stopped-pass-ends-within-eight-seconds-over-any-link.md)). The decision stays as it is.

Status: Accepted 2026-12-21 (Context Compiler backlog #9405).

Decision-makers: Ezz approved on 2026-12-21 to "reproduce a write that outlives the sleep abort, then make elt's Postgres statements cancel on the pass signal". The session that built it chose the shape below from Go's database/sql.

On 2026-12-19 the background watch of the Context Compiler aborted its passes because the Mac was about to sleep. The pass of Activity stopped in 2 s. The pass of WhatsApp did not stop: the 28 s acknowledgement of the power helper timed out twice, and the pass ended about 9 minutes later. `Destination.load({ clock, connection })` took no signal, so no statement of a destination could stop on the abort of the pass. The pipeline checked the signal only between the messages of the source and before a commit. A statement that was already running, such as a commit that waits for a lock, ran to its end. The statement time limit of elt-postgresql (its ADR 0019) uses timers, and timers do not run while the Mac sleeps.

Go's database/sql has the same problem and answer. `QueryContext` and `ExecContext` take a `context.Context`. When the context is done, the driver cancels the statement that runs, `BeginTx` rolls the transaction back, and the call returns `ctx.Err()` in place of the error of the driver.

## Decision

1. **`Destination.load` takes the signal of the pass.** `load({ clock, connection, signal })` is required, with no default. The pipeline gives the signal of the read, which aborts when the run or the watch stops the pass, or when an escalated failure stops the read (ADR 0037).
2. **A destination stops each statement of the load on that signal.** Once the signal aborts, the statement that runs stops, its transaction rolls back, and no other statement of the pass starts. elt-postgresql gives the signal to each statement of the load with postgres.js `.signal(signal)`, and to each call of its checkpoint stores through the `signal` option of `@zukhruf/sql`. A statement of SQLite runs on the thread of the pipeline and blocks it, so the signal cannot abort while it runs, and the SQLite destination has nothing to stop.
3. **A call that fails after the abort rejects with the reason.** The pipeline gives the reason of the signal in place of the error of a call of the load or of a stage that fails once the signal aborted, as database/sql gives `ctx.Err()`. The copy is then recorded as cancelled, not as failed, with the same outcome as a pass that the signal stopped between two messages. A call of the checkpoints of the load that rejects with the reason also counts as the abort.
4. **What ends the pass runs after the abort.** The dispose of a stage and of the load does not take the signal, and a failure in it stays its own failure. In elt-postgresql the ROLLBACK of a stopped commit, the release of the gate of the commit numbers, the drop of the `TEMP` stages of a stream (elt-postgresql ADR 0002) and the close of the load run on the connection of the load without the signal. Thus the session holds no transaction, no gate and no open load. The sync history records the stopped pass on a session of its own, which the signal of the pass does not reach.

## Considered Options

- **Close the connection on the abort.** A backend that waits for a lock does not see that its client is gone, so it keeps waiting and keeps its locks, unless the server sets `client_connection_check_interval`.
- **Cancel the backend from a second session with `pg_cancel_backend`.** The cancel can arrive after the statement ended and stop the next one, such as the ROLLBACK or the close of the load. postgres.js cancels only the statement that it knows runs.
- **Give the signal to the tagged templates of postgres.js too.** A tagged template that is a fragment of another statement never runs and never settles, so the listener that `.signal()` adds to it would stay until the end of the pass. The statements of a load are `sql.unsafe` only, and the type of the load has no tagged template.
- **An optional signal.** A destination that leaves it out keeps the problem, and nothing tells the host.

## Consequences

- A pass whose commit waits for a lock that another session holds stops at once when its signal aborts, while the lock is still held. It rejects with the reason, the sync history records it as `cancelled`, and the rows and the checkpoint of the stopped commit roll back.
- The statement time limit of elt-postgresql (its ADR 0019) stays. It ends a statement whose network path went silent, which no signal of a host may stop.
- The SQL Server destination takes the signal, but its statements do not stop on it yet (backlog #9468).
- A refresh of a computed dataset of elt-postgresql is not a pass, but its statements stop on the signal of the refresh in the same way (backlog #9469): its load takes that signal, its ROLLBACK and the close of its load run after the abort, and its status writes stop with it, so a stopped refresh records no status (ADR 0025).
- A refresh of a view of elt-postgresql stops on the signal of the refresh too (backlog #9486). Each statement of its publication is an `sql.unsafe` on `Stopping`, the wrapper that gives a load's statements their signal. Its status writes stop with it, and the ROLLBACK of its transaction and the end of its session run after the abort.

## Confirmation

- `packages/destinations/postgresql/src/checkpoints.test.ts`, in a real `Pipeline` and Postgres: a run stopped while its commit waits for a lock on the table settles while the lock is still held. It rejects with the reason, the sync history records the attempt as cancelled, and the note and the checkpoint of the commit roll back. Without the signal on the statements of the load, the run does not settle until the lock goes.
- In the same file: a run stopped while the claim of its checkpoint waits for a lock rejects with the reason, and the sync history records the attempt as cancelled, not failed. The claim and the prepare of a copy come before the read, so their failure is recorded apart from the failures of the read, and each records the abort as a cancel too.
- `packages/elt/src/index.test.ts`: the pipeline looks at the signal before it claims and before it prepares each copy (backlog #11503), so a destination that does not stop its statements starts none for the next copy either. A run stopped while it opens its load claims no copy, and one stopped while it prepares its first copy prepares no other. Before that, the stop of a pass with 19 copies into SQL Server waited until all were prepared, up to 10.8 s.
- `packages/destinations/postgresql/src/computed-dataset.test.ts`, in a real `Pipeline` and Postgres: a refresh stopped while its statement waits for a lock on the table of the dataset settles while the lock is still held. Its transaction rolls back, its load closes, and `marts.derived_status` keeps what the refresh before it left. A refresh stopped while it reads a slow view settles before the read ends.
- `packages/destinations/postgresql/src/view.test.ts`, in a real `Pipeline` and Postgres: a refresh of a view stopped while it waits for a lock on a table that the view reads settles while the lock is still held. The view keeps its oid and definition, `marts.derived_status` keeps what the refresh before it left, and no session of the refresh stays in a transaction.
- In the same file: a refresh of a view stopped while it waits for the advisory lock of the DDL of `marts`, which another session holds, settles while the lock is still held and leaves the view and `marts.derived_status` as they were.

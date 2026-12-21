# A statement ends within a time limit, so a silent network path fails the pass

Superseded in part on 2026-12-21 (#9414) for the two copies of the bound. A third cursor read, the stored outputs that a computed refresh compares (`#prepare` of `computed-dataset.ts`), made the Rule of Three extract it: each of the three reads now takes its rows from `boundedCursor` (`postgres-cursor.ts`), which bounds each fetch by the statement limit of the URL on the clock of the pipeline and joins the signal of the read's owner. The decision stays as it is.

Status: Accepted 2026-12-19 (backlog #7605).

Decision-makers: Ezz, who decided on 2026-12-18 to measure the longest statement and then ship a time limit on `PostgresSession`, with `QUERY_TIMEOUT` as `transient`; the elt-postgresql implementer session of 2026-12-19 on the bound of the cursors.

On 2026-12-07 the MacBook left the LAN of devbox in the middle of an import, and Tailscale moved the link to a public path. The importer then waited for 30 minutes and more at 0.5% CPU. Its server sessions were `idle`, and their last statements (an `INSERT` into a stage, an `UPDATE` of `_warehouse._elt_files`) were 116 s old and more. Each side waited for the other, and no timer ended the pass. A probe at elt cde9cf43 (postgres.js 4.3.0) found the same: behind a proxy that drops each byte from the middle of a statement, a statement on a reserved connection with the options of `PostgresSession`, and a full `Pipeline.run`, still waited after 150 s. No layer had a timer: `PostgresSession` set no `query_timeout`, and no statement passed a signal. @zukhruf/sql ADR 0008 leaves the bound to the caller, and elt-postgresql is that caller.

## Decision

1. **Every client of `PostgresSession` has `query_timeout: 120`** (seconds). postgres.js then cancels a statement that has no answer after 120 s as the client counts them, and, when the cancel gets no answer within `cancel_timeout` (5 s), destroys the connection. The statement fails with `QUERY_TIMEOUT`. One class builds every client of the destination, so the limit covers each statement of the load, the checkpoints, the sync history, the views and the computed datasets, `BEGIN`, `COMMIT` and `ROLLBACK` included. On a reserved connection (ADR 0016), the next statement then fails with `CONNECTION_DESTROYED`, and no statement runs on a new session.
2. **`QUERY_TIMEOUT` is `transient`** (`postgres-failure-type.ts`), beside the codes of a lost connection. A statement whose path went silent succeeds on a new connection, so `run()` and a watch retry the pass ([elt ADR 0043](../../../../elt/docs/adr/0043-a-transient-failure-is-retried-by-run-and-by-a-watch-and-a-system-failure-fails-at-once.md)).
3. **Each fetch of a cursor has the same limit.** postgres.js does not count `query_timeout` for a cursor (`pool.js:78`, `!q.cursorFn`). The two cursor reads, the values of a field of stored files (`postgres-writer.ts`) and the inputs of a computed dataset (`computed-dataset.ts`), each give the query an `AbortSignal` (`.signal()`), and abort it from a timer on the clock of the pipeline when one fetch takes longer than the limit. postgres.js then sends a cancel, as for `query_timeout`. The time between two fetches, while the caller takes the rows, does not count. On a silent path the cancel gets no answer, and the fetch fails with `CONNECTION_DESTROYED` (cause `CANCEL_UNANSWERED`), which is `transient` already. The two reads are two copies of one bound, by the Rule of Three, and each names the other.
4. **A URL that names `query_timeout` keeps its own value**, as postgres.js reads it (`?query_timeout=2`). The destination adds no option of its own: no host knows a better value. The tests use the URL to reach the limit in 2 s.

Why 120 s: the longest statement of a full Calendar read was 1.4 s on the clock of the client (a page of the checkpoint scan, on a link of 100 ms and 4 MB/s, like the tailnet between the MacBook and devbox). The longest insert of a load from scratch on that link was 335 ms, and the longest statement on the clock of the server on a direct link was 439 ms. On devbox, a read of `pg_stat_activity` every 10 s for 2 hours of normal watching found no statement that had run longer than 5 s (two of the reads could not connect). The measurements are recorded on backlog #7605. Three times 1.4 s rounds up to 60 s. But the writer sends a batch of up to 16 MiB (`batchBytes`), which takes about 56 s at 0.3 MB/s, and a statement that always runs out of time is retried forever. 120 s leaves that batch room on a slow link.

Precedents: libpq, pgjdbc, node-postgres and postgres.js have a bound and leave it off by default, so the caller sets it. Npgsql has a `Command Timeout` of 30 s by default. pgx bounds each call with the context that the caller passes.

## Considered Options

- **TCP keepalive.** postgres.js sets `keep_alive` 60 s, and macOS probes 8 times at 75 s, so the kernel would end a dead link in about 11 minutes. The hang of 2026-12-07 ran for 30 minutes and more, so the TCP link was alive, and only a timer of the application ends that case. Its timers are not elt's either.
- **`tcp_user_timeout`**, as libpq offers. Node.js has no `TCP_USER_TIMEOUT` socket option, and macOS has none.
- **`statement_timeout` of the server.** The server's cancel cannot reach a client on a silent path (postgres.js README).
- **A signal for each statement** (`AbortSignal.timeout`), as pgx passes a context for each call. It must be passed to each raw `sql.unsafe` of the writer, the load, the history and the views, and its bound is the same. postgres.js has the timer already; only its cursors need the signal.
- **A limit in @zukhruf/sql or in elt core.** @zukhruf/sql ADR 0008 refuses a hidden limit, and elt core has no notion of a statement; a deadline of a pass would also end long, correct passes.
- **`query_timeout` on `PostgresSession`, with each fetch of a cursor bounded by a signal.** This option was selected.

## Consequences

- A pass whose path goes silent fails within the limit plus `cancel_timeout`, about 125 s, for each session on that path. A copy can record more than one failure, one `QUERY_TIMEOUT` for each of its statements that met the path, such as its commit and the close of its stage.
- `QUERY_TIMEOUT` does not tell a silent path from a server that answers but takes longer than 120 s. Both are retried. A statement that always takes longer, such as a batch too large for the link, fails each pass until the link is faster.
- A fetch of a cursor that a live server cancels fails with `57014`, which stays `system`: `57014` is also a `statement_timeout` or a `pg_cancel_backend`.
- The source still reads while a statement waits, until the limit ends it (ADR 0016).

## Confirmation

`src/silent-link.test.ts`, with a proxy in front of the test server that drops each byte from the client, and a URL with `query_timeout=2`:

- Under a watch, the link goes silent in the middle of the read of a pass. The pass fails within 15 s, each failure of its copy is `transient` with `QUERY_TIMEOUT`, the history records the attempt as `failed` and `transient`, and the next pass over the restored link loads the change. Before this decision the failures were `system`.
- A run whose computed dataset reads 1001 inputs: the link goes silent while the rule reads the rows of the first fetch, so the second fetch meets it. The dataset fails as `transient`, and the run tries it again once the link is back and resolves with every row. Before this decision the fetch waited until the test timed out.

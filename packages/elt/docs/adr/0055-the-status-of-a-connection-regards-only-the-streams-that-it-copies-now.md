# The status of a connection regards only the streams that it copies now

Status: Accepted 2026-12-24 (backlog #10020).

Decision-makers: the implementer of #10020, from the evidence.

`stream_status` gave the newest attempt of each stream that the history ever recorded for a connection, and `current_as_of` of `sync_status` is the oldest of them. When a host removed a copy from a connection, the row of its stream stayed, and its `current_as_of` stopped. Thus the connection looked old for ever, though each copy that it still made was current.

## Decision

`SyncHistory.install(connections, at)` records the streams that each given connection copies now, in place of those that it copied before. `stream_status`, and the `current_as_of` of `sync_status`, regard only the recorded streams.

- **The record.** The histories of elt-sqlite, elt-parquet, elt-postgresql and elt-sqlserver keep one row for each connection, with the list of its streams. One write replaces the list, so two installs at the same time leave the list of one of them, never a mix.
- **A connection that is not given.** It keeps its row, because another pipeline can load the same store.
- **The history.** `sync_attempts` and `extraction_coverage` keep each attempt of a stream that left.
- **A new stream.** `current_as_of` of the connection is NULL from the install until the new stream loaded once.

## Considered Options

- **The streams of the newest attempt.** A watch pass declares only the streams that changed, so the other streams leave the status.
- **Delete the coverage of a stream that left.** The history then loses what a pass loaded.
- **One row for each stream of a connection.** An install must then delete rows. This needs a lock, or two installs mix their streams, and it needs the `DELETE` privilege, which a history role did not need before.
- **One row for each connection.** This option was selected.

## Consequences

- A host applies the warehouse declaration again. Until then, `install()` and each load throw `SchemaDriftError`.
- After that apply, `stream_status` is empty, and `current_as_of` is NULL, until the next install.

## Confirmation

`src/pass-status.test.ts` of elt-postgresql and elt-sqlserver, `src/stream-status.test.ts` of elt-sqlite and `src/sync-history.test.ts` of elt-parquet: a connection runs with two copies, then with one; in the three SQL destinations another connection runs after it. Each test failed before the change, because the removed stream was still in the status.

A probe ran 40 installs at the same time on Postgres and on SQL Server, of two pipelines with the same four connections in the opposite order and with different copies. No install failed, and each connection had the streams of one pipeline.

Measured with 10,000 attempts of 20 connections with 5 streams each, on a busy machine, before and after the change: `stream_status` took 1,108 ms and 1,094 ms on Postgres, and 929 ms and 1,029 ms on SQL Server. On SQL Server, a join of the recorded streams before the newest attempt is picked took 3,551 ms, so the view joins them after it.

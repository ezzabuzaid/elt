# The state of the folder is a SQLite file beside the tables

Status: Accepted 2026-12-22 (backlog #9651).

Amended on 2026-12-23 (#9715): the passes that run are a `PresenceGroup` of `@zukhruf/fs`, which holds the `Presence` of each pass in `_elt/passes/<pass>.presence`. The rules below did not change.

Decision-makers: the elt session of #9651.

The checkpoint store of `@zukhruf/checkpoint` needs a database, and a folder has none. A pipeline also needs a sync history whose type fits the tables of its destination.

## Decision

The destination keeps `_elt/state.sqlite` in the lake folder. It holds the checkpoints, the pending files, the writer of each table, and the passes that `ParquetSyncHistory` records. Readers of the tables never need it. A person who wants to know whether a load failed reads the views of the sync history there, which have the names and columns that elt gives every destination (`syncHistoryRelations`). Whoever copies the lake folder also copies its state, so another machine can resume.

The package makes the tables and views of the state itself, so a host of a lake folder applies no declaration, as a host of elt-sqlite does. `ParquetSyncHistory` has no option for a sole writer either. Each pass holds a `Presence` of `@zukhruf/fs` in `_elt/passes`, and the next start of a run, a watch or a pass of the same connection records as failed each pass whose presence has ended. elt-sqlserver does the same with a session lock.

## Considered Options

- **JSON files, as dlt writes.** They have no transaction, which ADR 0002 needs.
- **A database that the host gives.** The host then keeps two things together that are wrong apart.

- **The sync history as Parquet files too.** One tool could then read the data and the history, but DuckDB already reads the SQLite views, and each pass would add files that need the crash handling of ADR 0002. dlt also keeps its load records beside the tables, in a format of their own (`_dlt_loads/*.jsonl`).

## Consequences

- A table cannot be named `_elt`.

- The lake folder must be on a local disk, since SQLite does not lock safely on a network share.
- A load waits up to 30 seconds for a state file that another process keeps locked. After that it fails as `transient`, and elt tries it again.
- An object store needs another home for the state. That is a decision for the version that adds one.

## Confirmation

2026-12-22, on a file that elt-sqlite wrote with one complete and one failed pass: DuckDB 2.0.1 read `sync_status` through `sqlite_query`. A plain `SELECT` read `sync_attempts` and `stream_status`, and failed on `sync_status` and `extraction_coverage`.

2026-12-23, with the state file locked by another process: a load waited out a lock of 20 seconds. A lock of 40 seconds made a load that had not begun fail after 30.0 seconds. A load in the middle recorded a `transient` failure, ran again by itself and succeeded. Each row was there once, for an append and an overwrite.

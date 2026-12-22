# The state of the folder is a SQLite file beside the tables

Status: Accepted 2026-12-22 (backlog #9651).

Decision-makers: the elt session of #9651.

The checkpoint store of `@zukhruf/checkpoint` needs a database, and a folder has none. A pipeline also needs a sync history whose type fits the tables of its destination.

## Decision

The destination keeps `_elt/state.sqlite` in the lake folder. It holds the checkpoints, the pending files, the writer of each table, and the passes that `ParquetSyncHistory` records. Readers of the tables never need it. A person who wants to know whether a load failed reads the views of the sync history there, which have the names and columns that elt gives every destination (`syncHistoryRelations`). Whoever copies the lake folder also copies its state, so another machine can resume.

## Considered Options

- **JSON files, as dlt writes.** They have no transaction, which ADR 0002 needs.
- **A database that the host gives.** The host then keeps two things together that are wrong apart.

## Consequences

- The lake folder must be on a local disk, since SQLite does not lock safely on a network share.
- An object store needs another home for the state. That is a decision for the version that adds one.

# No transaction stays open between commits

Superseded in part on 2026-12-25 (#2437) for what `prepare` changes. The decision stands: no transaction stays open between commits. Since 1028babda (2026-10-08), `prepare` also evolves a stored table that does not fit the stream, in its own transaction, which commits before the read of the source ([ADR 0006 of elt](../../../../elt/docs/adr/0006-a-stream-whose-fields-change-keeps-its-rows-and-its-checkpoint.md)). This is so only for an `append` or `append_dedup` copy with no open reload. When such a run then fails before its first commit, it leaves no new row, but the evolved table and its reader view stay ([test](../../src/kept-columns.test.ts)). After a change of a column's type, each stored row with a value in that column also has a new `committed_in`. When the stored rows refuse the change, the evolve rolls back and the table stays as it was. An overwrite never evolves: it loads a table that does not fit again into a hidden table, so a failed run leaves the old table whole. A stream with no table yet has nothing to evolve, so there a run that fails before its first commit leaves nothing. `prepare` also drops the hidden table of an earlier reload when that table no longer fits the stream.

elt was made ready for a SQL Server source, whose streams are the tables of a database. With a transaction open across the read, a run of 4,000 tables failed: 3,010 of them failed with "out of shared memory".

Thus, as in the `destination-postgres` of Airbyte, no transaction stays open between commits. `prepare` only refuses and stages in `TEMP` tables. Each commit is one transaction. The first commit of a stream also makes the table, the comments, the index, the reader view and the writer.

## Considered Options

- **One transaction for the read of a stream.** Locks grow with the number of tables, and readers and vacuum wait.
- **One short transaction for each commit.** This option was selected.

## Consequences

- A run of 4,000 tables loads, and a failed run leaves nothing of a stream that did not commit.
- The read of the source holds no locks on the targets.

Sources: elt 92dff2fd.

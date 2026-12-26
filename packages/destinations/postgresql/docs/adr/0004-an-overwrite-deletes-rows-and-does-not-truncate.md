# An overwrite deletes rows and does not truncate

Superseded in part on 2026-12-26 (#10386) for "an overwrite empties its table". When the table fits the stream, the commit of an overwrite changes only the rows that differ: it deletes each stored row that no record matches, adds each record that no row matches, and keeps the other rows as they are. When the table does not fit, the stream loads into a hidden table, which then replaces the old table ([source](../../src/postgres-writer.ts)). The choice of `DELETE` over `TRUNCATE` stands: the rows that leave a table that fits go with `DELETE`.

Readers query the warehouse while the loads run. `TRUNCATE` takes an `ACCESS EXCLUSIVE` lock, so a reader would wait until the commit of the overwrite ends.

Thus an overwrite empties its table with `DELETE` in the commit of its stream. Readers see the earlier load until that commit. A reset deletes its scope in the same way.

## Considered Options

- **`TRUNCATE` at the commit.** Readers wait for the commit.
- **`DELETE` at the commit.** This option was selected.

## Consequences

- An overwrite never blocks readers.

Sources: elt 2e420801 (the first Postgres destination: "DELETE-based overwrite so readers are never blocked"); the comment of `src/postgres-overwrite-writer.ts`.

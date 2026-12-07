# A changed declaration makes the table again

Status on 2026-12-07 (#7518): the decision stands, and the mechanism is the destination's own. The tables of a computed dataset are no longer a `SqliteDeclaration`, so no row of the ledger `zukhruf_schema_drift` names them. A refresh compares the text that SQLite keeps in `sqlite_schema` for each table with the `CREATE TABLE` that the dataset needs. When a stored table has another text, the refresh drops the tables and creates them from that text; a missing table alone is created. A dataset whose rule no longer has parts drops `raw_<name>_parts`, the raw table of the parts it had. The writer compares a stream table in the same way. When a stream table evolves, the writer rebuilds it and keeps its rows, as [the ledger of the copied rebuild](../copied-table-rebuild-from-schema-drift.md) says. elt-postgresql and elt-sqlserver also run the DDL of these objects themselves.

The raw table of a computed dataset can change its shape. For example, a rule adds a column, or the columns of the engine change. A refresh can make each output row again from the inputs. Thus that data needs no migration.

The raw table is a `SqliteDeclaration` of `@zukhruf/schema-drift/sqlite` (`@zukhruf/sqlite-drift` until #6877), applied with `rows: 'replace'`. It is the output of the refresh, not one of the fixed objects that the host applies ([ADR 0012](./0012-the-host-applies-the-warehouse-declaration-that-the-destination-exports.md)). A refresh compares the stored table with its declaration. When they are different, it makes the table again, and it computes each output row again. The writer of the SQLite destination also compares the stored shape of a stream table with its declared shape.

## Considered Options

- **Migrate the table, for example with `ALTER TABLE`.** This is a migration for data that a refresh can make again.
- **A version number in the SQLite file.** A caller can forget to increase it.
- **Compare the stored table with its declaration, and make it again when they are different.** This option was selected.

## Consequences

- A changed declaration costs one full computation, for example the text of each file is read again.
- No host writes a migration for a computed dataset.

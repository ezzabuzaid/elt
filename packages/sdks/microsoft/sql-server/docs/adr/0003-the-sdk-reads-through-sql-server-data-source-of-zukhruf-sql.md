# The SDK reads through SqlServerDataSource of @zukhruf/sql

Superseded in part on 2026-12-24 (#9891) for the connection string and `name`. `SqlServerDatabase` takes only the parts of a login, and its `name` is the `database` of the parts ([ADR 0004](./0004-an-address-is-the-parts-of-a-login.md)).

Status: accepted (2026-12-11, elt #7826). Supersedes [ADR 0002](./0002-a-connection-owns-one-tedious-connection.md).

The SDK had its own mssql pool (`SqlServerPool`), its own session over one tedious connection (`SqlServerConnection`, ADR 0002), its own request code with a cancel, a stream and an error classifier, and its own `quoteName`. `@zukhruf/sql/sqlserver` gives each of them once for every host: a data source over mssql with a signal on each call, a stream of the first result set, a transaction as a callback, a class per error kind and `quoteIdentifier` (zukhruf `packages/sql`, ADRs 0013 and 0015).

## Decision

- `SqlServerDatabase` keeps the parts of a login or a connection string, and gives them to `SqlServerDataSource` as they are. The SDK parses no connection string. `open()` reads the version, the snapshot state and `DB_NAME()` in one query, so `SqlServerSession.name` is the name that the server spells.
- `dataSource()` gives a new data source for work that writes the database. `connect(clock)`, `pool()`, `SqlServerConnection`, `SqlServerPool`, `SqlServerPoolSession` and `QueryParameter` are gone: work that needs one session runs in `transaction()` of the data source.
- `rows`, `page`, `rowversions` and `changes` stream through `stream` of the data source, and of a transaction for `changes` in a `SNAPSHOT` transaction. The transaction stays open while the reader takes the rows: its work waits until the change set is read or disposed. The SDK keeps its check that rows still arrive (source ADR 0005), as a signal that aborts the stream with `SqlServerConnectionClosedError`.
- Each selected expression is named by its position (`c0`, `c1`, …), since the data source gives a row as an object by column name, and two columns of one name would come back as one.
- The errors are the classes of the package. The SDK keeps only the errors of its own domain, `SqlServerVersionError` and `ChangeHistoryExpiredError`. A missing `VIEW CHANGE TRACKING` is found by trying: the check of a position reads a `CHANGETABLE` of no row, and the server refuses it.

## Consequences

- The SDK imports neither mssql nor tedious.
- A permission error no longer has a `grant`: its message is the message of the server.
- A connection string can no longer be checked for its `Database`. It gets the pool of ADR 0001, as the parts do.
- `SqlServerDatabase.location` and `name` are gone; `SqlServerSession.name` replaces `name`.

Sources: elt #7826; `node_modules/@zukhruf/sql/README.md`; zukhruf `packages/sql/docs/adr/0013`, `0015`.

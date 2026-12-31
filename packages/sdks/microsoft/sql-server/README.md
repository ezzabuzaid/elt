# @eltjs/sdk-microsoft-sql-server

Reads one SQL Server database, and gives the sessions that write it. This SDK knows nothing of elt. It works with SQL Server 2016 or later, Azure SQL Database and Azure SQL Managed Instance. [@eltjs/source-microsoft-sql-server](../../../sources/microsoft/sql-server/README.md) uses it to make the streams of a pipeline.

```ts
import { SqlServerDatabase } from '@eltjs/sdk-microsoft-sql-server';

const database = new SqlServerDatabase({
  server: 'localhost',
  port: 1433,
  database: 'sales',
  signIn: { kind: 'password', user: 'reader', password: 'secret' },
});

await using session = await database.open();
for (const table of await session.tables()) {
  console.log(table.quoted, table.changeTracking);
}
```

- `SqlServerDatabase` takes a `SqlServerLogin`: the address of the database (`server`, `port`, 1433 unless set, `database` and `trustServerCertificate`) and `signIn`. It takes no ADO.NET connection string ([ADR 0004](./docs/adr/0004-an-address-is-the-parts-of-a-login.md)).
- `signIn` is `{ kind: 'password', user, password }`, or `{ kind: 'credential', credential }` with a `TokenCredential` of `@azure/core-auth`, such as `new ManagedIdentityCredential({ clientId })` of `@azure/identity`. The host installs `@azure/identity` and makes the credential ([ADR 0005](./docs/adr/0005-a-login-signs-in-with-a-password-or-a-credential.md)).
- The connection is always encrypted: set `trustServerCertificate` for a server whose certificate no authority signed, such as SQL Server in Docker. The SDK builds on `SqlServerDataSource` of `@zukhruf/sql/sqlserver` ([ADR 0003](./docs/adr/0003-the-sdk-reads-through-sql-server-data-source-of-zukhruf-sql.md)). A data source keeps an idle connection for 5 minutes ([ADR 0001](./docs/adr/0001-the-pool-keeps-an-idle-connection-for-five-minutes.md)).
- `name` of a `SqlServerDatabase` is the `database` of its address, with no I/O. The server can spell the name in another letter case; `name` of the session gives its own spelling.
- `open({ signal })` gives a `SqlServerSession`. Dispose the session to close its connections. When the signal aborts, `open` fails at once with the reason of the signal and closes what it opened. `name` of the session is the name of the database, as the server spells it.
- `dataSource()` gives a new `SqlServerDataSource` of the database, for work that writes it. Its owner disposes it. Work that needs one session runs in its `transaction()`.
- `tables({ signal })` gives each user table that the login can read. A view is not in the list. Each `SqlServerTable` has its columns, its primary key and its Change Tracking state. `unreadable` names the columns that the login cannot read. Its queries read the metadata of every table, so an open `TRUNCATE` or `ALTER` of any table blocks them. When the signal aborts, the session cancels them.
- `rows`, `page`, `rowversions` and `changes` take a `SqlServerRead`: a `clock`, which an app gives as `globalThis`, and a `signal`, which stops the read also when the server sends nothing. Each streams its rows: the server sends them only as fast as the read takes them. A read that gets no row between two checks an hour apart fails with `SqlServerConnectionClosedError`.
- `rows`, `page` and `rowversions` read rows of a table. `changes` gives the rows that changed after a `ChangePosition`, each row once. When the database allows snapshot isolation, the check of the position and the rows come from one `SNAPSHOT` transaction, which stays open until the change set is read or disposed.
- `version`, `statistics`, `rowCounts` and `lastWrites` give the values that show that a table changed. `statistics`, `rowCounts` and `lastWrites` read every table of the database, so an open `TRUNCATE` or `ALTER` of any table blocks them. Each takes `{ signal }`, and the last three take `lockTimeout`. `lastWrites` needs `VIEW SERVER STATE` (`VIEW DATABASE STATE` on Azure SQL Database); without it, it fails with `SqlServerError` 297, or 300 on SQL Server 2022 and later, or 262 on Azure SQL Database.

## Errors

The errors that SQL Server or the network gives are the classes of `@zukhruf/sql/sqlserver`: `SqlServerAuthenticationFailedError` for a refused login, `SqlServerPermissionDeniedError` for a missing permission, `SqlServerLockTimeoutError` for a query that waited longer for a lock than its `lockTimeout`, `SqlServerDatabaseNotReachableError` for a server that cannot be reached, `SqlServerConnectionClosedError` for a session that ended during a call, and `SqlServerError` with its `number` for the rest. The SDK adds two of its own:

| Error                       | The cause                                                                                         |
| --------------------------- | ------------------------------------------------------------------------------------------------- |
| `SqlServerVersionError`     | The server is older than SQL Server 2016.                                                         |
| `ChangeHistoryExpiredError` | The Change Tracking history no longer includes the position. Read the table again from the start. |

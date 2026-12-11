# A connection owns one tedious connection

Status: superseded by [ADR 0003](./0003-the-sdk-reads-through-sql-server-data-source-of-zukhruf-sql.md) (2026-12-11, elt #7826).

`SqlServerConnection` is one session of SQL Server. Its owner keeps state on the session from one statement to the next: a `#temp` table, the session context, a session lock or a transaction. The load of elt-sqlserver stages its rows in a `#elt_stage_` table of its session.

The connection was a `ConnectionPool` of mssql with exactly one connection (`min: 1`, `max: 1`). A check before each statement refused a statement after the session ended, and a `beforeConnect` hook told the connection when its one tedious connection ended. When the server ended the session (`KILL`), tedious saw the end 0.4 to 3 ms later. A statement that started in that time passed the check, and the pool replaced the dead connection with a new login, as a pool must: "once the dead connection is discovered, it is immediately replaced with a new one" (mssql README). The statement then ran on a new session without the state of the old one. A load failed with error 208 (`Invalid object name '#elt_stage_…'`), and its attempt was recorded as `system` instead of `transient`. A probe lost this race in 9 of 10 rounds.

## Decision

- `SqlServerConnection` owns exactly one `Connection` of tedious for its life, with no pool under it. tedious never connects again. A statement on a connection that ended fails, so a statement can run on no other session.
- `open` logs in once. `query` binds each parameter through the `TYPES` of tedious, as the pool of mssql did: text as `nvarchar(max)`, a safe integer as `bigint`, another number as `float`, and bytes as `varbinary(max)`. It gives the rows of each result set in order, and the signal cancels the batch with an attention.
- tedious runs one request at a time, so each batch waits in line for the one before it (the `Lock` of `@zukhruf/async`), as it waited for the one connection of the pool.
- The errors keep their meaning. A failed login and a failed batch are wrapped in the `ConnectionError` and `RequestError` of mssql, as mssql wraps them, so `readError` and the `failureType` of the destinations read them as before. A statement after the end of the session fails with `SqlServerUnavailableError`: tedious refuses it with `EINVALIDSTATE` before it sends it.
- `SqlServerPool` and `SqlServerSession` stay pools of mssql. Each of their statements stands alone, so a replaced connection loses no state (ADR 0001). The snapshot of `SqlServerSession.changes` stays a `Transaction` of mssql, which holds its one connection until it commits.

## Considered Options

- **The pool of one, with a check before each statement.** The check and the statement race the end of the session. This was the defect.
- **The pool of one, with a `beforeConnect` hook that refuses a second login.** The race stays, and the hook fights the contract of the pool.
- **`ConnectionPool.acquire` and `release`.** They exist at run time, but the types of mssql do not declare them, so they are not public API.
- **A `Transaction` of mssql for the whole session.** `begin()` sends `BEGIN TRANSACTION`, so each statement of the session runs in an outer transaction, and a rollback by the server gives the connection back to the pool.
- **A `PreparedStatement` of mssql.** It holds a connection for one statement text only.
- **`config.pool.create` or `validateConnection`.** A custom `create` builds the tedious connection itself, and a failed validation makes the pool create a replacement.
- **The msnodesqlv8 driver of mssql.** It needs a native dependency.
- **One tedious connection.** This option was selected. Kysely's `MssqlDialect` and Knex's mssql dialect build on tedious in the same way, and postgres.js gives the same shape with `sql.reserve()` (elt-postgresql ADR 0016).

## Consequences

- The package depends on tedious directly, and on `@zukhruf/async`.
- A lost session fails the statement that runs with `SqlServerUnavailableError` only, so the attempt of a load is recorded as `transient`.
- The connection reads the login from the config of mssql, as mssql gives it to tedious: the options, the database, the port, the time limits, and the user and password, with the domain for a Windows login. The keys of Azure Active Directory sign-in that mssql reads from a connection string are outside the types of mssql, and the connection does not read them.

Sources: elt #7707; `node_modules/mssql/README.md` (pool replacement); `node_modules/mssql/lib/tedious/connection-pool.js` (`_config`, `_poolCreate`); `node_modules/mssql/lib/tedious/request.js` (errors and rows); `node_modules/tedious/lib/connection.js` (`makeRequest`, `cleanupConnection`); elt-postgresql ADR 0016.

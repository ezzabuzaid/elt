# The destination works through SqlServerDataSource of @zukhruf/sql

Superseded in part on 2026-12-31 for how `sameDatabase` compares two logins. It compares the address, and the user or the credential object ([ADR 0005 of the SDK](../../../../sdks/microsoft/sql-server/docs/adr/0005-a-login-signs-in-with-a-password-or-a-credential.md)). Two logins of two users still count as two databases.

Status: accepted by Ezz (2026-12-11, elt #7826 part C).

## Context and Problem Statement

The SQL Server SDK now gives `SqlServerDatabase.dataSource()`, a `SqlServerDataSource` of `@zukhruf/sql/sqlserver`, in place of its own connection (SDK ADR 0003). The data source runs each query in `sp_executesql` on a connection that it lends for that query only. It holds one connection for more than one query only inside `transaction()`, a callback. It forces `XACT_ABORT ON` and checks only the socket of a connection before it lends it. `SqlServerCheckpointStore` of `@zukhruf/checkpoint` and `SqlServerDeclaration` of `@zukhruf/schema-drift` take the `SqlServerQueryable` port, which the data source and its transaction implement (zukhruf #6882).

The destination held one session of its own for a load, a reading, a pass of the sync history and a computed refresh. These parts of the destination needed that one session:

- a load staged each stream in a `#temp` table, and began and committed its transactions as batches of their own;
- the swap and the evolve of a target set `SET LOCK_TIMEOUT 3000` as a batch of their own;
- a reading set `elt.position` as a read-only key of the session context;
- an attempt of the sync history held a session lock of `sp_getapplock`;
- each session ran `SELECT 1` after a minute with no statement (ADR 0016).

## Decision

- The checkpoint and schema-drift session adapters (`checkpointSession`, `sqlServerSession`) go. The data source of a load is the queryable of its checkpoint store, and a host applies `warehouse` on a data source of its own.
- A load stages each stream in two tables of `_warehouse`, `_elt_stage_<load>_<target hash>` and `_elt_reload_stage_<load>_<target hash>`. The id of the load in the name keeps the stages of two loads of one target apart, as a `#temp` table of each session did. Each statement of the load can run on any connection of its data source. A connection that the server ends takes no staged row with it. The stage goes when the stage is disposed. A load that opens drops the stages of each load that is no longer open.
- A commit runs its work in `transaction()`, and its statements take the transaction as their queryable.
- The swap and the evolve of a target run each statement of their transaction with `SET LOCK_TIMEOUT 3000` in front of it (`waitingAtMost`), because a `SET` in `sp_executesql` ends with the call. `CREATE VIEW` of a reader view runs in a nested `sp_executesql`, because it must open its batch.
- A reading owns a data source of its own, holds its SNAPSHOT transaction open with `transaction()`, and disposes the data source when it is disposed. The read-only key stays on a connection that no pool resets, so no other reading gets that connection. `SqlServerReading.sql` is a `SqlServerQueryable`.
- An attempt of the sync history holds its lock in a transaction of its own (`@LockOwner = N'Transaction'`), on a connection of the data source of the pass, until the pass is disposed. The lock is held before the attempt row commits. A record of the outcome borrows another connection, and runs once more when its session ends.
- No session runs `SELECT 1` when it is idle, and the load, the reading and the history take no clock for it. ADR 0016 is superseded.
- The failure type reads the classes of `@zukhruf/sql`: `SqlServerAuthenticationFailedError`, `SqlServerDatabaseDoesNotExistError` and `SqlServerPermissionDeniedError` are `config`; `SqlServerDatabaseNotReachableError`, `SqlServerConnectionClosedError` and a `SqlServerError` with `isTransient` are `transient`; `SqlServerLockTimeoutError` stays `system`.

## Consequences

- Good: a KILL of a connection of a load does not lose its stage, so a load fails with no error 208 on its stage.
- Good: the checkpoint store and the declaration read and write through the data source, with no adapter.
- Bad: a load that stops with no dispose leaves its stage tables in `_warehouse` until the next load of the database opens.
- Bad: `sameDatabase` compares the logins as given, because `SqlServerDatabase` no longer names its server and database. Two logins of one database count as two databases.

## Confirmation

`held-sessions.test.ts`: a KILL of the session of a load while the stream waits gives no error 208. `reading.test.ts`: disposing a reading ends its session. `index.test.ts`: two connections whose copies load one table at once each stage in their own table.

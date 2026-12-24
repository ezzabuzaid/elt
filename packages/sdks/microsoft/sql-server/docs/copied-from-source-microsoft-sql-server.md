# Code copied from the tests of source-microsoft-sql-server

A test of this package holds a lock of another session while a read waits on it. `transaction()` of `SqlServerDataSource` is a callback, so a test that holds a transaction open across its steps hands the callback a promise to wait on. The tests of `@eltjs/source-microsoft-sql-server` do the same, so the helper is copied.

The reason is the Rule of Three. It counts places, not packages. Code that a second place needs is copied, and it is extracted only when a third place needs it.

Paths on the left are in `packages/sources/microsoft/sql-server/src`. Paths on the right are in `packages/sdks/microsoft/sql-server/src`.

## Copied with one change

**`sql-server-source.test.ts` `holding` → `sql-server-database.test.ts` `holding`.**

- Changed: the source waits on a `Latch` of `@zukhruf/async`. The copy waits on typed promises of `Promise.withResolvers()`, because this package does not depend on `@zukhruf/async`.
- It runs one statement in a transaction of the data source, and holds the transaction open until its disposal, which commits it.
- It waits for the statement or for the transaction to fail, so a statement that fails does not leave the test waiting.

Mirror every fix in both copies, and name both files in the commit.

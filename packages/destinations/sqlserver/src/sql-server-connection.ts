import type { SqlServerQueryable } from '@zukhruf/sql/sqlserver';

import type { SqlServerDatabase } from '@eltjs/sdk-microsoft-sql-server';

// The parts of a SQL Server login, the address that SqlServerDatabase takes.
export type SqlServerLogin = ConstructorParameters<typeof SqlServerDatabase>[0];

// Holds the application lock elt:<name> until the transaction ends, so the
// transactions that take the lock of one name run one at a time (ADR 0009).
// The views of marts take the lock of marts, as SQL Server refuses a second
// session's CREATE VIEW of one name; _elt_loads and derived_status take the
// lock of their table for the change of one row, stream_upstreams the lock of
// a connection, and the first commit of a load the lock of its target.
export async function takeLock(
  transaction: SqlServerQueryable,
  name: string,
): Promise<void> {
  const { sql, parameters } = lockOf(name);
  await transaction.query(sql, parameters);
}

// The statements of takeLock, for a batch that has more of them.
export const lockOf = (name: string) => ({
  sql: `DECLARE @result int;
     EXEC @result = sp_getapplock @Resource = @resource, @LockMode = N'Exclusive', @LockOwner = N'Transaction', @LockTimeout = -1;
     IF @result < 0 THROW 50000, N'The lock was not granted', 1;`,
  parameters: { resource: `elt:${name}` },
});

// The transaction with each of its statements waiting at most ms for a lock:
// each statement runs in sp_executesql, and a SET LOCK_TIMEOUT lasts to the
// end of the sp_executesql call that runs it, so every statement sets it
// first. A statement that must open its batch, such as CREATE VIEW, runs in
// a nested sp_executesql, which keeps the timeout of its caller.
export function waitingAtMost(
  ms: number,
  transaction: SqlServerQueryable,
): SqlServerQueryable {
  return {
    query: (sql, parameters, options) =>
      transaction.query(`SET LOCK_TIMEOUT ${ms}; ${sql}`, parameters, options),
    transaction: (work, options) =>
      transaction.transaction(
        (inner) => work(waitingAtMost(ms, inner)),
        options,
      ),
  };
}

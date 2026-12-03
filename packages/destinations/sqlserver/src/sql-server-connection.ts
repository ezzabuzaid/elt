import type {
  SqlServerConnection,
  SqlServerDatabase,
  SqlServerRead,
} from '@eltjs/sdk-microsoft-sql-server';

// The parts of a SQL Server login, or an ADO.NET connection string.
export type SqlServerLogin = ConstructorParameters<typeof SqlServerDatabase>[0];

// One session of the database for the destination: a statement that fails
// inside a transaction rolls the whole transaction back, so no commit keeps
// a part of its writes. While it runs nothing, it waits on clock to run its
// next SELECT 1, so a session that a load, a pass or a lock holds outlives
// the idle limit of Azure SQL's gateway.
export async function connect(
  database: SqlServerDatabase,
  clock: SqlServerRead['clock'],
): Promise<SqlServerConnection> {
  const connection = await database.connect(clock);
  try {
    await connection.query('SET XACT_ABORT ON');
    return connection;
  } catch (error) {
    await connection[Symbol.asyncDispose]();
    throw error;
  }
}

// What work does becomes durable and visible together, or not at all.
// BEGIN and COMMIT are batches of their own, with no parameters, as
// sp_executesql must end with the transaction count it began with.
export async function transaction<T>(
  connection: SqlServerConnection,
  work: () => Promise<T>,
): Promise<T> {
  await connection.query('BEGIN TRANSACTION');
  try {
    const result = await work();
    await connection.query('COMMIT');
    return result;
  } catch (error) {
    try {
      await connection.query('IF @@TRANCOUNT > 0 ROLLBACK');
    } catch (rollback) {
      throw new SuppressedError(
        rollback,
        error,
        'The transaction failed, and its rollback failed too',
      );
    }
    throw error;
  }
}

// Holds the application lock elt:<name> until the transaction ends, so the
// transactions that take the lock of one name run one at a time (ADR 0009).
// The views of marts take the lock of marts, as SQL Server refuses a second
// session's CREATE VIEW of one name; _elt_loads and derived_status take the
// lock of their table for the change of one row.
export async function takeLock(
  connection: SqlServerConnection,
  name: string,
): Promise<void> {
  await connection.query(
    `DECLARE @result int;
     EXEC @result = sp_getapplock @Resource = @resource, @LockMode = N'Exclusive', @LockOwner = N'Transaction', @LockTimeout = -1;
     IF @result < 0 THROW 50000, N'The lock was not granted', 1;`,
    { resource: `elt:${name}` },
  );
}

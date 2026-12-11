import assert from 'node:assert/strict';
import { test } from 'node:test';

import { SqlServer } from '@zukhruf/testing/sqlserver';

import { SqlServerDatabase } from '@eltjs/sdk-microsoft-sql-server';

import { SqlServerDestination, type SqlServerLogin } from './index.ts';

const sqlServer = new SqlServer({
  environment: process.env,
});

const rejection = (attempt: Promise<unknown>) =>
  attempt.then(
    () => assert.fail('the statement ran'),
    (error: unknown) => error,
  );

test('the SQL Server destination calls a server it cannot reach and a deadlock transient, and a lock it could not get and an object that is not there system', async () => {
  await using database = await sqlServer.database();
  const login: SqlServerLogin = {
    server: database.host,
    port: database.port,
    database: database.database,
    user: database.user,
    password: database.password,
    trustServerCertificate: true,
  };
  const destination = new SqlServerDestination({ login });
  await using first = new SqlServerDatabase(login).dataSource();
  await using second = new SqlServerDatabase(login).dataSource();
  await first.query(
    'CREATE TABLE notes (id int PRIMARY KEY, n int NOT NULL); INSERT INTO notes VALUES (1, 0), (2, 0)',
    {},
  );

  const refused = await rejection(
    new SqlServerDatabase({ ...login, server: '127.0.0.1', port: 1 })
      .dataSource()
      .query('SELECT 1 AS [one]', {}),
  );
  // Each transaction holds the row that the other one then waits for. While
  // the first holds its row, a statement that waits for no lock reads it.
  const firstHolds = Promise.withResolvers<void>();
  const secondHolds = Promise.withResolvers<void>();
  let locked: unknown;
  const [victim] = (
    await Promise.allSettled([
      first.transaction(async (holding) => {
        await holding.query('UPDATE notes SET n = 1 WHERE id = 1', {});
        locked = await rejection(
          second.query(
            'SET LOCK_TIMEOUT 0; SELECT n FROM notes WITH (READCOMMITTEDLOCK) WHERE id = 1',
            {},
          ),
        );
        firstHolds.resolve();
        await secondHolds.promise;
        await holding.query('UPDATE notes SET n = 2 WHERE id = 2', {});
      }),
      second.transaction(async (holding) => {
        await firstHolds.promise;
        await holding.query('UPDATE notes SET n = 1 WHERE id = 2', {});
        secondHolds.resolve();
        await holding.query('UPDATE notes SET n = 2 WHERE id = 1', {});
      }),
    ])
  ).flatMap((settled) =>
    settled.status === 'rejected' ? [settled.reason] : [],
  );
  const missing = await rejection(second.query('SELECT * FROM notez', {}));

  assert.deepEqual(
    [refused, locked, victim, missing].map((error) => [
      Error.isError(error) ? error.name : String(error),
      Error.isError(error) && 'number' in error ? error.number : undefined,
      destination.failureType(error),
    ]),
    [
      ['SqlServerDatabaseNotReachableError', undefined, 'transient'],
      ['SqlServerLockTimeoutError', 1222, 'system'],
      ['SqlServerTransactionWriteConflictError', 1205, 'transient'],
      ['SqlServerTableDoesNotExistError', 208, 'system'],
    ],
  );
});

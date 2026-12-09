import assert from 'node:assert/strict';
import { test } from 'node:test';

import { SqlServer } from '@zukhruf/testing/sqlserver';

import { SqlServerDatabase } from '@eltjs/sdk-microsoft-sql-server';

import { SqlServerDestination, type SqlServerLogin } from './index.ts';

const sqlServer = new SqlServer({
  environment: process.env,
  image: 'mcr.microsoft.com/mssql/server:2025-latest',
});

const rejection = (attempt: Promise<unknown>) =>
  attempt.then(
    () => assert.fail('the statement ran'),
    (error: unknown) => error,
  );

test('the SQL Server destination calls a server it cannot reach, a lock it could not get and a deadlock transient, and an object that is not there system', async () => {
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
  await using first = await new SqlServerDatabase(login).connect(globalThis);
  await using second = await new SqlServerDatabase(login).connect(globalThis);
  await first.query(
    'CREATE TABLE notes (id int PRIMARY KEY, n int NOT NULL); INSERT INTO notes VALUES (1, 0), (2, 0)',
  );

  const refused = await rejection(
    new SqlServerDatabase({ ...login, server: '127.0.0.1', port: 1 }).connect(
      globalThis,
    ),
  );
  // A row that the first session holds, for a session that waits for no
  // lock.
  await first.query('BEGIN TRANSACTION; UPDATE notes SET n = 1 WHERE id = 1');
  const locked = await rejection(
    second.query('SET LOCK_TIMEOUT 0; SELECT n FROM notes WHERE id = 1'),
  );
  // Each session holds the row that the other one then waits for.
  await second.query(
    'SET LOCK_TIMEOUT -1; BEGIN TRANSACTION; UPDATE notes SET n = 1 WHERE id = 2',
  );
  const [victim] = (
    await Promise.allSettled([
      first.query('UPDATE notes SET n = 2 WHERE id = 2'),
      second.query('UPDATE notes SET n = 2 WHERE id = 1'),
    ])
  ).flatMap((settled) =>
    settled.status === 'rejected' ? [settled.reason] : [],
  );
  await first.query('IF @@TRANCOUNT > 0 ROLLBACK');
  await second.query('IF @@TRANCOUNT > 0 ROLLBACK');
  const missing = await rejection(second.query('SELECT * FROM notez'));

  assert.deepEqual(
    [refused, locked, victim, missing].map((error) => [
      Error.isError(error) ? error.name : String(error),
      Error.isError(error) && 'number' in error ? error.number : undefined,
      destination.failureType(error),
    ]),
    [
      ['SqlServerUnavailableError', undefined, 'transient'],
      ['SqlServerLockTimeoutError', undefined, 'transient'],
      ['RequestError', 1205, 'transient'],
      ['RequestError', 208, 'system'],
    ],
  );
});

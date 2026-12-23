import assert from 'node:assert/strict';

import { test } from '@zukhruf/parameterized-test';
import { SqlServer } from '@zukhruf/testing/sqlserver';

import { SqlServerDatabase } from '@eltjs/sdk-microsoft-sql-server';

import {
  SqlServerDatabaseNameError,
  SqlServerSource,
} from './sql-server-source.ts';

const sqlServer = new SqlServer({ environment: process.env });

test('a source whose address names no database is refused when it is built, since its identity is the name that the address gives', () => {
  assert.throws(
    () =>
      new SqlServerSource(
        new SqlServerDatabase('Server=localhost,1433;User Id=sa;Password=p'),
      ),
    /requires an address that names its database/,
  );
});

void test.each([0, -1, 1.5, Number.NaN, Infinity], (pollIntervalMs) =>
  test(`a source whose poll interval is not a whole number of milliseconds of at least one, here ${pollIntervalMs}, is refused when it is built`, () => {
    assert.throws(
      () =>
        new SqlServerSource(
          new SqlServerDatabase(
            'Server=localhost,1433;Database=shop;User Id=sa;Password=p',
          ),
          { pollIntervalMs },
        ),
      {
        name: 'TypeError',
        message:
          'pollIntervalMs must be a whole number of milliseconds of at least one',
      },
    );
  }),
);

test('a source whose address names its database in another letter case than DB_NAME() fails its discovery for a config reason, so no copy id changes in silence', async (t) => {
  await using server = await sqlServer.database();
  // SQL Server finds a database whatever the case of its name, so the login
  // reaches it; only the name it gives tells the two apart.
  const shouted = server.connectionString.replace(
    `Database=${server.database};`,
    `Database=${server.database.toUpperCase()};`,
  );
  assert.notEqual(shouted, server.connectionString);
  const source = new SqlServerSource(new SqlServerDatabase(shouted));

  const error = await source.discover({ signal: t.signal }).then(
    () => assert.fail('the discovery resolved'),
    (error: unknown) => error,
  );

  assert.ok(error instanceof SqlServerDatabaseNameError, String(error));
  assert.deepEqual(
    [error.addressed, error.actual, source.failureType(error)],
    [server.database.toUpperCase(), server.database, 'config'],
  );
});

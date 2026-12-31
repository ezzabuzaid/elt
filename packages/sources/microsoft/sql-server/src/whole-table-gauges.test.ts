import assert from 'node:assert/strict';

import { test } from '@testrig/parameterized';
import { MssqlDataSource } from '@zukhruf/sql/mssql';
import {
  type SqlServerError,
  SqlServerPermissionDeniedError,
  SqlServerTableDoesNotExistError,
} from '@zukhruf/sql/sqlserver';

import {
  SqlServerDatabase,
  SqlServerSession,
  SqlServerTable,
} from '@eltjs/sdk-microsoft-sql-server';

import { WatchGauges } from './watch-gauges.ts';
import { WholeTableGauges } from './whole-table-gauges.ts';

// A data source whose every query fails with the error, as the server
// answers the read of the last writes. It never logs in.
class Refusing extends MssqlDataSource {
  readonly #error: SqlServerError;

  constructor(error: SqlServerError) {
    super({ connectionString: 'Server=localhost;Database=refused' });
    this.#error = error;
  }

  override async query(): Promise<never> {
    throw this.#error;
  }
}

test('a login that Azure SQL Database refuses VIEW DATABASE PERFORMANCE STATE, error 262, watches without the last writes and says which grant would help', async () => {
  await using dataSource = new Refusing(
    new SqlServerPermissionDeniedError(
      {
        message:
          "VIEW DATABASE PERFORMANCE STATE permission denied in database 'refused'.",
        number: 262,
        state: 1,
        class: 14,
        procName: '',
        lineNumber: 1,
      },
      undefined,
    ),
  );
  const session = new SqlServerSession(dataSource, 'refused', false);
  await using watch = new WatchGauges(
    new SqlServerDatabase({
      server: 'localhost',
      database: 'refused',
      signIn: { kind: 'password', user: 'refused', password: 'refused' },
    }),
    globalThis,
  );
  const table = new SqlServerTable({
    schema: 'dbo',
    name: 'projects',
    description: null,
    columns: [],
    unreadable: [],
    primaryKey: [],
    changeTracking: 'off',
  });

  const whole = await WholeTableGauges.discover(session, {
    signal: undefined,
  });

  assert.equal(whole.gauges(table, watch).length, 3);
  assert.match(whole.hint, /VIEW DATABASE STATE on Azure SQL Database/);
});

test('a read of the last writes that fails for another reason, such as error 208, fails discovery', async () => {
  const refusal = new SqlServerTableDoesNotExistError(
    {
      message: "Invalid object name 'sys.dm_db_index_usage_stats'.",
      number: 208,
      state: 1,
      class: 16,
      procName: '',
      lineNumber: 1,
    },
    undefined,
  );
  await using dataSource = new Refusing(refusal);
  const session = new SqlServerSession(dataSource, 'refused', false);

  await assert.rejects(
    WholeTableGauges.discover(session, { signal: undefined }),
    (error) => error === refusal,
  );
});

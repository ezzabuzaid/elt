import assert from 'node:assert/strict';
import { once } from 'node:events';
import { test } from 'node:test';
import { setImmediate } from 'node:timers/promises';
import { inspect } from 'node:util';

import { createClock } from '@sinonjs/fake-timers';
import { waitFor } from '@zukhruf/testing/async';
import { SQL_SERVER_FULL_IMAGE, SqlServer } from '@zukhruf/testing/sqlserver';
import sql from 'mssql';

import { SqlServerDatabase, SqlServerUnavailableError } from './index.ts';

const sqlServer = new SqlServer({
  environment: process.env,
  image: SQL_SERVER_FULL_IMAGE,
});

test('a connection keeps one session from one statement to the next, also past a statement that fails: its #temp table, its session context and a transaction that spans statements', async () => {
  await using scratch = await sqlServer.database();
  const database = new SqlServerDatabase({
    server: scratch.host,
    port: scratch.port,
    database: scratch.database,
    user: scratch.user,
    password: scratch.password,
    trustServerCertificate: true,
  });
  await using connection = await database.connect(globalThis);

  const [first] = await connection.query(
    'CREATE TABLE #notes (note nvarchar(max) NULL); SELECT @@SPID AS spid',
  );
  await connection.query(
    "DECLARE @kept nvarchar(20) = @value; EXEC sp_set_session_context @key = N'elt.test', @value = @kept",
    { value: 'kept' },
  );
  await connection.query('BEGIN TRANSACTION');
  await connection.query('INSERT INTO #notes (note) VALUES (@note), (@none)', {
    note: 'ü 😀',
    none: null,
  });
  const during = await connection.query(
    'SELECT note, @@TRANCOUNT AS open_transactions FROM #notes ORDER BY note',
  );
  await connection.query('ROLLBACK');
  const refused = await connection
    .query('SELECT CAST(@text AS int) AS n', { text: 'not a number' })
    .then(
      () => assert.fail('the cast succeeded'),
      (error: unknown) => error,
    );
  const [last] = await connection.query(
    "SELECT @@SPID AS spid, CAST(SESSION_CONTEXT(N'elt.test') AS nvarchar(20)) AS context, (SELECT COUNT(*) FROM #notes) AS notes",
  );

  assert.deepEqual(during, [
    { note: null, open_transactions: 1 },
    { note: 'ü 😀', open_transactions: 1 },
  ]);
  assert.match(String(refused), /Conversion failed/);
  assert.deepEqual(last, { spid: first?.spid, context: 'kept', notes: 0 });
});

test('batches that start while one runs wait for it and run in order on the session, and columns that share a name give their values in one list', async () => {
  await using scratch = await sqlServer.database();
  const database = new SqlServerDatabase({
    server: scratch.host,
    port: scratch.port,
    database: scratch.database,
    user: scratch.user,
    password: scratch.password,
    trustServerCertificate: true,
  });
  await using connection = await database.connect(globalThis);
  await connection.query('CREATE TABLE #order (n int NOT NULL)');

  const [first, second, third] = await Promise.all([
    connection.query(
      "WAITFOR DELAY '00:00:00.300'; INSERT INTO #order VALUES (1); SELECT @@SPID AS spid",
    ),
    connection.query('INSERT INTO #order VALUES (@n); SELECT @@SPID AS spid', {
      n: 2,
    }),
    connection.query(
      "SELECT @@SPID AS spid, STRING_AGG(n, N',') WITHIN GROUP (ORDER BY n) AS n, 3 AS n FROM #order",
    ),
  ]);

  assert.deepEqual(second, first);
  assert.deepEqual(third, [{ spid: first[0]?.spid, n: ['1,2', 3] }]);
});

test('a connection that its owner disposes tells no end', async () => {
  await using scratch = await sqlServer.database();
  const database = new SqlServerDatabase({
    server: scratch.host,
    port: scratch.port,
    database: scratch.database,
    user: scratch.user,
    password: scratch.password,
    trustServerCertificate: true,
  });
  const connection = await database.connect(globalThis);
  const ends: string[] = [];
  connection.on('end', () => ends.push('end'));

  await connection[Symbol.asyncDispose]();
  // tedious emits its end on the next tick.
  await setImmediate();

  assert.deepEqual(ends, []);
});

test('a connection whose session the server ends tells its owner, and never connects again', async () => {
  await using scratch = await sqlServer.database();
  await using clients = new AsyncDisposableStack();
  const admin = clients.adopt(
    new sql.ConnectionPool(scratch.connectionString),
    (pool) => pool.close(),
  );
  await admin.connect();
  const database = new SqlServerDatabase({
    server: scratch.host,
    port: scratch.port,
    database: scratch.database,
    user: scratch.user,
    password: scratch.password,
    trustServerCertificate: true,
  });
  await using connection = await database.connect(globalThis);
  const [session] = await connection.query('SELECT @@SPID AS spid');
  const ended = once(connection, 'end');

  await admin.request().batch(`KILL ${Number(session?.spid)}`);
  await ended;
  const after = await connection.query('SELECT 1 AS one').then(
    () => assert.fail('the connection connected again'),
    (error: unknown) => error,
  );

  assert.ok(after instanceof SqlServerUnavailableError, inspect(after));
  assert.equal(
    Error.isError(after.cause) ? after.cause.message : after.cause,
    'The session of this connection ended',
  );
});

test('a statement that starts right after the server ends the session fails as unavailable, and never runs on a new session', async () => {
  await using scratch = await sqlServer.database();
  await using clients = new AsyncDisposableStack();
  const admin = clients.adopt(
    new sql.ConnectionPool(scratch.connectionString),
    (pool) => pool.close(),
  );
  await admin.connect();
  const database = new SqlServerDatabase({
    server: scratch.host,
    port: scratch.port,
    database: scratch.database,
    user: scratch.user,
    password: scratch.password,
    trustServerCertificate: true,
  });
  // Other tests share the login, so a session counts when it uses this
  // test's database.
  const sessions = async () => {
    const { recordset } = await admin
      .request()
      .query<{ id: number }>(
        'SELECT session_id AS id FROM sys.dm_exec_sessions WHERE database_id = DB_ID()',
      );
    return recordset.map(({ id }) => id);
  };

  // The statement races the driver's sight of the end, which one round can
  // lose, so each round ends a fresh session.
  for (let round = 0; round < 10; round += 1) {
    await using connection = await database.connect(globalThis);
    const [session] = await connection.query(
      'CREATE TABLE #kept (n int NULL); SELECT @@SPID AS spid',
    );
    const before = await sessions();

    await admin.request().batch(`KILL ${Number(session?.spid)}`);
    const failed = await connection
      .query('SELECT COUNT(*) AS n FROM #kept')
      .then(
        () => assert.fail('the statement ran'),
        (error: unknown) => error,
      );
    const after = await sessions();

    assert.ok(failed instanceof SqlServerUnavailableError, inspect(failed));
    assert.deepEqual(
      after.filter((id) => !before.includes(id)),
      [],
    );
  }
});

test('a signal that aborts while a batch runs cancels the batch on the server and rejects with its reason, and the next batch runs on the same session', async () => {
  await using scratch = await sqlServer.database();
  const database = new SqlServerDatabase({
    server: scratch.host,
    port: scratch.port,
    database: scratch.database,
    user: scratch.user,
    password: scratch.password,
    trustServerCertificate: true,
  });
  await using connection = await database.connect(globalThis);
  await connection.query('CREATE TABLE dbo.notes (note nvarchar(max) NULL)');
  const [before] = await connection.query('SELECT @@SPID AS spid');
  const stop = new AbortController();
  const reason = new Error('the model ran out of time');
  const timer = setTimeout(() => stop.abort(reason), 200);

  try {
    const stopped = await connection
      .query(
        "WAITFOR DELAY '00:00:30'; INSERT INTO dbo.notes (note) VALUES (N'late')",
        {},
        { signal: stop.signal },
      )
      .then(
        () => assert.fail('the batch ran to its end'),
        (error: unknown) => error,
      );
    const [after] = await connection.query(
      'SELECT @@SPID AS spid, (SELECT COUNT(*) FROM dbo.notes) AS notes',
    );

    assert.equal(stopped, reason);
    assert.deepEqual(after, { spid: before?.spid, notes: 0 });
  } finally {
    clearTimeout(timer);
  }
});

test('a signal that is already aborted sends no batch and rejects with its reason', async () => {
  await using scratch = await sqlServer.database();
  const database = new SqlServerDatabase({
    server: scratch.host,
    port: scratch.port,
    database: scratch.database,
    user: scratch.user,
    password: scratch.password,
    trustServerCertificate: true,
  });
  await using connection = await database.connect(globalThis);
  await connection.query('CREATE TABLE dbo.notes (note nvarchar(max) NULL)');
  const reason = new Error('the model ran out of time');

  const refused = await connection
    .query(
      'INSERT INTO dbo.notes (note) VALUES (@note)',
      { note: 'sent' },
      { signal: AbortSignal.abort(reason) },
    )
    .then(
      () => assert.fail('the batch ran'),
      (error: unknown) => error,
    );
  const notes = await connection.query('SELECT note FROM dbo.notes');

  assert.equal(refused, reason);
  assert.deepEqual(notes, []);
});

test('a connection that runs nothing for a minute on its clock runs a statement on its session, so a gateway that ends idle sessions keeps it', async (t) => {
  await using scratch = await sqlServer.database();
  await using clients = new AsyncDisposableStack();
  const admin = clients.adopt(
    new sql.ConnectionPool(scratch.connectionString),
    (pool) => pool.close(),
  );
  await admin.connect();
  const database = new SqlServerDatabase({
    server: scratch.host,
    port: scratch.port,
    database: scratch.database,
    user: scratch.user,
    password: scratch.password,
    trustServerCertificate: true,
  });
  const clock = createClock(Date.now());
  await using connection = await database.connect(clock);
  const [session] = await connection.query('SELECT @@SPID AS spid');
  const lastRequest = async () => {
    const { recordset } = await admin
      .request()
      .input('spid', sql.Int, Number(session?.spid))
      .query<{ ended: Date }>(
        'SELECT last_request_end_time AS ended FROM sys.dm_exec_sessions WHERE session_id = @spid',
      );
    return recordset[0]?.ended.getTime();
  };
  const before = await lastRequest();

  await clock.tickAsync(60_000);

  // The statement reaches the server in real time once the clock moved.
  await waitFor(
    async () => {
      const after = await lastRequest();
      assert.ok(before !== undefined && after !== undefined, 'a session');
      assert.ok(after > before, `${after} is after ${before}`);
    },
    { signal: t.signal },
  );
});

test('a connection that runs nothing for a minute after it logs in runs a statement on its session', async (t) => {
  await using scratch = await sqlServer.database();
  await using clients = new AsyncDisposableStack();
  const admin = clients.adopt(
    new sql.ConnectionPool(scratch.connectionString),
    (pool) => pool.close(),
  );
  await admin.connect();
  // The connection string names the client, so the admin finds the session
  // that the connection logged in, which ran no statement yet.
  const database = new SqlServerDatabase(
    `${scratch.connectionString}Workstation Id=${scratch.database};`,
  );
  const clock = createClock(Date.now());
  await using _connection = await database.connect(clock);
  const lastRequest = async () => {
    const { recordset } = await admin
      .request()
      .input('client', sql.NVarChar, scratch.database)
      .query<{ started: Date }>(
        'SELECT last_request_start_time AS started FROM sys.dm_exec_sessions WHERE host_name = @client',
      );
    assert.equal(recordset.length, 1, inspect(recordset));
    return recordset[0]?.started.getTime();
  };
  const before = await lastRequest();

  await clock.tickAsync(60_000);

  // The statement reaches the server in real time once the clock moved.
  await waitFor(
    async () => {
      const after = await lastRequest();
      assert.ok(before !== undefined && after !== undefined, 'a session');
      assert.ok(after > before, `${after} is after ${before}`);
    },
    { signal: t.signal },
  );
});

test('a connection logs in with the application name that the pool logs in with, node-mssql, also when a connection string names another, which mssql does not read', async () => {
  await using scratch = await sqlServer.database();
  const own =
    'SELECT program_name FROM sys.dm_exec_sessions WHERE session_id = @@SPID';
  const names = async (database: SqlServerDatabase) => {
    await using pool = await database.pool();
    const session = await pool.connect();
    try {
      await using connection = await database.connect(globalThis);
      return {
        pool: await session.query(own),
        connection: await connection.query(own),
      };
    } finally {
      session.close();
    }
  };

  const parts = await names(
    new SqlServerDatabase({
      server: scratch.host,
      port: scratch.port,
      database: scratch.database,
      user: scratch.user,
      password: scratch.password,
      trustServerCertificate: true,
    }),
  );
  const named = await names(
    new SqlServerDatabase(
      `${scratch.connectionString}Application Name=elt-test;`,
    ),
  );

  assert.deepEqual(parts.connection, [{ program_name: 'node-mssql' }]);
  assert.deepEqual(parts.connection, parts.pool);
  assert.deepEqual(named.connection, [{ program_name: 'node-mssql' }]);
  assert.deepEqual(named.connection, named.pool);
});

test('a top-level FOR JSON or FOR XML result that the server sends in several rows, or in none, comes back as the one row that the pool gives', async () => {
  await using scratch = await sqlServer.database();
  const database = new SqlServerDatabase({
    server: scratch.host,
    port: scratch.port,
    database: scratch.database,
    user: scratch.user,
    password: scratch.password,
    trustServerCertificate: true,
  });
  // 500 elements of about 10 characters, well past the 2033 characters of one
  // row of such a result, and a batch whose second result has no row.
  const numbers =
    'SELECT TOP (500) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS n FROM sys.all_columns';
  const text = `${numbers} FOR JSON PATH; ${numbers} FOR XML PATH; SELECT 1 AS n WHERE 1 = 0 FOR JSON PATH; SELECT 1 AS after`;
  await using pool = await database.pool();
  const session = await pool.connect();
  try {
    await using connection = await database.connect(globalThis);

    const rows = await connection.query(text);
    const pooled = await session.query(text);

    assert.deepEqual(rows, pooled);
    const [json, xml, empty, after] = rows.map((row) => Object.values(row));
    assert.equal(JSON.parse(String(json?.[0])).length, 500);
    assert.equal(String(xml?.[0]).match(/<row>/g)?.length, 500);
    assert.deepEqual(empty, ['']);
    assert.deepEqual(after, [1]);
    assert.equal(rows.length, 4);
  } finally {
    session.close();
  }
});

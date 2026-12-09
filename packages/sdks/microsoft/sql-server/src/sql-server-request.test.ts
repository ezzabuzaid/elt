import assert from 'node:assert/strict';
import { once } from 'node:events';
import type { Socket } from 'node:net';
import { test } from 'node:test';
import { inspect } from 'node:util';

import { Proxy, StallAfter } from '@zukhruf/chaos';
import { Server, TcpEndpoint } from '@zukhruf/net';
import { SQL_SERVER_FULL_IMAGE, SqlServer } from '@zukhruf/testing/sqlserver';
import sql from 'mssql';

import { SqlServerDatabase, SqlServerUnavailableError } from './index.ts';
import { readError } from './sql-server-request.ts';

const sqlServer = new SqlServer({
  environment: process.env,
  image: SQL_SERVER_FULL_IMAGE,
});

// How long the driver waits for SQL Server to acknowledge a cancel before it
// ends the connection: tedious's cancelTimeout, which this package leaves at
// its default.
const CANCEL_WAIT_MS = 5_000;

// Each test puts a TCP hop between the driver and the server: a Server of
// @zukhruf/net whose connections a Proxy of @zukhruf/chaos forwards, and a
// StallAfter that stops forwarding what the server sends while both sockets
// stay open, as a stalled server or network does. It is a stand-in because
// the test cannot make the shared server leave a cancel unacknowledged. After
// the login the stream is TLS, so the hop cannot see the cancel itself (a TDS
// attention): it stops at a count of the server's bytes.

test("a batch whose cancel SQL Server never acknowledges rejects with its signal's reason once the driver stops waiting, and the connection then tells its owner that its session ended", async () => {
  await using scratch = await sqlServer.database();
  await using proxy = new Proxy(
    { host: scratch.host, port: scratch.port },
    { clock: globalThis },
  );
  await using hop = await new Server(proxy.forward, {
    allowHalfOpen: true,
  }).serve(new TcpEndpoint());
  const database = new SqlServerDatabase({
    server: hop.address.address,
    port: hop.address.port,
    database: scratch.database,
    user: scratch.user,
    password: scratch.password,
    trustServerCertificate: true,
  });
  await using connection = await database.connect(globalThis);
  const ended = once(connection, 'end');
  const stop = new AbortController();
  const reason = new Error('the model ran out of time');
  // The message is the first thing that the server sends for the batch, and
  // it sends nothing more for a minute: the hop forwards the first byte of the
  // message and holds what follows, the acknowledgement of the cancel.
  const stall = new StallAfter({ stream: 'downstream', bytes: 1 });
  const stalled = proxy.add(stall);
  const batch = connection
    .query(
      "RAISERROR('started', 0, 1) WITH NOWAIT; WAITFOR DELAY '00:01:00'; SELECT 1 AS late",
      {},
      { signal: stop.signal },
    )
    .then(
      () => assert.fail('the batch ran to its end'),
      (error: unknown) => error,
    );

  await stall.reached;
  const aborted = performance.now();
  stop.abort(reason);
  const stopped = await batch;
  const waited = performance.now() - aborted;
  await ended;
  // A connection that the driver opened again would now be forwarded.
  stalled[Symbol.dispose]();
  const after = await connection.query('SELECT 1 AS one').then(
    () => assert.fail('the connection connected again'),
    (error: unknown) => error,
  );

  assert.equal(stopped, reason);
  // Less a margin, as a timer may fire a moment early.
  assert.ok(
    waited >= CANCEL_WAIT_MS - 100,
    `settled ${Math.round(waited)} ms after the abort`,
  );
  assert.ok(after instanceof SqlServerUnavailableError, inspect(after));
  assert.equal(
    Error.isError(after.cause) ? after.cause.message : after.cause,
    'The session of this connection ended',
  );
});

test("a gauge query of a session whose cancel SQL Server never acknowledges rejects with its signal's reason, and the session's next query answers", async () => {
  await using scratch = await sqlServer.database();
  await using clients = new AsyncDisposableStack();
  const admin = clients.adopt(
    new sql.ConnectionPool(scratch.connectionString),
    (pool) => pool.close(),
  );
  await admin.connect();
  await admin
    .request()
    .batch(
      "CREATE TABLE dbo.notes (note nvarchar(max) NULL); INSERT INTO dbo.notes (note) VALUES (N'one'), (N'two')",
    );
  await using proxy = new Proxy(
    { host: scratch.host, port: scratch.port },
    { clock: globalThis },
  );
  // Each socket that the hop accepted, in order. A copy of the one of
  // @eltjs/source-microsoft-sql-server
  // (docs/copied-from-source-microsoft-sql-server.md).
  const accepted: Socket[] = [];
  await using hop = await new Server(
    (socket) => {
      accepted.push(socket);
      proxy.forward(socket);
    },
    { allowHalfOpen: true },
  ).serve(new TcpEndpoint());
  const database = new SqlServerDatabase({
    server: hop.address.address,
    port: hop.address.port,
    database: scratch.database,
    user: scratch.user,
    password: scratch.password,
    trustServerCertificate: true,
  });
  await using session = await database.open();
  // The pool tried one connection and closed it, and keeps the other. Before
  // it lends that one, it checks it with a SELECT 1, so each gauge sends the
  // check and the gauge, and receives the answer to the check and then the
  // gauge's rows, the same bytes each time.
  const [tried, pooled] = accepted;
  assert.ok(tried && pooled);
  if (!tried.closed) await once(tried, 'close');
  const exchange = async () => {
    const [sent, received] = [pooled.bytesRead, pooled.bytesWritten];
    await session.rowCounts();
    return {
      sent: pooled.bytesRead - sent,
      received: pooled.bytesWritten - received,
    };
  };
  const bytes = await exchange();
  assert.deepEqual(await exchange(), bytes);
  assert.equal(accepted.length, 2);
  assert.equal(hop.connections, 1);
  const stop = new AbortController();
  const reason = new Error('the check ran out of time');
  // The hop forwards the answer to the check and all but the last byte of the
  // gauge's rows, and holds what follows: that byte, without which the driver
  // cannot read the rows' last TLS record, and the acknowledgement of the
  // cancel. So the gauge reached the server when the stall is reached.
  const stall = new StallAfter({
    stream: 'downstream',
    bytes: bytes.received - 1,
  });
  const stalled = proxy.add(stall);
  const sent = pooled.bytesRead;
  const ended = once(pooled, 'end');
  const gauge = session.rowCounts({ signal: stop.signal }).then(
    () => assert.fail('the gauge answered'),
    (error: unknown) => error,
  );

  await stall.reached;
  // The check and the gauge reached the server.
  assert.equal(pooled.bytesRead - sent, bytes.sent);
  stop.abort(reason);
  const stopped = await gauge;
  // The driver ended the connection whose cancel it gave up on. The hop
  // holds the end of the server's side, so the socket stays half open.
  await ended;
  stalled[Symbol.dispose]();
  const counts = await session.rowCounts();

  assert.equal(stopped, reason);
  assert.deepEqual(counts, new Map([['[dbo].[notes]', '2']]));
});

test('a request error that the driver gave before the server ran anything stays as it is, and one whose connection was reset under it means the server cannot be reached', () => {
  // The errors that mssql makes when it rejects a value that a parameter's
  // type does not accept, before it sends the batch (lib/tedious/request.js,
  // new RequestError(e, 'EPARAM')), and when the socket of a request is
  // reset: a RequestError takes the code of the error that it wraps, and
  // else its own. The types of mssql list neither code.
  const invalid = new sql.RequestError(
    Object.assign(new TypeError('Invalid string.'), { code: 'EPARAM' }),
  );
  const reset = new sql.RequestError(
    Object.assign(new Error('read ECONNRESET'), { code: 'ECONNRESET' }),
  );

  const [kept, unavailable] = [invalid, reset].map((error) =>
    readError(error, 'test'),
  );

  assert.equal(kept, invalid);
  assert.ok(
    unavailable instanceof SqlServerUnavailableError,
    inspect(unavailable),
  );
  assert.equal(unavailable.cause, reset);
});

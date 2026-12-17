import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { test } from 'node:test';

import { waitFor } from '@zukhruf/testing/async';
import { Postgres } from '@zukhruf/testing/postgres';
import postgres from 'postgres';

import { PostgresDestination } from './index.ts';

const server = new Postgres({ environment: process.env });

// What a statement on a session of url rejected with.
async function rejection(
  url: string,
  statement: (sql: postgres.Sql) => Promise<unknown>,
): Promise<unknown> {
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(url, { max: 1, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  return await statement(sql).then(
    () => assert.fail('the statement ran'),
    (error: unknown) => error,
  );
}

// The code of an error, and its failure type as the destination tells it.
function typed(destination: PostgresDestination, error: unknown) {
  return [
    Error.isError(error) && 'code' in error
      ? String(error.code)
      : String(error),
    destination.failureType(error),
  ];
}

test('the Postgres destination calls a server it cannot reach, a session the server ended, a serialization conflict transient, and a lock it could not get and a relation that is not there system', async (t) => {
  await using database = await server.database();
  const url = database.connectionString;
  const destination = new PostgresDestination({ url });
  await using clients = new AsyncDisposableStack();
  const admin = clients.adopt(
    postgres(url, { max: 2, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  await admin`CREATE TABLE notes (id int PRIMARY KEY, n int NOT NULL)`;
  await admin`INSERT INTO notes VALUES (1, 0), (2, 0)`;
  const closed = new URL(url);
  closed.hostname = '127.0.0.1';
  closed.port = '1';

  const refused = await rejection(closed.href, (sql) => sql`SELECT 1`);
  // A statement that runs while the server ends its backend.
  const ended = await rejection(url, async (sql) => {
    const [{ pid } = { pid: 0 }] = await sql<
      { pid: number }[]
    >`SELECT pg_backend_pid() AS pid`;
    await Promise.all([
      sql`SELECT pg_sleep(30)`,
      (async () => {
        await waitFor(
          async () =>
            assert.equal(
              (
                await admin`SELECT 1 FROM pg_stat_activity WHERE pid = ${pid} AND state = 'active'`
              ).length,
              1,
            ),
          { signal: t.signal },
        );
        await admin`SELECT pg_terminate_backend(${pid}, 5000)`;
      })(),
    ]);
  });
  // Two serializable transactions that each read what the other writes:
  // the second to commit cannot be serialized after the first.
  const conflict = await rejection(url, (sql) =>
    sql.begin('ISOLATION LEVEL SERIALIZABLE', async (first) => {
      await first`SELECT n FROM notes WHERE id = 2`;
      await admin.begin('ISOLATION LEVEL SERIALIZABLE', async (second) => {
        await second`SELECT n FROM notes WHERE id = 1`;
        await second`UPDATE notes SET n = 1 WHERE id = 2`;
      });
      await first`UPDATE notes SET n = 1 WHERE id = 1`;
    }),
  );
  // A row that another transaction holds, for a session that waits for a
  // lock at most 10 ms.
  const locked = await rejection(url, (sql) =>
    admin.begin(async (holder) => {
      await holder`SELECT n FROM notes WHERE id = 1 FOR UPDATE`;
      await sql.begin(async (waiter) => {
        await waiter`SET LOCAL lock_timeout = '10ms'`;
        await waiter`SELECT n FROM notes WHERE id = 1 FOR UPDATE`;
      });
    }),
  );
  const missing = await rejection(url, (sql) => sql`SELECT * FROM notez`);

  assert.deepEqual(
    [refused, ended, conflict, locked, missing].map((error) =>
      typed(destination, error),
    ),
    [
      ['ECONNREFUSED', 'transient'],
      ['57P01', 'transient'],
      ['40001', 'transient'],
      ['55P03', 'system'],
      ['42P01', 'system'],
    ],
  );
});

test('the Postgres destination calls a host name that does not resolve, and a resolver that answers to look it up again, transient', async () => {
  // .invalid never resolves (RFC 6761).
  const url = 'postgres://elt@warehouse.invalid:5432/elt';
  const destination = new PostgresDestination({ url });

  const unresolved = await rejection(url, (sql) => sql`SELECT 1`);
  // No resolver answers EAI_AGAIN on demand, so this is the error that Node's
  // lookup gives when the resolver timed out; postgres.js rejects with the
  // lookup's error as it is, as unresolved shows.
  const again = Object.assign(
    new Error('getaddrinfo EAI_AGAIN warehouse.invalid'),
    { code: 'EAI_AGAIN', syscall: 'getaddrinfo' },
  );

  assert.deepEqual(
    [unresolved, again].map((error) => typed(destination, error)),
    [
      ['ENOTFOUND', 'transient'],
      ['EAI_AGAIN', 'transient'],
    ],
  );
});

test('the Postgres destination calls a server with no free connection slot transient, and a bind-parameter count that does not match and a query on a client its host ended system', async () => {
  await using database = await server.database();
  const url = database.connectionString;
  const destination = new PostgresDestination({ url });
  await using clients = new AsyncDisposableStack();
  const admin = clients.adopt(
    postgres(url, { max: 1, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  // Roles belong to the whole server, which other tests share. A role that
  // may hold no connection meets the server's check of its slots at login.
  const role = `slots_${randomUUID().replaceAll('-', '')}`;
  const password = randomUUID();
  await admin.unsafe(
    `CREATE ROLE ${role} LOGIN PASSWORD '${password}' CONNECTION LIMIT 0`,
  );
  clients.defer(async () => {
    await admin.unsafe(`DROP ROLE ${role}`);
  });
  const limited = new URL(url);
  limited.username = role;
  limited.password = password;
  // postgres.js tries a connection that met 53300 again until its connect
  // timeout, 1 s here, and then rejects with that error.
  const full = clients.adopt(
    postgres(limited.href, { max: 1, connect_timeout: 1, onnotice: () => {} }),
    (sql) => sql.end(),
  );

  const noSlot = await full`SELECT 1`.then(
    () => assert.fail('the statement ran'),
    (error: unknown) => error,
  );
  const mismatch = await rejection(url, (sql) =>
    sql.unsafe('select $1::int + $2::int', [1]),
  );
  const ended = await rejection(url, async (sql) => {
    await sql.end();
    await sql`SELECT 1`;
  });

  assert.deepEqual(
    [noSlot, mismatch, ended].map((error) => typed(destination, error)),
    [
      ['53300', 'transient'],
      ['08P01', 'system'],
      ['CONNECTION_ENDED', 'system'],
    ],
  );
});

import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { test } from 'node:test';

import { SemaphoreSlim } from '@zukhruf/async';
import { Postgres } from '@zukhruf/testing/postgres';
import postgres from 'postgres';

import { Connection, Copy, IterableSource, Pipeline } from '@eltjs/elt';

import {
  PostgresDestination,
  PostgresSyncHistory,
  grantReading,
  postgresSession,
} from './index.ts';
import { warehouseDatabases } from './testing/warehouse-databases.ts';

const databases = warehouseDatabases(
  new Postgres({ environment: process.env }),
);

test('a role that the host grants reading reads the positions of the database, and the database as of one, with its own session', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = clients.adopt(
    postgres(url, { max: 1, onnotice: () => {} }),
    (client) => client.end(),
  );
  // Roles belong to the whole server, which other tests share.
  const role = `reader_${randomUUID().replaceAll('-', '')}`;
  const password = randomUUID();
  await sql.unsafe(`
    CREATE ROLE ${role} LOGIN PASSWORD '${password}';
    GRANT USAGE ON SCHEMA marts TO ${role};
    ALTER DEFAULT PRIVILEGES IN SCHEMA marts GRANT SELECT ON TABLES TO ${role};
  `);
  clients.defer(async () => {
    await sql.unsafe(`DROP OWNED BY ${role}; DROP ROLE ${role}`);
  });
  const reader = new URL(url);
  reader.username = role;
  reader.password = password;
  const readings = new PostgresDestination({ url: reader.href });
  const source = new IterableSource({
    identity: 'notes',
    streams: {
      notes: {
        description: 'One note.',
        jsonSchema: {
          type: 'object',
          description: 'A note.',
          properties: { id: { type: 'string', description: 'Note id.' } },
          required: ['id'],
        },
        primaryKey: ['id'],
        snapshot: () => [{ id: 'n1' }],
      },
    },
  });
  const destination = new PostgresDestination({ url });
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url }),
    connections: [
      new Connection({
        name: 'notes',
        source,
        destination,
        steps: [new Copy(source.streams.notes, destination.table('notes'))],
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
  await pipeline.run();
  const refused = await readings.positions().then(
    () => 'read',
    (error: unknown) => (Error.isError(error) ? error.message : String(error)),
  );

  await grantReading(postgresSession(sql), role);
  await pipeline.run();
  const positions = await readings.positions();
  const reading = await readings.reading();
  if ('expired' in reading) throw new Error(reading.expired);
  await using _reading = reading;

  assert.match(refused, /permission denied/);
  assert.ok(Array.isArray(positions));
  assert.ok(positions.length > 0);
  assert.deepEqual(
    [...(await reading.sql`SELECT id FROM marts.notes`)],
    [{ id: 'n1' }],
  );
});

test('a role whose name holds a double quote and a space reads the positions once the host grants it reading', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = clients.adopt(
    postgres(url, { max: 1, onnotice: () => {} }),
    (client) => client.end(),
  );
  // Roles belong to the whole server, which other tests share.
  const role = `reader "${randomUUID().replaceAll('-', '')}"`;
  const quoted = `"${role.replaceAll('"', '""')}"`;
  const password = randomUUID();
  await sql.unsafe(`CREATE ROLE ${quoted} LOGIN PASSWORD '${password}'`);
  clients.defer(async () => {
    await sql.unsafe(`DROP OWNED BY ${quoted}; DROP ROLE ${quoted}`);
  });
  const reader = new URL(url);
  reader.username = role;
  reader.password = password;
  const source = new IterableSource({
    identity: 'notes',
    streams: {
      notes: {
        description: 'One note.',
        jsonSchema: {
          type: 'object',
          description: 'A note.',
          properties: { id: { type: 'string', description: 'Note id.' } },
          required: ['id'],
        },
        primaryKey: ['id'],
        snapshot: () => [{ id: 'n1' }],
      },
    },
  });
  const destination = new PostgresDestination({ url });
  await new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url }),
    connections: [
      new Connection({
        name: 'notes',
        source,
        destination,
        steps: [new Copy(source.streams.notes, destination.table('notes'))],
      }),
    ],
    admission: new SemaphoreSlim(1),
  }).run();

  await grantReading(postgresSession(sql), role);
  const positions = await new PostgresDestination({
    url: reader.href,
  }).positions();

  assert.ok(Array.isArray(positions));
  assert.ok(positions.length > 0);
});

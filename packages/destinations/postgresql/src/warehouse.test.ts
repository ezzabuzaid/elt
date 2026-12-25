import assert from 'node:assert/strict';
import { test } from 'node:test';

import { SemaphoreSlim } from '@zukhruf/async';
import { SchemaDriftError } from '@zukhruf/schema-drift';
import { Postgres } from '@zukhruf/testing/postgres';
import postgres from 'postgres';

import { Connection, Copy, IterableSource, Pipeline } from '@eltjs/elt';

import {
  PostgresDestination,
  PostgresSyncHistory,
  postgresSession,
  warehouse,
} from './index.ts';

const databases = new Postgres({ environment: process.env });

test('a pass into a database where the host applied no warehouse declaration fails with SchemaDriftError and makes nothing, and passes once the host applies it', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = clients.adopt(
    postgres(url, { max: 1, onnotice: () => {} }),
    (client) => client.end(),
  );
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

  const refused = await pipeline.run().then(
    () => assert.fail('the run succeeded'),
    (error: unknown) => error,
  );
  const schemas = await sql<{ name: string }[]>`
    SELECT nspname AS name FROM pg_namespace WHERE nspname IN ('_warehouse', 'marts')`;
  await warehouse.apply(postgresSession(sql), { rows: 'replace' });
  await pipeline.run();

  assert.ok(refused instanceof SchemaDriftError, String(refused));
  assert.ok(
    refused.objects.some(
      ({ name, drift }) =>
        name === '_warehouse.sync_attempts' && drift === 'missing',
    ),
    JSON.stringify(refused.objects),
  );
  assert.deepEqual([...schemas], []);
  assert.deepEqual(
    [...(await sql`SELECT id FROM marts.notes`)],
    [{ id: 'n1' }],
  );
});

test('a warehouse without the table of the shapes fails each pass until the host applies the declaration again, which keeps the rows of its targets', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = clients.adopt(
    postgres(url, { max: 1, onnotice: () => {} }),
    (client) => client.end(),
  );
  const notes = [{ id: 'n1' }];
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
        snapshot: () => notes,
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
  const stored = async () => [
    ...(await sql`SELECT id FROM marts.notes ORDER BY id`),
  ];
  await warehouse.apply(postgresSession(sql), { rows: 'keep' });
  await pipeline.run();
  // The view marts.catalog reads the table, so it goes too.
  await sql`DROP TABLE _warehouse._elt_shapes CASCADE`;
  notes.push({ id: 'n2' });

  const refused = await pipeline.run().then(
    () => assert.fail('the run succeeded'),
    (error: unknown) => error,
  );
  await warehouse.apply(postgresSession(sql), { rows: 'keep' });
  const kept = await stored();
  await pipeline.run();

  assert.ok(refused instanceof SchemaDriftError, String(refused));
  assert.ok(
    refused.objects.some(
      ({ name, drift }) =>
        name === '_warehouse._elt_shapes' && drift === 'missing',
    ),
    JSON.stringify(refused.objects),
  );
  assert.deepEqual(kept, [{ id: 'n1' }]);
  assert.deepEqual(await stored(), [{ id: 'n1' }, { id: 'n2' }]);
});

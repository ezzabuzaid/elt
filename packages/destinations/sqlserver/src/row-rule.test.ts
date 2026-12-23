import assert from 'node:assert/strict';

import { SemaphoreSlim } from '@zukhruf/async';
import { test } from '@zukhruf/parameterized-test';
import { SqlServer } from '@zukhruf/testing/sqlserver';

import {
  Connection,
  Copy,
  IterableSource,
  Pipeline,
  RowRule,
} from '@eltjs/elt';
import { SqlServerDatabase } from '@eltjs/sdk-microsoft-sql-server';

import {
  ComputedDataset,
  SqlServerDestination,
  type SqlServerLogin,
  SqlServerSyncHistory,
  View,
  warehouse,
} from './index.ts';

const sqlServer = new SqlServer({ environment: process.env });

test('a RowRule gets the bigint columns of a loaded table and of a view as numbers', async () => {
  await using database = await sqlServer.database();
  const login: SqlServerLogin = {
    server: database.host,
    port: database.port,
    database: database.database,
    user: database.user,
    password: database.password,
    trustServerCertificate: true,
  };
  await using admin = new SqlServerDatabase(login).dataSource();
  await admin.query(
    `ALTER DATABASE [${database.database}] SET ALLOW_SNAPSHOT_ISOLATION ON; ALTER DATABASE [${database.database}] SET READ_COMMITTED_SNAPSHOT ON WITH ROLLBACK IMMEDIATE`,
    {},
  );
  await warehouse.apply(admin, { rows: 'keep' });
  const destination = new SqlServerDestination({ login });
  const source = new IterableSource({
    identity: 'files',
    streams: {
      files: {
        description: 'The files.',
        jsonSchema: {
          type: 'object',
          description: 'A file.',
          properties: {
            id: { type: 'integer', description: 'File id.' },
            size: { type: 'integer', description: 'The bytes of the file.' },
          },
          required: ['id', 'size'],
        },
        primaryKey: ['id'],
        snapshot: () => [
          { id: 1, size: 0 },
          { id: 2, size: Number.MAX_SAFE_INTEGER },
        ],
      },
    },
  });
  const table = destination.table('files');
  const view = new View({
    into: destination,
    name: 'negatives',
    description: 'Each file, with its id and its bytes below zero.',
    columns: { id: 'The file.', size: 'Its bytes, below zero.' },
    sql: 'SELECT -id AS id, -size AS size FROM files',
  });
  const sizes = new Map<unknown, unknown>();
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SqlServerSyncHistory({ login }),
    connections: [
      new Connection({
        name: 'files',
        source,
        destination,
        steps: [new Copy(source.streams.files, table)],
      }),
    ],
    derived: [
      view,
      new ComputedDataset({
        into: destination,
        name: 'sizes',
        description: 'The size of each file, as text.',
        from: [table, view],
        compute: new RowRule({
          madeBy: 'size 1',
          key: { name: 'id', description: 'The file.', columns: ['id'] },
          reads: { id: 'integer', size: 'integer' },
          output: { text: { type: 'text', description: 'The size.' } },
          compute: ({ id, size }) => {
            sizes.set(id, size);
            return { value: { text: size.toFixed(0) } };
          },
        }),
      }),
    ],
    admission: new SemaphoreSlim(1),
  });

  await pipeline.run();

  const rows = await admin.query('SELECT [id] FROM marts.sizes', {});
  assert.deepEqual(
    { sizes, keys: rows.map(({ id }) => id).toSorted() },
    {
      sizes: new Map([
        [1, 0],
        [2, Number.MAX_SAFE_INTEGER],
        [-1, 0],
        [-2, Number.MIN_SAFE_INTEGER],
      ]),
      keys: ['-1', '-2', '1', '2'],
    },
  );
});

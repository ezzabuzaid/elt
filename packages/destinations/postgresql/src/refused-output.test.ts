import assert from 'node:assert/strict';
import { test } from 'node:test';

import { SemaphoreSlim } from '@zukhruf/async';
import { Postgres } from '@zukhruf/testing/postgres';
import postgres from 'postgres';

import {
  Connection,
  Copy,
  IterableSource,
  type LoadedRow,
  Pipeline,
  Rule,
  type RuleResult,
  type RuleValues,
} from '@eltjs/elt';

import {
  ComputedDataset,
  PostgresDestination,
  PostgresSyncHistory,
} from './index.ts';
import { warehouseDatabases } from './testing/warehouse-databases.ts';

const databases = warehouseDatabases(
  new Postgres({ environment: process.env }),
);

const written = {
  text: { type: 'text', description: 'The text of the ref.' },
} as const;

// A rule whose key for the ref "broken" holds a NUL character, which a
// Postgres text column cannot hold, beside refs whose keys it can.
class NulKey extends Rule<string, typeof written, readonly ['ref']> {
  override readonly key = { name: 'ref', description: 'The ref.' };
  override readonly output = written;
  override readonly batch = 100;
  override readonly concurrency = 1;
  override readonly reads = ['ref'] as const;

  override read(row: LoadedRow<'ref'>) {
    if (typeof row.ref !== 'string') return null;
    return {
      key: row.ref === 'broken' ? 'bro\0ken' : row.ref,
      input: row.ref,
    };
  }

  override async identity() {
    return 'nul-key-1';
  }

  override async fingerprint() {
    return 'nul-key-1';
  }

  override async compute(
    inputs: readonly string[],
  ): Promise<readonly RuleResult<RuleValues<typeof written>>[]> {
    return inputs.map((input) => ({ value: { text: `text of ${input}` } }));
  }
}

test('an output whose key Postgres refuses fails alone with the error of Postgres, and the other outputs of its batch are computed', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = clients.adopt(
    postgres(url, { max: 1, onnotice: () => {} }),
    (client) => client.end(),
  );
  const source = new IterableSource({
    identity: 'refs',
    streams: {
      items: {
        description: 'The items of the test.',
        jsonSchema: {
          type: 'object',
          description: 'An item naming a ref.',
          properties: {
            id: { type: 'string', description: 'Item id.' },
            ref: { type: 'string', description: 'The ref.' },
          },
          required: ['id', 'ref'],
        },
        primaryKey: ['id'],
        snapshot: () => [
          { id: '1', ref: 'a' },
          { id: '2', ref: 'broken' },
          { id: '3', ref: 'c' },
        ],
      },
    },
  });
  const destination = new PostgresDestination({ url });
  const items = destination.table('items');

  await new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url }),
    connections: [
      new Connection({
        name: 'refs',
        source,
        destination,
        steps: [new Copy(source.streams.items, items)],
      }),
    ],
    derived: [
      new ComputedDataset({
        into: destination,
        name: 'ref_text',
        description: 'The text of each ref an item names.',
        from: [items],
        compute: new NulKey(),
      }),
    ],
    admission: new SemaphoreSlim(1),
  }).run();

  assert.deepEqual(
    {
      rows: [
        ...(await sql`SELECT ref, status, text, error FROM _warehouse.raw_ref_text ORDER BY ref`),
      ],
      status: [
        ...(await sql`
          SELECT state, computed::int, failed::int, pending::int, error
          FROM marts.derived_status WHERE dataset = 'marts.ref_text'`),
      ],
    },
    {
      rows: [
        { ref: 'a', status: 'computed', text: 'text of a', error: null },
        {
          ref: 'broken',
          status: 'failed',
          text: null,
          error:
            'unsupported Unicode escape sequence: \\u0000 cannot be converted to text.',
        },
        { ref: 'c', status: 'computed', text: 'text of c', error: null },
      ],
      status: [
        { state: 'current', computed: 2, failed: 1, pending: 0, error: null },
      ],
    },
  );
});

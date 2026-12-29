import assert from 'node:assert/strict';
import { test } from 'node:test';

import { SemaphoreSlim } from '@zukhruf/async';
import { Postgres } from '@zukhruf/testing/postgres';
import postgres from 'postgres';

import {
  Claim,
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

// A rule whose text, and whose error for the ref "broken", hold a NUL
// character, as the text a parser extracts from a file can.
class NulText extends Rule<string, typeof written, readonly ['ref']> {
  override readonly key = { name: 'ref', description: 'The ref.' };
  override readonly output = written;
  override readonly batch = 100;
  override readonly concurrency = 1;
  override readonly reads = ['ref'] as const;

  override read(row: LoadedRow<'ref'>) {
    return typeof row.ref === 'string'
      ? { key: row.ref, input: row.ref }
      : null;
  }

  override async identity() {
    return 'nul-text-1';
  }

  override async fingerprint() {
    return 'nul-text-1';
  }

  override async compute(
    inputs: readonly string[],
  ): Promise<readonly RuleResult<RuleValues<typeof written>>[]> {
    return inputs.map((input) =>
      input === 'broken'
        ? { error: 'bad\0input' }
        : { value: { text: `${input}\0b` } },
    );
  }
}

const client = (url: string, clients: AsyncDisposableStack) =>
  clients.adopt(postgres(url, { max: 1, onnotice: () => {} }), (sql) =>
    sql.end(),
  );

test('a computed output whose text and error hold a NUL character is stored without it, and a refresh that makes the same output again leaves the row in its commit', async (t) => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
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
        ],
      },
    },
  });
  const destination = new PostgresDestination({ url });
  const items = destination.table('items');
  const connections = [
    new Connection({
      name: 'refs',
      source,
      destination,
      steps: [new Copy(source.streams.items, items)],
    }),
  ];
  const dataset = new ComputedDataset({
    into: destination,
    name: 'ref_text',
    description: 'The text of each ref an item names.',
    from: [items],
    compute: new NulText(),
  });
  await new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url }),
    connections,
    derived: [dataset],
    admission: new SemaphoreSlim(1),
  }).run();
  const stored = async () => [
    ...(await sql`SELECT ref, status, text, error, committed_in FROM _warehouse.raw_ref_text ORDER BY ref`),
  ];
  const first = await stored();

  const catalog = await source.discover({ signal: t.signal });
  await dataset.refresh({
    copies: connections.flatMap(
      (connection) => connection.configure(catalog).configured,
    ),
    clock: globalThis,
    trigger: {
      kind: 'commit',
      tried: new Set(),
      claim: new Claim({ dataset: dataset.name, held: [] }),
      leavesForeignRow: () => {},
    },
  });

  assert.deepEqual(
    {
      rows: first.map(({ committed_in: _, ...row }) => ({ ...row })),
      again: await stored(),
      status: [
        ...(await sql`
          SELECT state, computed::int, failed::int, pending::int
          FROM marts.derived_status WHERE dataset = 'marts.ref_text'`),
      ],
    },
    {
      rows: [
        { ref: 'a', status: 'computed', text: 'ab', error: null },
        { ref: 'broken', status: 'failed', text: null, error: 'badinput' },
      ],
      again: first,
      status: [{ state: 'current', computed: 1, failed: 1, pending: 0 }],
    },
  );
});

test('a stream row whose text field, and whose strings and keys three levels down in a nested field, hold a NUL character loads without it', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const source = new IterableSource({
    identity: 'pages',
    streams: {
      pages: {
        description: 'The pages of the test.',
        jsonSchema: {
          type: 'object',
          description: 'A page.',
          properties: {
            id: { type: 'string', description: 'Page id.' },
            title: { type: 'string', description: 'The title.' },
            copies: {
              type: 'array',
              description: 'The language copies of the page.',
              items: {
                type: 'object',
                properties: {
                  languages: {
                    type: 'array',
                    description: 'The languages.',
                    items: { type: 'string' },
                  },
                  metadata: {
                    type: 'object',
                    description: 'What the page says of the copy.',
                  },
                },
                required: ['languages', 'metadata'],
              },
            },
          },
          required: ['id', 'title', 'copies'],
        },
        primaryKey: ['id'],
        snapshot: () => [
          {
            id: '1',
            title: 'a\0b',
            copies: [{ languages: ['e\0n'], metadata: { 'no\0te': ['x\0y'] } }],
          },
        ],
      },
    },
  });
  const destination = new PostgresDestination({ url });

  await new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url }),
    connections: [
      new Connection({
        name: 'pages',
        source,
        destination,
        steps: [new Copy(source.streams.pages, destination.table('pages'))],
      }),
    ],
    admission: new SemaphoreSlim(1),
  }).run();

  assert.deepEqual(
    [...(await sql`SELECT id, title, copies FROM marts.pages`)],
    [
      {
        id: '1',
        title: 'ab',
        copies: [{ languages: ['en'], metadata: { note: ['xy'] } }],
      },
    ],
  );
});

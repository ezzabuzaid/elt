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
  UniformRule,
} from '@eltjs/elt';

import {
  ComputedDataset,
  PostgresDestination,
  PostgresSyncHistory,
  View,
  readDerivedStatus,
} from './index.ts';
import { warehouseDatabases } from './testing/warehouse-databases.ts';

const server = new Postgres({ environment: process.env });
const databases = warehouseDatabases(server);

const loud = { loud: { type: 'text', description: 'The id, loud.' } } as const;

// A rule that refuses each input in failing.
class Shout extends UniformRule<string, typeof loud, readonly ['id']> {
  readonly failing = new Set<string>();
  override readonly key = { name: 'id', description: 'The note.' };
  override readonly output = loud;
  override readonly batch = 10;
  override readonly concurrency = 1;
  override readonly reads = ['id'] as const;

  override read({ id }: LoadedRow<'id'>) {
    return { key: String(id), input: String(id) };
  }

  override async madeBy() {
    return 'shout-1';
  }

  override async compute(inputs: readonly string[]) {
    return inputs.map((id) =>
      this.failing.has(id)
        ? { error: `the model refused ${id}` }
        : { value: { loud: id.toUpperCase() } },
    );
  }
}

// The pipeline of two notes, the view chosen over them and the computed
// dataset shouted, which rule makes from each note.
function notesPipeline(url: string, rule: Shout) {
  const source = new IterableSource({
    identity: 'notes',
    streams: {
      notes: {
        description: 'Two notes.',
        jsonSchema: {
          type: 'object',
          description: 'A note.',
          properties: { id: { type: 'string', description: 'Note id.' } },
          required: ['id'],
        },
        primaryKey: ['id'],
        snapshot: () => [{ id: 'a' }, { id: 'b' }],
      },
    },
  });
  const destination = new PostgresDestination({ url });
  const table = destination.table('notes');
  return new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url }),
    connections: [
      new Connection({
        name: 'notes',
        source,
        destination,
        steps: [new Copy(source.streams.notes, table)],
      }),
    ],
    derived: [
      new ComputedDataset({
        into: destination,
        name: 'shouted',
        description: 'Each note, loud.',
        from: [table],
        compute: rule,
      }),
      new View({
        into: destination,
        name: 'chosen',
        description: 'The chosen notes.',
        columns: { id: 'Note id.' },
        sql: 'SELECT id FROM notes',
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
}

test('readDerivedStatus gives a current view and a current computed dataset, by name, as complete, the computed one with its counts and the fingerprint of its rule', async () => {
  await using database = await databases.database();
  await using sql = postgres(database.connectionString, { max: 1 });

  await notesPipeline(database.connectionString, new Shout()).run();

  const stored = await sql<{ as_of: Date }[]>`
    SELECT as_of FROM marts.derived_status ORDER BY dataset`;
  assert.deepEqual(await readDerivedStatus(database.connectionString), {
    complete: true,
    datasets: [
      {
        dataset: 'marts.chosen',
        kind: 'view',
        state: 'current',
        complete: true,
        asOf: stored[0]?.as_of.toISOString(),
        error: null,
      },
      {
        dataset: 'marts.shouted',
        kind: 'computed',
        state: 'current',
        complete: true,
        asOf: stored[1]?.as_of.toISOString(),
        error: null,
        inputs: 2,
        computed: 2,
        empty: 0,
        failed: 0,
        pending: 0,
        rule: 'shout-1',
      },
    ],
  });
});

test('readDerivedStatus gives a computed dataset whose rule failed on one row as current and not complete, and leaves out a view that was dropped', async () => {
  await using database = await databases.database();
  await using sql = postgres(database.connectionString, { max: 1 });
  const rule = new Shout();
  rule.failing.add('b');
  await notesPipeline(database.connectionString, rule).run();
  await sql`DROP VIEW marts.chosen`;

  const { complete, datasets } = await readDerivedStatus(
    database.connectionString,
  );

  assert.deepEqual(
    { complete, datasets: datasets.map(({ asOf: _, ...status }) => status) },
    {
      complete: false,
      datasets: [
        {
          dataset: 'marts.shouted',
          kind: 'computed',
          state: 'current',
          complete: false,
          error: null,
          inputs: 2,
          computed: 1,
          empty: 0,
          failed: 1,
          pending: 0,
          rule: 'shout-1',
        },
      ],
    },
  );
});

test('readDerivedStatus is not complete and has no datasets for a database where the host applied no warehouse, for one whose warehouse no run used, and for one whose derived_status is of a version with no rule', async () => {
  await using bare = await server.database();
  await using unused = await databases.database();
  await using former = await databases.database();
  await using sql = postgres(former.connectionString, { max: 1 });
  await notesPipeline(former.connectionString, new Shout()).run();
  await sql.unsafe(
    'DROP VIEW marts.derived_status; ALTER TABLE _warehouse.derived_status DROP COLUMN rule; CREATE VIEW marts.derived_status AS SELECT * FROM _warehouse.derived_status',
  );

  assert.deepEqual(
    [
      await readDerivedStatus(bare.connectionString),
      await readDerivedStatus(unused.connectionString),
      await readDerivedStatus(former.connectionString),
    ],
    [
      { complete: false, datasets: [] },
      { complete: false, datasets: [] },
      { complete: false, datasets: [] },
    ],
  );
});

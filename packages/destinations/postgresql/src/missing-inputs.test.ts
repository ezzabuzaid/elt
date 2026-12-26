import assert from 'node:assert/strict';
import { test } from 'node:test';

import { SemaphoreSlim } from '@zukhruf/async';
import { Postgres } from '@zukhruf/testing/postgres';
import postgres from 'postgres';

import {
  Catalog,
  Connection,
  Copy,
  type CopyConfiguration,
  type CopyOutcome,
  type LoadedRow,
  Pipeline,
  PipelineError,
  Source,
  Stream,
  UniformRule,
  type Upstream,
} from '@eltjs/elt';

import {
  ComputedDataset,
  PostgresDestination,
  PostgresSyncHistory,
  type PostgresTable,
  View,
} from './index.ts';
import { warehouseDatabases } from './testing/warehouse-databases.ts';

const databases = warehouseDatabases(
  new Postgres({ environment: process.env }),
);

// Notes with ids, one full-refresh stream. While it is down, the source cannot
// describe its streams, as of a store that is not there; while it is
// unreadable, each read of it fails.
class Notes extends Source {
  readonly identity: string;
  state: 'up' | 'down' | 'unreadable' = 'up';
  ids: readonly string[];
  readonly notes: Stream;
  protected readonly catalog: Catalog;

  constructor(name: string, ids: readonly string[]) {
    super();
    this.identity = name;
    this.ids = ids;
    this.notes = new Stream({
      name,
      jsonSchema: {
        type: 'object',
        description: 'A note.',
        properties: { id: { type: 'string', description: 'Note id.' } },
        required: ['id'],
      },
      primaryKey: ['id'],
      supportedSyncModes: ['full_refresh'],
    });
    this.catalog = new Catalog([this.notes]);
  }

  override async discover(): Promise<Catalog> {
    if (this.state === 'down') throw new Error('the store is not there');
    return this.catalog;
  }

  override coverage() {
    return { description: 'test', selection: {} };
  }

  override async upstream(): Promise<Upstream> {
    return { kind: 'live' };
  }

  // No test watches: each runs the pipeline itself.
  override changeSignals() {
    return [];
  }

  protected override async open() {
    return new AsyncDisposableStack();
  }

  protected override async *extract(configuration: CopyConfiguration) {
    if (this.state === 'unreadable') throw new Error('the store is gone');
    for (const id of this.ids)
      yield { stream: configuration.stream.name, data: { id } };
  }
}

const loud = { loud: { type: 'text', description: 'The id, loud.' } } as const;

// A rule that a call pays for: it keeps each input it was asked for.
class Shout extends UniformRule<string, typeof loud, readonly ['id']> {
  readonly paid: string[] = [];
  override readonly key = { name: 'id', description: 'The note.' };
  override readonly output = loud;
  override readonly batch = 10;
  override readonly concurrency = 1;
  override readonly reads = ['id'] as const;

  override read({ id }: LoadedRow<'id'>) {
    return { key: String(id), input: String(id) };
  }

  override async madeBy() {
    return 'shout';
  }

  override async compute(inputs: readonly string[]) {
    this.paid.push(...inputs);
    return inputs.map((id) => ({ value: { loud: id.toUpperCase() } }));
  }
}

// The connection of a source, which copies its notes into the table of its
// name.
function loading(source: Notes, destination: PostgresDestination) {
  const table = destination.table(source.identity);
  return {
    table,
    connection: new Connection({
      name: source.identity,
      source,
      destination,
      steps: [new Copy(source.notes, table)],
    }),
  };
}

// The copies that a rejected run names, each with its failures.
const failedCopies = async (run: Promise<unknown>) => {
  const error = await run.then(
    () => assert.fail('the run resolved'),
    (error: unknown) => error,
  );
  assert.ok(error instanceof PipelineError, String(error));
  return error.results
    .filter(({ failures }) => failures.length > 0)
    .map(({ copy, failures }: CopyOutcome<PostgresTable>) => [
      copy.to.name,
      ...failures.map(({ error }) =>
        Error.isError(error) ? error.message : String(error),
      ),
    ]);
};

const outputs = async (sql: postgres.Sql) =>
  (
    await sql<{ loud: string }[]>`SELECT loud FROM marts.shouted ORDER BY loud`
  ).map(({ loud }) => loud);

const states = async (sql: postgres.Sql) =>
  (
    await sql<{ dataset: string; state: string }[]>`
      SELECT dataset, state FROM marts.derived_status ORDER BY dataset`
  ).map(({ dataset, state }) => [dataset, state]);

test('a computed dataset keeps its outputs while the source of its table cannot describe its streams, and pays no rule again once the source is back', async () => {
  await using database = await databases.database();
  const url = database.connectionString;
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(postgres(url, { max: 1 }), (sql) => sql.end());
  const destination = new PostgresDestination({ url });
  const source = new Notes('notes', ['a', 'b']);
  const { table, connection } = loading(source, destination);
  const compute = new Shout();
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url }),
    admission: new SemaphoreSlim(1),
    connections: [connection],
    derived: [
      new ComputedDataset({
        into: destination,
        name: 'shouted',
        description: 'Each note, loud.',
        from: [table],
        compute,
      }),
    ],
  });
  await pipeline.run();

  source.state = 'down';
  const failed = await failedCopies(pipeline.run());
  const meanwhile = {
    outputs: await outputs(sql),
    status: (
      await sql`SELECT state, inputs::int FROM marts.derived_status`
    ).map((row) => ({ ...row })),
  };
  source.state = 'up';
  await pipeline.run();

  assert.deepEqual(
    { failed, meanwhile, outputs: await outputs(sql), paid: compute.paid },
    {
      failed: [['notes', 'the store is not there']],
      meanwhile: {
        outputs: ['A', 'B'],
        status: [{ state: 'current', inputs: 2 }],
      },
      outputs: ['A', 'B'],
      paid: ['a', 'b'],
    },
  );
});

test('a computed dataset over a view that waits again waits with the outputs it made, and pays no rule again once the view is back', async () => {
  await using database = await databases.database();
  const url = database.connectionString;
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(postgres(url, { max: 1 }), (sql) => sql.end());
  const destination = new PostgresDestination({ url });
  const notes = new Notes('notes', ['a', 'b']);
  const extras = new Notes('extras', ['x']);
  const connections = [notes, extras].map(
    (source) => loading(source, destination).connection,
  );
  const compute = new Shout();
  // A new declaration of the view reads a table that no pass loaded yet.
  const reading = (query: string) => {
    const view = new View({
      into: destination,
      name: 'chosen',
      description: 'The chosen notes.',
      columns: { id: 'Note id.' },
      sql: query,
    });
    return new Pipeline({
      clock: globalThis,
      history: new PostgresSyncHistory({ url }),
      admission: new SemaphoreSlim(1),
      connections,
      derived: [
        view,
        new ComputedDataset({
          into: destination,
          name: 'shouted',
          description: 'Each chosen note, loud.',
          from: [view],
          compute,
        }),
      ],
    });
  };
  extras.state = 'unreadable';
  await assert.rejects(reading('SELECT id FROM notes').run(), PipelineError);
  const joined = reading(
    'SELECT id FROM notes WHERE EXISTS (SELECT 1 FROM extras)',
  );

  const failed = await failedCopies(joined.run());
  const meanwhile = { outputs: await outputs(sql), states: await states(sql) };
  extras.state = 'up';
  await joined.run();

  assert.deepEqual(
    {
      failed,
      meanwhile,
      outputs: await outputs(sql),
      states: await states(sql),
      paid: compute.paid,
    },
    {
      failed: [['extras', 'the store is gone']],
      meanwhile: {
        outputs: ['A', 'B'],
        states: [
          ['marts.chosen', 'waiting'],
          ['marts.shouted', 'waiting'],
        ],
      },
      outputs: ['A', 'B'],
      states: [
        ['marts.chosen', 'current'],
        ['marts.shouted', 'current'],
      ],
      paid: ['a', 'b'],
    },
  );
});

test('a view over the raw table of a computed dataset that waits for its first input waits too, and the run rejects with the PipelineError that names the copy', async () => {
  await using database = await databases.database();
  const url = database.connectionString;
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(postgres(url, { max: 1 }), (sql) => sql.end());
  const destination = new PostgresDestination({ url });
  const source = new Notes('notes', ['a']);
  const { table, connection } = loading(source, destination);
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url }),
    admission: new SemaphoreSlim(1),
    connections: [connection],
    derived: [
      new ComputedDataset({
        into: destination,
        name: 'shouted',
        description: 'Each note, loud.',
        from: [table],
        compute: new Shout(),
      }),
      new View({
        into: destination,
        name: 'chosen',
        description: 'The loud notes.',
        columns: { loud: 'The id, loud.' },
        sql: 'SELECT loud FROM _warehouse.raw_shouted',
      }),
    ],
  });
  source.state = 'unreadable';

  const failed = await failedCopies(pipeline.run());

  assert.deepEqual(
    { failed, states: await states(sql) },
    {
      failed: [['notes', 'the store is gone']],
      states: [
        ['marts.chosen', 'waiting'],
        ['marts.shouted', 'waiting'],
      ],
    },
  );
});

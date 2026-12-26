import assert from 'node:assert/strict';
import { join } from 'node:path';
import { test } from 'node:test';

import { SemaphoreSlim } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { open } from '@zukhruf/sqlite-open';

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
  SQLiteDestination,
  SQLiteSyncHistory,
  type SQLiteTable,
  View,
} from './index.ts';
import { withWarehouse } from './testing/warehouse.ts';

// Notes with ids, one full-refresh stream. While it is down, the source cannot
// describe its streams, as of a store that is not there; while it is lost, it
// has no stream of the name; while it is unreadable, each read of it fails.
class Notes extends Source {
  readonly identity: string;
  state: 'up' | 'down' | 'lost' | 'unreadable' = 'up';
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
    return this.state === 'lost' ? new Catalog([]) : this.catalog;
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

const file = (folder: string, name = 'data') =>
  withWarehouse(
    new SQLiteDestination({ path: join(folder, `${name}.sqlite`) }),
  );

// The connection of a source, which copies its notes into the table of its
// name.
function loading(source: Notes, destination: SQLiteDestination) {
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

const loadingPipeline = (
  options: Pick<
    ConstructorParameters<
      typeof Pipeline<ReturnType<SQLiteDestination['table']>>
    >[0],
    'connections' | 'derived'
  >,
) =>
  new Pipeline({
    ...options,
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    admission: new SemaphoreSlim(1),
  });

// The copies that a rejected run names, each with its failures.
const failedCopies = async (run: Promise<unknown>) => {
  const error = await run.then(
    () => assert.fail('the run resolved'),
    (error: unknown) => error,
  );
  assert.ok(error instanceof PipelineError, String(error));
  return error.results
    .filter(({ failures }) => failures.length > 0)
    .map(({ copy, failures }: CopyOutcome<SQLiteTable>) => [
      copy.to.name,
      ...failures.map(({ error }) =>
        Error.isError(error) ? error.message : String(error),
      ),
    ]);
};

const read = (path: string, sql: string) => {
  using database = open(path, { readOnly: true });
  return database
    .prepare(sql)
    .all()
    .map((row) => ({ ...row }));
};

const outputs = (path: string) =>
  read(path, 'SELECT loud FROM shouted ORDER BY loud').map(({ loud }) => loud);

const states = (path: string) =>
  read(path, 'SELECT dataset, state FROM derived_status ORDER BY dataset').map(
    ({ dataset, state }) => [dataset, state],
  );

test('a computed dataset keeps its outputs while the source of its table cannot describe its streams, and pays no rule again once the source is back', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-missing-');
  const destination = file(scratch.path);
  const { path } = destination;
  const source = new Notes('notes', ['a', 'b']);
  const { table, connection } = loading(source, destination);
  const compute = new Shout();
  const pipeline = loadingPipeline({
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
    outputs: outputs(path),
    status: read(path, 'SELECT state, inputs FROM derived_status'),
  };
  source.state = 'up';
  await pipeline.run();

  assert.deepEqual(
    { failed, meanwhile, outputs: outputs(path), paid: compute.paid },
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

test('a computed dataset over two tables loses no output while the source of one of them cannot describe its streams', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-missing-');
  const destination = file(scratch.path);
  const notes = new Notes('notes', ['a']);
  const others = new Notes('others', ['b']);
  const [first, second] = [
    loading(notes, destination),
    loading(others, destination),
  ];
  const compute = new Shout();
  const pipeline = loadingPipeline({
    connections: [first.connection, second.connection],
    derived: [
      new ComputedDataset({
        into: destination,
        name: 'shouted',
        description: 'Each note, loud.',
        from: [first.table, second.table],
        compute,
      }),
    ],
  });
  await pipeline.run();
  others.ids = ['b', 'c'];
  notes.state = 'down';

  const failed = await failedCopies(pipeline.run());

  assert.deepEqual(
    { failed, outputs: outputs(destination.path), paid: compute.paid },
    {
      failed: [['notes', 'the store is not there']],
      outputs: ['A', 'B', 'C'],
      paid: ['a', 'b', 'c'],
    },
  );
});

test('a computed dataset over a view that waits again waits with the outputs it made, and pays no rule again once the view is back', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-missing-');
  const destination = file(scratch.path);
  const { path } = destination;
  const notes = new Notes('notes', ['a', 'b']);
  const extras = new Notes('extras', ['x']);
  const connections = [notes, extras].map(
    (source) => loading(source, destination).connection,
  );
  const compute = new Shout();
  // A new declaration of the view reads a table that no pass loaded yet.
  const reading = (sql: string) => {
    const view = new View({
      into: destination,
      name: 'chosen',
      description: 'The chosen notes.',
      columns: { id: 'Note id.' },
      sql,
    });
    return loadingPipeline({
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
  const meanwhile = { outputs: outputs(path), states: states(path) };
  extras.state = 'up';
  await joined.run();

  assert.deepEqual(
    {
      failed,
      meanwhile,
      outputs: outputs(path),
      states: states(path),
      paid: compute.paid,
    },
    {
      failed: [['extras', 'the store is gone']],
      meanwhile: {
        outputs: ['A', 'B'],
        states: [
          ['chosen', 'waiting'],
          ['shouted', 'waiting'],
        ],
      },
      outputs: ['A', 'B'],
      states: [
        ['chosen', 'current'],
        ['shouted', 'current'],
      ],
      paid: ['a', 'b'],
    },
  );
});

test('a stream that its source no longer has fails its copy alone while a computed dataset reads its table, and the other connection loads', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-missing-');
  const destination = file(scratch.path);
  const notes = new Notes('notes', ['a']);
  const others = new Notes('others', ['b']);
  const [first, second] = [
    loading(notes, destination),
    loading(others, destination),
  ];
  const compute = new Shout();
  const pipeline = loadingPipeline({
    connections: [first.connection, second.connection],
    derived: [
      new ComputedDataset({
        into: destination,
        name: 'shouted',
        description: 'Each note, loud.',
        from: [first.table],
        compute,
      }),
    ],
  });
  await pipeline.run();
  notes.state = 'lost';
  others.ids = ['b', 'c'];

  const failed = await failedCopies(pipeline.run());

  assert.deepEqual(
    {
      failed,
      others: read(destination.path, 'SELECT id FROM others ORDER BY id'),
      outputs: outputs(destination.path),
      paid: compute.paid,
    },
    {
      failed: [['notes', 'Unknown stream: notes']],
      others: [{ id: 'b' }, { id: 'c' }],
      outputs: ['A'],
      paid: ['a'],
    },
  );
});

test('a first run whose source cannot describe its streams rejects with the PipelineError that names the copy, and a view over its table waits', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-missing-');
  const destination = file(scratch.path);
  const source = new Notes('notes', ['a']);
  source.state = 'down';
  const pipeline = loadingPipeline({
    connections: [loading(source, destination).connection],
    derived: [
      new View({
        into: destination,
        name: 'chosen',
        description: 'The chosen notes.',
        columns: { id: 'Note id.' },
        sql: 'SELECT id FROM notes',
      }),
    ],
  });

  const failed = await failedCopies(pipeline.run());

  assert.deepEqual(
    { failed, states: states(destination.path) },
    {
      failed: [['notes', 'the store is not there']],
      states: [['chosen', 'waiting']],
    },
  );
});

test('a run whose copy and datasets both failed rejects with the failure of the datasets, whose message names the copy and its error first', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-missing-');
  const destination = file(scratch.path);
  const source = new Notes('notes', ['a']);
  source.state = 'down';
  const { connection } = loading(source, destination);
  const over = (relation: string) =>
    new View({
      into: destination,
      name: `over_${relation}`,
      description: 'A view over a table that nothing makes.',
      columns: { id: 'Note id.' },
      sql: `SELECT id FROM ${relation}`,
    });
  const run = (...derived: readonly View[]) =>
    loadingPipeline({ connections: [connection], derived }).run();
  const copies =
    'The following copies did not load completely: notes: the store is not there.';
  const nowhere = 'Derived dataset over_nowhere failed: no such table: nowhere';

  await assert.rejects(run(over('nowhere')), {
    name: 'DerivedDatasetError',
    dataset: 'over_nowhere',
    message: `${copies} ${nowhere}`,
  });
  await assert.rejects(run(over('nowhere'), over('nobody')), {
    name: 'DerivedDatasetsError',
    message: `${copies} ${nowhere}; Derived dataset over_nobody failed: no such table: nobody`,
  });
});

test('a computed dataset waits for a table in another SQLite file that no copy made yet', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-missing-');
  const bronze = file(scratch.path, 'bronze');
  const destination = file(scratch.path);
  const others = new Notes('others', ['b']);
  const source = new Notes('notes', ['a']);
  const absent = loading(source, bronze);
  const pipeline = loadingPipeline({
    connections: [loading(others, destination).connection, absent.connection],
    derived: [
      new ComputedDataset({
        into: destination,
        name: 'shouted',
        description: 'Each note, loud.',
        from: [absent.table],
        compute: new Shout(),
      }),
    ],
  });
  source.state = 'down';

  const failed = await failedCopies(pipeline.run());

  assert.deepEqual(
    { failed, states: states(destination.path) },
    {
      failed: [['notes', 'the store is not there']],
      states: [['shouted', 'waiting']],
    },
  );
});

test('a view over the raw table of a computed dataset that waits for its first input waits too, and the run rejects with the PipelineError that names the copy', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-missing-');
  const destination = file(scratch.path);
  const source = new Notes('notes', ['a']);
  const { table, connection } = loading(source, destination);
  const pipeline = loadingPipeline({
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
        sql: 'SELECT loud FROM raw_shouted',
      }),
    ],
  });
  source.state = 'unreadable';

  const failed = await failedCopies(pipeline.run());

  assert.deepEqual(
    { failed, states: states(destination.path) },
    {
      failed: [['notes', 'the store is gone']],
      states: [
        ['chosen', 'waiting'],
        ['shouted', 'waiting'],
      ],
    },
  );
});

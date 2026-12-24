import assert from 'node:assert/strict';
import { join } from 'node:path';
import { test } from 'node:test';

import { SemaphoreSlim } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { open } from '@zukhruf/sqlite-open';

import {
  Catalog,
  type ChangeSignal,
  Connection,
  Copy,
  type CopyConfiguration,
  Gauge,
  Pipeline,
  PipelineError,
  Source,
  StoredRowsRefusedError,
  Stream,
} from '@eltjs/elt';

import { SQLiteDestination, SQLiteSyncHistory, View } from './index.ts';
import { withWarehouse } from './testing/warehouse.ts';

// The upstream of a test source, which the test fills before it reads.
class Filled extends Gauge<number> {
  protected async read(): Promise<number> {
    return 0;
  }
}

// Measures keyed by id, whose amount has the JSON type the run declares, and
// that a listed run declares lists every row.
const measures = (amount: 'number' | 'integer', listed = false) =>
  new Stream({
    name: 'measures',
    jsonSchema: {
      description: 'One measures record.',
      type: 'object',
      properties: {
        id: { description: 'Id of the record.', type: 'string' },
        amount: { description: 'Amount of the record.', type: amount },
      },
      required: ['id', 'amount'],
    },
    primaryKey: ['id'],
    supportedSyncModes: ['full_refresh', 'incremental'],
    sourceDefinedCursor: true,
    emitsDeletes: true,
    ...(listed && { listsEveryRow: true }),
  });

// Measures keyed by id with a number amount and a note, which a listed run
// declares lists every row.
const noted = (listed: boolean) =>
  new Stream({
    name: 'measures',
    jsonSchema: {
      description: 'One measures record.',
      type: 'object',
      properties: {
        id: { description: 'Id of the record.', type: 'string' },
        amount: { description: 'Its amount.', type: 'number' },
        note: { description: 'Its note.', type: 'string' },
      },
      required: ['id', 'amount'],
    },
    primaryKey: ['id'],
    supportedSyncModes: ['full_refresh', 'incremental'],
    sourceDefinedCursor: true,
    emitsDeletes: true,
    ...(listed && { listsEveryRow: true }),
  });

// Reads the records a run gives, then a checkpoint of its own run number,
// and keeps each state the engine gave it.
class Measured extends Source {
  readonly identity = 'measured';
  protected readonly catalog: Catalog;
  readonly #records: readonly object[];
  readonly #run: number;
  readonly #states: unknown[];

  constructor(
    stream: Stream,
    records: readonly object[],
    run: number,
    states: unknown[],
  ) {
    super();
    this.catalog = new Catalog([stream]);
    this.#records = records;
    this.#run = run;
    this.#states = states;
  }

  override coverage() {
    return { description: 'test', selection: {} };
  }

  override async currentAsOf() {
    return null;
  }

  protected override async open() {
    return new AsyncDisposableStack();
  }

  override changeSignals(streams: readonly Stream[]): ChangeSignal[] {
    return [{ gauge: new Filled(), streams, interval: 1000, timeout: 1000 }];
  }

  protected override async *extract(
    configuration: CopyConfiguration,
    state: unknown,
  ) {
    this.#states.push(state);
    const stream = configuration.stream.name;
    for (const data of this.#records) yield { stream, data };
    yield { type: 'STATE' as const, stream, state: { run: this.#run } };
  }
}

// The modes of the measures copy, and whether the view big reads it.
interface Loading {
  syncMode: 'incremental' | 'full_refresh';
  destinationSyncMode: 'append_dedup' | 'append' | 'overwrite';
  view: boolean;
}

// The pipeline of the measures copy of stream into data.sqlite in directory.
const pipeline = (
  directory: string,
  stream: Stream,
  records: readonly object[],
  number: number,
  states: unknown[],
  {
    syncMode = 'incremental',
    destinationSyncMode = 'append_dedup',
    view = false,
  }: Partial<Loading> = {},
) => {
  const destination = withWarehouse(
    new SQLiteDestination({
      path: join(directory, 'data.sqlite'),
    }),
  );
  return new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name: 'measured',
        source: new Measured(stream, records, number, states),
        destination,
        steps: [
          new Copy(stream, destination.table('measures'), {
            id: 'measures',
            syncMode,
            destinationSyncMode,
          }),
        ],
      }),
    ],
    derived: view
      ? [
          new View({
            into: destination,
            name: 'big',
            description: 'Measures whose amount is over one.',
            columns: { id: 'Id of the measure.', amount: 'Its amount.' },
            sql: 'SELECT id, amount FROM measures WHERE amount > 1',
          }),
        ]
      : [],
    admission: new SemaphoreSlim(1),
  });
};

// One run of the measures copy, with amount typed as the run declares.
const run = (
  directory: string,
  amount: 'number' | 'integer',
  records: readonly object[],
  number: number,
  states: unknown[],
) => pipeline(directory, measures(amount), records, number, states).run();

// The id, amount and the storage class of the amount of each stored row.
function stored(directory: string) {
  using database = open(join(directory, 'data.sqlite'));
  return database
    .prepare(
      'SELECT id, amount, typeof(amount) AS type FROM measures ORDER BY id',
    )
    .all()
    .map((row) => ({ ...row }));
}

// The id and amount of each row the commits replaced or removed.
function replaced(directory: string) {
  using database = open(join(directory, 'data.sqlite'));
  const recorded = database
    .prepare(`SELECT history FROM _elt_histories WHERE target = 'raw_measures'`)
    .get();
  if (recorded === undefined) assert.fail('measures has no history');
  return database
    .prepare(`SELECT id, amount FROM "${String(recorded.history)}" ORDER BY id`)
    .all()
    .map((row) => ({ ...row }));
}

test('a number field that becomes an integer fails its copy, naming the column, while a stored value has a fraction, and the row and checkpoint stay as they were', async () => {
  await using scratch = await new TemporaryFiles().directory('exact-cast-');
  const states: unknown[] = [];
  await run(scratch.path, 'number', [{ id: 'a', amount: 1.5 }], 1, states);

  await assert.rejects(run(scratch.path, 'integer', [], 2, states), (error) => {
    assert.ok(error instanceof PipelineError);
    assert.match(String(error.errors[0]), /amount/);
    assert.match(String(error.errors[0]), /INTEGER/);
    return true;
  });

  assert.deepEqual(stored(scratch.path), [
    { id: 'a', amount: 1.5, type: 'real' },
  ]);
  await run(scratch.path, 'number', [], 3, states);
  assert.deepEqual(states, [null, { run: 1 }]);
});

test('a number field that becomes an integer evolves in place, keeping its checkpoint, when each stored value is whole', async () => {
  await using scratch = await new TemporaryFiles().directory('exact-cast-');
  const states: unknown[] = [];
  await run(scratch.path, 'number', [{ id: 'a', amount: 2 }], 1, states);

  await run(scratch.path, 'integer', [], 2, states);

  assert.deepEqual(stored(scratch.path), [
    { id: 'a', amount: 2, type: 'integer' },
  ]);
  assert.deepEqual(states, [null, { run: 1 }]);
});

test('an integer field that becomes a number widens in place, keeping each value and the checkpoint', async () => {
  await using scratch = await new TemporaryFiles().directory('exact-cast-');
  const states: unknown[] = [];
  await run(scratch.path, 'integer', [{ id: 'a', amount: 7 }], 1, states);

  await run(scratch.path, 'number', [{ id: 'b', amount: 0.25 }], 2, states);

  assert.deepEqual(stored(scratch.path), [
    { id: 'a', amount: 7, type: 'real' },
    { id: 'b', amount: 0.25, type: 'real' },
  ]);
  assert.deepEqual(states, [null, { run: 1 }]);
});

test('a number field of a stream that lists every row becomes an integer while a stored value has a fraction, and the copy loads again from its upstream and swaps the rows in, the history keeping the stored row', async () => {
  await using scratch = await new TemporaryFiles().directory('exact-cast-');
  const states: unknown[] = [];
  const listed = (
    amount: 'number' | 'integer',
    records: object[],
    number: number,
  ) =>
    pipeline(
      scratch.path,
      measures(amount, true),
      records,
      number,
      states,
    ).run();
  await listed('number', [{ id: 'a', amount: 1.5 }], 1);

  await listed('integer', [{ id: 'a', amount: 2 }], 2);

  assert.deepEqual(stored(scratch.path), [
    { id: 'a', amount: 2, type: 'integer' },
  ]);
  assert.deepEqual(replaced(scratch.path), [{ id: 'a', amount: 1.5 }]);
  await listed('integer', [], 3);
  assert.deepEqual(states, [null, null, { run: 2 }]);
});

test('a copy that failed on a stored value the new shape refuses loads fresh after a clear', async () => {
  await using scratch = await new TemporaryFiles().directory('exact-cast-');
  const states: unknown[] = [];
  await run(scratch.path, 'number', [{ id: 'a', amount: 1.5 }], 1, states);
  await assert.rejects(
    run(scratch.path, 'integer', [], 2, states),
    (error: unknown) =>
      error instanceof PipelineError &&
      error.cause instanceof StoredRowsRefusedError,
  );

  await pipeline(scratch.path, measures('integer'), [], 3, states).clear();
  await run(scratch.path, 'integer', [{ id: 'b', amount: 4 }], 4, states);

  assert.deepEqual(stored(scratch.path), [
    { id: 'b', amount: 4, type: 'integer' },
  ]);
  assert.deepEqual(states, [null, null]);
});

test('a number field of a stream that lists every row becomes an integer in place, keeping its checkpoint, when each stored value is whole', async () => {
  await using scratch = await new TemporaryFiles().directory('exact-cast-');
  const states: unknown[] = [];
  await pipeline(
    scratch.path,
    measures('number', true),
    [{ id: 'a', amount: 2 }],
    1,
    states,
  ).run();

  await pipeline(scratch.path, measures('integer', true), [], 2, states).run();

  assert.deepEqual(stored(scratch.path), [
    { id: 'a', amount: 2, type: 'integer' },
  ]);
  assert.deepEqual(states, [null, { run: 1 }]);
});

// The id and amount of each row the view big reads.
function big(directory: string) {
  using database = open(join(directory, 'data.sqlite'));
  return database
    .prepare('SELECT id, amount FROM big ORDER BY id')
    .all()
    .map((row) => ({ ...row }));
}

test('an overwrite whose shape changes swaps its rows in while a view reads its reader view, and the view reads the new rows', async () => {
  await using scratch = await new TemporaryFiles().directory('exact-cast-');
  const states: unknown[] = [];
  const loading = {
    syncMode: 'full_refresh',
    destinationSyncMode: 'overwrite',
    view: true,
  } as const;
  await pipeline(
    scratch.path,
    measures('number'),
    [{ id: 'a', amount: 1.5 }],
    1,
    states,
    loading,
  ).run();

  await pipeline(
    scratch.path,
    measures('integer'),
    [
      { id: 'a', amount: 2 },
      { id: 'b', amount: 3 },
    ],
    2,
    states,
    loading,
  ).run();

  assert.deepEqual(big(scratch.path), [
    { id: 'a', amount: 2 },
    { id: 'b', amount: 3 },
  ]);
});

test('a stream that lists every row loads again and swaps its rows in, when the new shape refuses a stored value, while a view reads its reader view, and the view reads the new rows', async () => {
  await using scratch = await new TemporaryFiles().directory('exact-cast-');
  const states: unknown[] = [];
  await pipeline(
    scratch.path,
    measures('number', true),
    [{ id: 'a', amount: 1.5 }],
    1,
    states,
    { view: true },
  ).run();

  await pipeline(
    scratch.path,
    measures('integer', true),
    [{ id: 'a', amount: 2 }],
    2,
    states,
    { view: true },
  ).run();

  assert.deepEqual(big(scratch.path), [{ id: 'a', amount: 2 }]);
  assert.deepEqual(states, [null, null]);
});

test('an append copy of a stream that lists every row fails, naming the column, when the new shape refuses a stored value, and keeps the rows of its past syncs', async () => {
  await using scratch = await new TemporaryFiles().directory('exact-cast-');
  const states: unknown[] = [];
  const loading = {
    syncMode: 'full_refresh',
    destinationSyncMode: 'append',
  } as const;
  await pipeline(
    scratch.path,
    measures('number', true),
    [{ id: 'a', amount: 1.5 }],
    1,
    states,
    loading,
  ).run();
  await pipeline(
    scratch.path,
    measures('number', true),
    [{ id: 'a', amount: 2.5 }],
    2,
    states,
    loading,
  ).run();

  await assert.rejects(
    pipeline(
      scratch.path,
      measures('integer', true),
      [{ id: 'a', amount: 3 }],
      3,
      states,
      loading,
    ).run(),
    (error) => {
      assert.ok(error instanceof PipelineError);
      assert.match(String(error.errors[0]), /amount/);
      assert.match(String(error.errors[0]), /INTEGER/);
      return true;
    },
  );

  assert.deepEqual(stored(scratch.path), [
    { id: 'a', amount: 1.5, type: 'real' },
    { id: 'a', amount: 2.5, type: 'real' },
  ]);
});

test('an overwrite whose shape drops a column a view reads fails its swap with an error that names the view, and the table and the view stay as they were', async () => {
  await using scratch = await new TemporaryFiles().directory('exact-cast-');
  const states: unknown[] = [];
  const loading = {
    syncMode: 'full_refresh',
    destinationSyncMode: 'overwrite',
  } as const;
  await pipeline(
    scratch.path,
    measures('number'),
    [{ id: 'a', amount: 1.5 }],
    1,
    states,
    loading,
  ).run();
  {
    using database = open(join(scratch.path, 'data.sqlite'));
    database.exec('CREATE VIEW amounts AS SELECT amount FROM raw_measures');
  }
  const ids = new Stream({
    name: 'measures',
    jsonSchema: {
      description: 'One measures record.',
      type: 'object',
      properties: { id: { description: 'Id of the record.', type: 'string' } },
      required: ['id'],
    },
    primaryKey: ['id'],
    supportedSyncModes: ['full_refresh', 'incremental'],
    sourceDefinedCursor: true,
    emitsDeletes: true,
  });

  await assert.rejects(
    pipeline(scratch.path, ids, [{ id: 'b' }], 2, states, loading).run(),
    (error) => {
      assert.ok(error instanceof PipelineError);
      assert.match(String(error.errors[0]), /The swap breaks the view amounts/);
      return true;
    },
  );

  assert.deepEqual(stored(scratch.path), [
    { id: 'a', amount: 1.5, type: 'real' },
  ]);
  using database = open(join(scratch.path, 'data.sqlite'));
  assert.deepEqual(
    database
      .prepare('SELECT amount FROM amounts')
      .all()
      .map((row) => ({ ...row })),
    [{ amount: 1.5 }],
  );
});

test('a stream that lists every row and drops a column a view of its reader view reads fails its swap with an error that names the view, and the table and both views stay as they were', async () => {
  await using scratch = await new TemporaryFiles().directory('exact-cast-');
  const states: unknown[] = [];
  await pipeline(
    scratch.path,
    noted(true),
    [{ id: 'a', amount: 1.5, note: 'x' }],
    1,
    states,
  ).run();
  {
    using database = open(join(scratch.path, 'data.sqlite'));
    database.exec('CREATE VIEW notes AS SELECT note FROM measures');
  }

  await assert.rejects(
    pipeline(
      scratch.path,
      measures('integer', true),
      [{ id: 'a', amount: 2 }],
      2,
      states,
    ).run(),
    (error) => {
      assert.ok(error instanceof PipelineError);
      assert.match(String(error.errors[0]), /The swap breaks the view notes/);
      return true;
    },
  );

  assert.deepEqual(stored(scratch.path), [
    { id: 'a', amount: 1.5, type: 'real' },
  ]);
  using database = open(join(scratch.path, 'data.sqlite'));
  assert.deepEqual(
    database
      .prepare('SELECT note FROM notes')
      .all()
      .map((row) => ({ ...row })),
    [{ note: 'x' }],
  );
});

test('a stream that drops a column a view of its reader view reads fails its evolve with an error that names the view, and the table and both views stay as they were', async () => {
  await using scratch = await new TemporaryFiles().directory('exact-cast-');
  const states: unknown[] = [];
  await pipeline(
    scratch.path,
    noted(false),
    [{ id: 'a', amount: 1.5, note: 'x' }],
    1,
    states,
  ).run();
  {
    using database = open(join(scratch.path, 'data.sqlite'));
    database.exec('CREATE VIEW notes AS SELECT note FROM measures');
  }

  await assert.rejects(
    pipeline(
      scratch.path,
      measures('number'),
      [{ id: 'a', amount: 2 }],
      2,
      states,
    ).run(),
    (error) => {
      assert.ok(error instanceof PipelineError);
      assert.match(
        String(error.errors[0]),
        /The rebuild breaks the view notes/,
      );
      return true;
    },
  );

  assert.deepEqual(stored(scratch.path), [
    { id: 'a', amount: 1.5, type: 'real' },
  ]);
  using database = open(join(scratch.path, 'data.sqlite'));
  assert.deepEqual(
    database
      .prepare('SELECT note FROM notes')
      .all()
      .map((row) => ({ ...row })),
    [{ note: 'x' }],
  );
});

test('a stream that lists every row fails its copy, keeping its checkpoint, when the host table declares a primary key its stored rows conflict on, and loads nothing again', async () => {
  await using scratch = await new TemporaryFiles().directory('exact-cast-');
  const named = new Stream({
    name: 'measures',
    jsonSchema: {
      description: 'One named record.',
      type: 'object',
      properties: {
        id: { description: 'Id of the record.', type: 'string' },
        name: { description: 'Name of the record.', type: 'string' },
      },
      required: ['id'],
    },
    primaryKey: ['id'],
    supportedSyncModes: ['full_refresh', 'incremental'],
    sourceDefinedCursor: true,
    emitsDeletes: true,
    listsEveryRow: true,
  });
  const states: unknown[] = [];
  const rows = [
    { id: 'a', name: 'x' },
    { id: 'b', name: 'x' },
  ];
  const sync = (number: number, keyed: boolean) => {
    const destination = withWarehouse(
      new SQLiteDestination({ path: join(scratch.path, 'data.sqlite') }),
    );
    const table = keyed
      ? destination.table('measures', (c) => [
          c.text('id'),
          c.text('name').primaryKey(),
        ])
      : destination.table('measures');
    return new Pipeline({
      clock: globalThis,
      history: new SQLiteSyncHistory(),
      connections: [
        new Connection({
          name: 'measured',
          source: new Measured(named, rows, number, states),
          destination,
          steps: [
            new Copy(named, table, {
              id: 'measures',
              syncMode: 'incremental',
              destinationSyncMode: 'append_dedup',
            }),
          ],
        }),
      ],
      admission: new SemaphoreSlim(1),
    }).run();
  };
  await sync(1, false);
  const conflicts = (error: unknown) => {
    assert.ok(error instanceof PipelineError);
    const first: unknown = error.errors[0];
    assert.ok(first instanceof StoredRowsRefusedError, String(first));
    assert.equal(first.refusal, 'conflict');
    assert.match(first.message, /UNIQUE constraint failed/);
    return true;
  };

  await assert.rejects(sync(2, true), conflicts);
  await assert.rejects(sync(3, true), conflicts);

  assert.deepEqual(states, [null]);
});

test('a host table made again WITHOUT ROWID, which has no rowid for the rebuild to copy, fails the evolve of a stream that lists every row with the error of SQLite, no refusal of its rows, and the table and checkpoint stay as they were', async () => {
  await using scratch = await new TemporaryFiles().directory('exact-cast-');
  const states: unknown[] = [];
  await pipeline(
    scratch.path,
    measures('number', true),
    [{ id: 'a', amount: 1.5 }],
    1,
    states,
  ).run();
  {
    using database = open(join(scratch.path, 'data.sqlite'));
    const created = database
      .prepare(`SELECT "sql" FROM sqlite_schema WHERE "name" = 'raw_measures'`)
      .get();
    if (created === undefined) assert.fail('measures has no table');
    database.exec(
      `CREATE TEMP TABLE kept AS SELECT * FROM raw_measures; DROP TABLE raw_measures; ${String(created.sql).replace(/\) STRICT$/, ', PRIMARY KEY ("id")) STRICT, WITHOUT ROWID')}; INSERT INTO raw_measures SELECT * FROM temp.kept`,
    );
  }

  const first = await pipeline(
    scratch.path,
    measures('number', true),
    [],
    2,
    states,
  )
    .run()
    .then(
      () => assert.fail('the run fails'),
      (error: unknown): unknown => {
        assert.ok(error instanceof PipelineError);
        return error.errors[0];
      },
    );

  assert.ok(!(first instanceof StoredRowsRefusedError), String(first));
  assert.match(String(first), /no such column: _rowid_/);
  assert.deepEqual(stored(scratch.path), [
    { id: 'a', amount: 1.5, type: 'real' },
  ]);
  assert.deepEqual(states, [null]);
});

test('a host key column that becomes an INTEGER primary key, the alias of the rowid, while a stored value is no integer, which SQLite refuses as a datatype mismatch, loads the stream that lists every row again from its upstream', async () => {
  await using scratch = await new TemporaryFiles().directory('exact-cast-');
  const keyed = (amount: 'number' | 'integer') =>
    new Stream({
      name: 'measures',
      jsonSchema: {
        description: 'One measures record.',
        type: 'object',
        properties: {
          id: { description: 'Id of the record.', type: 'string' },
          amount: { description: 'Amount of the record.', type: amount },
        },
        required: ['id', 'amount'],
      },
      primaryKey: ['id'],
      supportedSyncModes: ['full_refresh', 'incremental'],
      sourceDefinedCursor: true,
      emitsDeletes: true,
      listsEveryRow: true,
    });
  const states: unknown[] = [];
  const sync = (
    amount: 'number' | 'integer',
    records: readonly object[],
    number: number,
  ) => {
    const stream = keyed(amount);
    const destination = withWarehouse(
      new SQLiteDestination({ path: join(scratch.path, 'data.sqlite') }),
    );
    return new Pipeline({
      clock: globalThis,
      history: new SQLiteSyncHistory(),
      connections: [
        new Connection({
          name: 'measured',
          source: new Measured(stream, records, number, states),
          destination,
          steps: [
            new Copy(
              stream,
              destination.table('measures', (c) => [
                c.text('id'),
                amount === 'number'
                  ? c.real('amount').primaryKey()
                  : c.integer('amount').primaryKey(),
              ]),
              {
                id: 'measures',
                syncMode: 'incremental',
                destinationSyncMode: 'append_dedup',
              },
            ),
          ],
        }),
      ],
      admission: new SemaphoreSlim(1),
    }).run();
  };
  await sync('number', [{ id: 'a', amount: 1.5 }], 1);

  await sync('integer', [{ id: 'a', amount: 2 }], 2);

  assert.deepEqual(stored(scratch.path), [
    { id: 'a', amount: 2, type: 'integer' },
  ]);
  assert.deepEqual(states, [null, null]);
});

test('a string field of a stream that lists every row becomes a date-time while a stored value is none, which the CHECK of the new column refuses, and the copy loads again from its upstream and swaps the rows in', async () => {
  await using scratch = await new TemporaryFiles().directory('exact-cast-');
  const stamped = (dated: boolean) =>
    new Stream({
      name: 'measures',
      jsonSchema: {
        description: 'One measures record.',
        type: 'object',
        properties: {
          id: { description: 'Id of the record.', type: 'string' },
          taken: {
            description: 'When it was taken.',
            type: 'string',
            ...(dated && { format: 'date-time' }),
          },
        },
        required: ['id', 'taken'],
      },
      primaryKey: ['id'],
      supportedSyncModes: ['full_refresh', 'incremental'],
      sourceDefinedCursor: true,
      emitsDeletes: true,
      listsEveryRow: true,
    });
  const states: unknown[] = [];
  await pipeline(
    scratch.path,
    stamped(false),
    [{ id: 'a', taken: 'later' }],
    1,
    states,
  ).run();

  await pipeline(
    scratch.path,
    stamped(true),
    [{ id: 'a', taken: '2024-01-01T10:00:00.000Z' }],
    2,
    states,
  ).run();

  using database = open(join(scratch.path, 'data.sqlite'));
  assert.deepEqual(
    database
      .prepare('SELECT id, taken FROM measures')
      .all()
      .map((row) => ({ ...row })),
    [{ id: 'a', taken: '2024-01-01T10:00:00.000Z' }],
  );
  assert.deepEqual(states, [null, null]);
});

test('a stream that drops a column a view of the pipeline reads loads, keeping its checkpoint, when the view stops reading it in the same run', async () => {
  await using scratch = await new TemporaryFiles().directory('exact-cast-');
  const states: unknown[] = [];
  const sync = (
    stream: Stream,
    records: readonly object[],
    number: number,
    view: { columns: Record<string, string>; sql: string },
  ) => {
    const destination = withWarehouse(
      new SQLiteDestination({ path: join(scratch.path, 'data.sqlite') }),
    );
    return new Pipeline({
      clock: globalThis,
      history: new SQLiteSyncHistory(),
      connections: [
        new Connection({
          name: 'measured',
          source: new Measured(stream, records, number, states),
          destination,
          steps: [
            new Copy(stream, destination.table('measures'), {
              id: 'measures',
              syncMode: 'incremental',
              destinationSyncMode: 'append_dedup',
            }),
          ],
        }),
      ],
      derived: [
        new View({
          into: destination,
          name: 'notes',
          description: 'The notes of the measures.',
          ...view,
        }),
      ],
      admission: new SemaphoreSlim(1),
    }).run();
  };
  await sync(noted(false), [{ id: 'a', amount: 1.5, note: 'x' }], 1, {
    columns: { id: 'Id of the measure.', note: 'Its note.' },
    sql: 'SELECT id, note FROM measures',
  });

  await sync(measures('number'), [{ id: 'b', amount: 2 }], 2, {
    columns: { id: 'Id of the measure.' },
    sql: 'SELECT id FROM measures',
  });

  using database = open(join(scratch.path, 'data.sqlite'));
  assert.deepEqual(
    database
      .prepare('SELECT id FROM notes ORDER BY id')
      .all()
      .map((row) => ({ ...row })),
    [{ id: 'a' }, { id: 'b' }],
  );
  assert.deepEqual(states, [null, { run: 1 }]);
});

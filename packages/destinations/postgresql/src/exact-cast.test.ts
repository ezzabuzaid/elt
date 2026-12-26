import assert from 'node:assert/strict';

import { SemaphoreSlim } from '@zukhruf/async';
import { test } from '@zukhruf/parameterized-test';
import { Postgres } from '@zukhruf/testing/postgres';
import postgres from 'postgres';

import {
  Catalog,
  type ChangeSignal,
  Connection,
  Copy,
  type CopyConfiguration,
  type FieldSchema,
  Gauge,
  Pipeline,
  PipelineError,
  Source,
  StoredRowsRefusedError,
  Stream,
  type Upstream,
} from '@eltjs/elt';

import { PostgresDestination, PostgresSyncHistory } from './index.ts';
import { warehouseDatabases } from './testing/warehouse-databases.ts';

const databases = warehouseDatabases(
  new Postgres({ environment: process.env }),
);

// The upstream of a test source, which the test fills before it reads.
class Filled extends Gauge<number> {
  protected async read(): Promise<number> {
    return 0;
  }
}

// Measures keyed by id, whose amount has the JSON type the run declares, and
// that a listed run declares lists every row.
const measures = (amount: 'number' | 'integer' | 'string', listed: boolean) =>
  new Stream({
    name: 'measures',
    jsonSchema: {
      type: 'object',
      description: 'Measures.',
      properties: {
        id: { type: 'string', description: 'Measure id.' },
        amount: { type: amount, description: 'Measured amount.' },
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
      type: 'object',
      description: 'Measures.',
      properties: {
        id: { type: 'string', description: 'Measure id.' },
        amount: { type: 'number', description: 'Measured amount.' },
        note: { type: 'string', description: 'Its note.' },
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

  override async upstream(): Promise<Upstream> {
    return { kind: 'live' };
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

// One run of the measures copy of stream into url, deduplicated unless the
// run appends.
const sync = (
  url: string,
  stream: Stream,
  records: readonly object[],
  number: number,
  states: unknown[],
  destinationSyncMode: 'append_dedup' | 'append',
) => {
  const destination = new PostgresDestination({ url });
  return new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url }),
    connections: [
      new Connection({
        name: 'raw',
        source: new Measured(stream, records, number, states),
        destination,
        steps: [
          new Copy(stream, destination.table('measures'), {
            id: 'measures',
            syncMode:
              destinationSyncMode === 'append' ? 'full_refresh' : 'incremental',
            destinationSyncMode,
          }),
        ],
      }),
    ],
    admission: new SemaphoreSlim(1),
  }).run();
};

// One run of the measures copy into url, with amount typed as
// the run declares.
const run = (
  url: string,
  amount: 'number' | 'integer',
  records: readonly object[],
  number: number,
  states: unknown[],
) =>
  sync(url, measures(amount, false), records, number, states, 'append_dedup');

// The id, amount and the type of the amount column of each stored row.
const stored = async (sql: postgres.Sql) =>
  (
    await sql`SELECT id, amount::text AS amount, pg_typeof(amount)::text AS type FROM marts.measures ORDER BY id`
  ).map((row) => ({ ...row }));

test('a number field that becomes an integer fails its copy, naming the column, while a stored value has a fraction, and the row and checkpoint stay as they were', async () => {
  await using database = await databases.database();
  const url = database.connectionString;
  await using sql = postgres(url, { max: 1, onnotice: () => {} });
  const states: unknown[] = [];
  await run(url, 'number', [{ id: 'a', amount: 1.5 }], 1, states);

  await assert.rejects(run(url, 'integer', [], 2, states), (error) => {
    assert.ok(error instanceof PipelineError);
    assert.match(String(error.errors[0]), /"amount"/);
    assert.match(String(error.errors[0]), /bigint/i);
    return true;
  });

  assert.deepEqual(await stored(sql), [
    { id: 'a', amount: '1.5', type: 'double precision' },
  ]);
  await run(url, 'number', [], 3, states);
  assert.deepEqual(states, [null, { run: 1 }]);
});

test('a number field that becomes an integer evolves in place, keeping its checkpoint, when each stored value is whole', async () => {
  await using database = await databases.database();
  const url = database.connectionString;
  await using sql = postgres(url, { max: 1, onnotice: () => {} });
  const states: unknown[] = [];
  await run(url, 'number', [{ id: 'a', amount: 2 }], 1, states);

  await run(url, 'integer', [], 2, states);

  assert.deepEqual(await stored(sql), [
    { id: 'a', amount: '2', type: 'bigint' },
  ]);
  assert.deepEqual(states, [null, { run: 1 }]);
});

test('an integer field that becomes a number widens in place, keeping each value and the checkpoint', async () => {
  await using database = await databases.database();
  const url = database.connectionString;
  await using sql = postgres(url, { max: 1, onnotice: () => {} });
  const states: unknown[] = [];
  await run(url, 'integer', [{ id: 'a', amount: 7 }], 1, states);

  await run(url, 'number', [{ id: 'b', amount: 0.25 }], 2, states);

  assert.deepEqual(await stored(sql), [
    { id: 'a', amount: '7', type: 'double precision' },
    { id: 'b', amount: '0.25', type: 'double precision' },
  ]);
  assert.deepEqual(states, [null, { run: 1 }]);
});

// The refusal of the first error of a failed run, which must be the evolve's.
async function refusal(running: Promise<unknown>) {
  const error = await running.then(
    () => assert.fail('the run fails'),
    (error: unknown) => error,
  );
  assert.ok(error instanceof PipelineError);
  const first: unknown = error.errors[0];
  assert.ok(first instanceof StoredRowsRefusedError, String(first));
  return {
    refusal: first.refusal,
    message: first.message,
    cause: first.cause,
  };
}

// The SQLSTATE of the PostgresError that caused error.
function sqlState(error: unknown): string {
  for (let at = error; Error.isError(at); at = at.cause)
    if (at instanceof postgres.PostgresError) return at.code;
  assert.fail(`${String(error)} has no PostgresError for its cause`);
}

// Measures keyed by id whose amount has the schema a run declares.
const shaped = (amount: FieldSchema) =>
  new Stream({
    name: 'measures',
    jsonSchema: {
      type: 'object',
      description: 'Measures.',
      properties: {
        id: { type: 'string', description: 'Measure id.' },
        amount: { ...amount, description: 'Measured amount.' },
      },
      required: ['id', 'amount'],
    },
    primaryKey: ['id'],
    supportedSyncModes: ['full_refresh', 'incremental'],
    sourceDefinedCursor: true,
    emitsDeletes: true,
  });

void test.each(
  [
    {
      code: '22003',
      from: { type: 'number' },
      value: 1e20,
      to: { type: 'integer' },
    },
    {
      code: '22007',
      from: { type: 'string' },
      value: 'later',
      to: { type: 'string', format: 'date-time' },
    },
    {
      code: '22008',
      from: { type: 'string' },
      value: '2024-13-45T10:00:00Z',
      to: { type: 'string', format: 'date-time' },
    },
    {
      code: '42846',
      from: { type: 'number' },
      value: 1.5,
      to: { type: 'string', contentEncoding: 'base64' },
    },
  ] satisfies {
    code: string;
    from: FieldSchema;
    value: unknown;
    to: FieldSchema;
  }[],
  ({ code, from, value, to }) =>
    test(`a stream whose new shape casts a stored value ${JSON.stringify(value)} from ${JSON.stringify(from)} to ${JSON.stringify(to)} fails its copy with a type refusal of SQLSTATE ${code}`, async () => {
      await using database = await databases.database();
      const url = database.connectionString;
      const states: unknown[] = [];
      await sync(
        url,
        shaped(from),
        [{ id: 'a', amount: value }],
        1,
        states,
        'append_dedup',
      );

      const failed = await refusal(
        sync(url, shaped(to), [], 2, states, 'append_dedup'),
      );

      assert.deepEqual(
        [failed.refusal, sqlState(failed.cause)],
        ['type', code],
      );
      assert.deepEqual(states, [null]);
    }),
);

test('a number field of a stream that lists every row becomes an integer while a stored value has a fraction, and the copy loads again from its upstream and swaps the rows in', async () => {
  await using database = await databases.database();
  const url = database.connectionString;
  await using sql = postgres(url, { max: 1, onnotice: () => {} });
  const states: unknown[] = [];
  await sync(
    url,
    measures('number', true),
    [{ id: 'a', amount: 1.5 }],
    1,
    states,
    'append_dedup',
  );

  await sync(
    url,
    measures('integer', true),
    [{ id: 'a', amount: 2 }],
    2,
    states,
    'append_dedup',
  );

  assert.deepEqual(await stored(sql), [
    { id: 'a', amount: '2', type: 'bigint' },
  ]);
  await sync(url, measures('integer', true), [], 3, states, 'append_dedup');
  assert.deepEqual(states, [null, null, { run: 2 }]);
});

test('a string field of a stream that lists every row becomes an integer while a stored value does not parse as one, and the copy loads again from its upstream and swaps the rows in', async () => {
  await using database = await databases.database();
  const url = database.connectionString;
  await using sql = postgres(url, { max: 1, onnotice: () => {} });
  const states: unknown[] = [];
  await sync(
    url,
    measures('string', true),
    [{ id: 'a', amount: '1.5' }],
    1,
    states,
    'append_dedup',
  );

  await sync(
    url,
    measures('integer', true),
    [{ id: 'a', amount: 2 }],
    2,
    states,
    'append_dedup',
  );

  assert.deepEqual(await stored(sql), [
    { id: 'a', amount: '2', type: 'bigint' },
  ]);
  assert.deepEqual(states, [null, null]);
});

test('a number field of a stream that lists every row becomes an integer in place, keeping its checkpoint, when each stored value is whole', async () => {
  await using database = await databases.database();
  const url = database.connectionString;
  await using sql = postgres(url, { max: 1, onnotice: () => {} });
  const states: unknown[] = [];
  await sync(
    url,
    measures('number', true),
    [{ id: 'a', amount: 2 }],
    1,
    states,
    'append_dedup',
  );

  await sync(url, measures('integer', true), [], 2, states, 'append_dedup');

  assert.deepEqual(await stored(sql), [
    { id: 'a', amount: '2', type: 'bigint' },
  ]);
  assert.deepEqual(states, [null, { run: 1 }]);
});

test('a stream that does not list every row fails its copy with a type refusal when the new shape refuses a stored value', async () => {
  await using database = await databases.database();
  const url = database.connectionString;
  await using sql = postgres(url, { max: 1, onnotice: () => {} });
  const states: unknown[] = [];
  await sync(
    url,
    measures('string', false),
    [{ id: 'a', amount: '1.5' }],
    1,
    states,
    'append_dedup',
  );

  const failed = await refusal(
    sync(
      url,
      measures('integer', false),
      [{ id: 'a', amount: 2 }],
      2,
      states,
      'append_dedup',
    ),
  );

  assert.equal(failed.refusal, 'type');
  assert.match(failed.message, /Clear the copy/);
  assert.deepEqual(await stored(sql), [
    { id: 'a', amount: '1.5', type: 'text' },
  ]);
  assert.deepEqual(states, [null]);
});

test('an append copy of a stream that lists every row fails with a type refusal when the new shape refuses a stored value, and keeps the rows of its past syncs', async () => {
  await using database = await databases.database();
  const url = database.connectionString;
  await using sql = postgres(url, { max: 1, onnotice: () => {} });
  const states: unknown[] = [];
  await sync(
    url,
    measures('number', true),
    [{ id: 'a', amount: 1.5 }],
    1,
    states,
    'append',
  );
  await sync(
    url,
    measures('number', true),
    [{ id: 'a', amount: 2.5 }],
    2,
    states,
    'append',
  );

  const failed = await refusal(
    sync(
      url,
      measures('integer', true),
      [{ id: 'a', amount: 3 }],
      3,
      states,
      'append',
    ),
  );

  assert.equal(failed.refusal, 'type');
  assert.match(failed.message, /"amount"/);
  assert.deepEqual(await stored(sql), [
    { id: 'a', amount: '1.5', type: 'double precision' },
    { id: 'a', amount: '2.5', type: 'double precision' },
  ]);
});

void test.each(
  [
    {
      stored: 'repeat',
      rows: [
        { id: 'a', name: 'x' },
        { id: 'b', name: 'x' },
      ],
      code: '23505',
    },
    {
      stored: 'leave null',
      rows: [{ id: 'a', name: 'x' }, { id: 'b' }],
      code: '23502',
    },
  ],
  ({ stored, rows, code }) =>
    test(`a stream that lists every row fails its copy with a conflict of SQLSTATE ${code}, keeping its checkpoint, when the host table declares a primary key its stored rows ${stored}, and loads nothing again`, async () => {
      await using database = await databases.database();
      const url = database.connectionString;
      const named = new Stream({
        name: 'measures',
        jsonSchema: {
          type: 'object',
          description: 'Named measures.',
          properties: {
            id: { type: 'string', description: 'Measure id.' },
            name: { type: 'string', description: 'Its name.' },
          },
          required: ['id'],
        },
        primaryKey: ['id'],
        supportedSyncModes: ['incremental'],
        sourceDefinedCursor: true,
        emitsDeletes: true,
        listsEveryRow: true,
      });
      const states: unknown[] = [];
      const keyedSync = (number: number, keyed: boolean) => {
        const destination = new PostgresDestination({ url });
        const table = keyed
          ? destination.table('measures', (c) => [
              c.text('id'),
              c.text('name').primaryKey(),
            ])
          : destination.table('measures');
        return new Pipeline({
          clock: globalThis,
          history: new PostgresSyncHistory({ url }),
          connections: [
            new Connection({
              name: 'raw',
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
      await keyedSync(1, false);

      const first = await refusal(keyedSync(2, true));
      const second = await refusal(keyedSync(3, true));

      assert.deepEqual(
        [first.refusal, sqlState(first.cause), second.refusal],
        ['conflict', code, 'conflict'],
      );
      assert.deepEqual(states, [null]);
    }),
);

test('a host CHECK that the stored rows break once a stream that lists every row casts its column fails the copy with a conflict, keeping its checkpoint, and loads nothing again', async () => {
  await using database = await databases.database();
  const url = database.connectionString;
  await using sql = postgres(url, { max: 1, onnotice: () => {} });
  const states: unknown[] = [];
  const listed = (amount: 'string' | 'integer', number: number) =>
    sync(url, measures(amount, true), [], number, states, 'append_dedup');
  await sync(
    url,
    measures('string', true),
    [{ id: 'a', amount: '01' }],
    1,
    states,
    'append_dedup',
  );
  await sql`ALTER TABLE _warehouse.raw_measures ADD CONSTRAINT not_one CHECK (format('%s', amount) <> '1')`;

  const first = await refusal(listed('integer', 2));
  const second = await refusal(listed('integer', 3));

  assert.deepEqual(
    [first.refusal, sqlState(first.cause), second.refusal],
    ['conflict', '23514', 'conflict'],
  );
  assert.deepEqual(await stored(sql), [
    { id: 'a', amount: '01', type: 'text' },
  ]);
  assert.deepEqual(states, [null]);
});

test('a stream that lists every row and drops a column a view of its reader view reads fails its swap with an error that names the view, and the table and the view stay as they were', async () => {
  await using database = await databases.database();
  const url = database.connectionString;
  await using sql = postgres(url, { max: 1, onnotice: () => {} });
  const states: unknown[] = [];
  await sync(
    url,
    noted(true),
    [{ id: 'a', amount: 1.5, note: 'x' }],
    1,
    states,
    'append_dedup',
  );
  await sql`CREATE VIEW public.notes AS SELECT note FROM marts.measures`;

  await assert.rejects(
    sync(
      url,
      measures('integer', true),
      [{ id: 'a', amount: 2 }],
      2,
      states,
      'append_dedup',
    ),
    (error) => {
      assert.ok(error instanceof PipelineError);
      assert.match(String(error.errors[0]), /notes/);
      assert.match(String(error.errors[0]), /does not fit its change/);
      return true;
    },
  );

  assert.deepEqual(await stored(sql), [
    { id: 'a', amount: '1.5', type: 'double precision' },
  ]);
  assert.deepEqual(
    (await sql`SELECT note FROM public.notes`).map((row) => ({ ...row })),
    [{ note: 'x' }],
  );
});

// Measures keyed by id with a string taken at, a date-time where a run
// declares one, of a stream that lists every row.
const stamped = (dated: boolean) =>
  new Stream({
    name: 'measures',
    jsonSchema: {
      type: 'object',
      description: 'Measures.',
      properties: {
        id: { type: 'string', description: 'Measure id.' },
        taken: {
          type: 'string',
          ...(dated && { format: 'date-time' }),
          description: 'When it was taken.',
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

void test.each(
  [
    {
      stored: 'a time zone Postgres does not know',
      taken: '2024-01-01 10:00 Foo/Bar',
    },
    { stored: 'an offset out of range', taken: '2024-01-01 10:00+25' },
  ],
  ({ stored, taken }) =>
    test(`a string field of a stream that lists every row becomes a date-time while a stored value has ${stored}, and the copy loads again from its upstream and swaps the rows in`, async () => {
      await using database = await databases.database();
      const url = database.connectionString;
      await using sql = postgres(url, { max: 1, onnotice: () => {} });
      const states: unknown[] = [];
      await sync(
        url,
        stamped(false),
        [{ id: 'a', taken }],
        1,
        states,
        'append_dedup',
      );

      await sync(
        url,
        stamped(true),
        [{ id: 'a', taken: '2024-01-01T10:00:00.000Z' }],
        2,
        states,
        'append_dedup',
      );

      assert.deepEqual(
        (
          await sql`SELECT id, taken = '2024-01-01T10:00:00Z'::timestamptz AS taken, pg_typeof(taken)::text AS type FROM marts.measures`
        ).map((row) => ({ ...row })),
        [{ id: 'a', taken: true, type: 'timestamp with time zone' }],
      );
      assert.deepEqual(states, [null, null]);
    }),
);

test('a reader that holds the table of a stream that lists every row outlasts the wait of its cast, and the copy fails with the lock timeout, no refusal of its rows, keeping the table as it was', async () => {
  await using database = await databases.database();
  const url = database.connectionString;
  await using sql = postgres(url, { max: 1, onnotice: () => {} });
  await using reader = postgres(url, { max: 1, onnotice: () => {} });
  const states: unknown[] = [];
  await sync(
    url,
    measures('number', true),
    [{ id: 'a', amount: 2 }],
    1,
    states,
    'append_dedup',
  );

  const first = await reader.begin(async (held): Promise<unknown> => {
    await held`SELECT count(*) FROM _warehouse.raw_measures`;
    const error = await sync(
      url,
      measures('integer', true),
      [],
      2,
      states,
      'append_dedup',
    ).then(
      () => assert.fail('the run fails'),
      (error: unknown) => error,
    );
    assert.ok(error instanceof PipelineError);
    return error.errors[0];
  });

  assert.ok(!(first instanceof StoredRowsRefusedError), String(first));
  assert.match(String(first), /lock timeout/);
  assert.deepEqual(await stored(sql), [
    { id: 'a', amount: '2', type: 'double precision' },
  ]);
  assert.deepEqual(states, [null]);
});

test('a host foreign key on a column that a stream which lists every row loses does not fail the copy, and once the column comes back as another type it fails the copy with the error of the drop, no refusal of its rows, and the table stays as it was', async () => {
  await using database = await databases.database();
  const url = database.connectionString;
  await using sql = postgres(url, { max: 1, onnotice: () => {} });
  const states: unknown[] = [];
  await sync(
    url,
    noted(true),
    [{ id: 'a', amount: 1.5, note: 'x' }],
    1,
    states,
    'append_dedup',
  );
  await sql`ALTER TABLE _warehouse.raw_measures ADD CONSTRAINT notes_once UNIQUE (note)`;
  await sql`CREATE TABLE public.noted (note text REFERENCES _warehouse.raw_measures (note))`;

  await sync(url, measures('number', true), [], 2, states, 'append_dedup');
  const counted = new Stream({
    name: 'measures',
    jsonSchema: {
      type: 'object',
      description: 'Measures.',
      properties: {
        id: { type: 'string', description: 'Measure id.' },
        amount: { type: 'number', description: 'Measured amount.' },
        note: { type: 'integer', description: 'Its note.' },
      },
      required: ['id', 'amount'],
    },
    primaryKey: ['id'],
    supportedSyncModes: ['full_refresh', 'incremental'],
    sourceDefinedCursor: true,
    emitsDeletes: true,
    listsEveryRow: true,
  });
  const first = await sync(url, counted, [], 3, states, 'append_dedup').then(
    () => assert.fail('the run fails'),
    (error: unknown): unknown => {
      assert.ok(error instanceof PipelineError);
      return error.errors[0];
    },
  );

  assert.ok(first instanceof postgres.PostgresError, String(first));
  assert.equal(first.code, '2BP01');
  assert.deepEqual(
    (await sql`SELECT note FROM _warehouse.raw_measures`).map((row) => ({
      ...row,
    })),
    [{ note: 'x' }],
  );
  assert.deepEqual(states, [null, { run: 1 }]);
});

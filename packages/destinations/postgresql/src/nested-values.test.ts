import assert from 'node:assert/strict';

import { SemaphoreSlim } from '@zukhruf/async';
import { test } from '@zukhruf/parameterized-test';
import { Postgres } from '@zukhruf/testing/postgres';
import postgres from 'postgres';

import {
  Catalog,
  Connection,
  Copy,
  type CopyConfiguration,
  type FieldSchema,
  Pipeline,
  PipelineError,
  type Properties,
  Source,
  StoredRowsRefusedError,
  Stream,
  type Upstream,
} from '@eltjs/elt';

import {
  PostgresDestination,
  PostgresSyncHistory,
  postgresSession,
  warehouse,
} from './index.ts';
import { warehouseDatabases } from './testing/warehouse-databases.ts';

const databases = warehouseDatabases(
  new Postgres({ environment: process.env }),
);

const client = (url: string, clients: AsyncDisposableStack) =>
  clients.adopt(postgres(url, { max: 1, onnotice: () => {} }), (sql) =>
    sql.end(),
  );

// One run of the copy.
type Run = {
  // The number of the run, which its checkpoint holds.
  readonly run?: number;
  // Gets the state that the run reads from: null for a read from the start.
  readonly states?: unknown[];
  // When the source fails, if it does.
  readonly fails?: 'before its records' | 'after its checkpoint';
  readonly destinationSyncMode?:
    'append_dedup' | 'overwrite' | 'overwrite_dedup';
};

// Gives its records as they are, so the destination is the last check of
// them, then a checkpoint of its own run when the copy reads incrementally.
class Records extends Source {
  readonly identity = 'items';
  protected readonly catalog: Catalog;
  readonly #records: readonly object[];
  readonly #run: Run;

  constructor(stream: Stream, records: readonly object[], run: Run) {
    super();
    this.catalog = new Catalog([stream]);
    this.#records = records;
    this.#run = run;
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

  protected override async *extract(
    { stream: { name: stream }, syncMode }: CopyConfiguration,
    state: unknown,
  ) {
    const { run = 1, states, fails } = this.#run;
    states?.push(state);
    if (fails === 'before its records')
      throw new Error('the upstream went away');
    for (const data of this.#records) yield { stream, data };
    if (syncMode === 'incremental')
      yield { type: 'STATE' as const, stream, state: { run } };
    if (fails === 'after its checkpoint')
      throw new Error('the upstream went away');
  }
}

// Items keyed by id, with the fields that a run declares, which a listed run
// declares lists every row.
const items = (properties: Properties, listed = false) =>
  new Stream({
    name: 'items',
    jsonSchema: {
      type: 'object',
      description: 'An item.',
      properties: {
        id: { type: 'string', description: 'Item id.' },
        ...properties,
      },
      required: ['id', ...Object.keys(properties)],
    },
    primaryKey: ['id'],
    supportedSyncModes: ['full_refresh', 'incremental'],
    sourceDefinedCursor: true,
    emitsDeletes: true,
    ...(listed && { listsEveryRow: true }),
  });

// The field part, or another field, as a list of items.
const list = <const Items extends FieldSchema>(items: Items) =>
  ({ type: 'array', description: 'A list.', items }) as const;

// The pipeline of one copy of the items into url.
function pipeline(
  url: string,
  stream: Stream,
  records: readonly object[],
  run: Run = {},
) {
  const destination = new PostgresDestination({ url });
  const { destinationSyncMode = 'append_dedup' } = run;
  return new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url }),
    connections: [
      new Connection({
        name: 'items',
        source: new Records(stream, records, run),
        destination,
        steps: [
          new Copy(stream, destination.table('items'), {
            id: 'items',
            syncMode:
              destinationSyncMode === 'append_dedup'
                ? 'incremental'
                : 'full_refresh',
            destinationSyncMode,
          }),
        ],
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
}

// The first error of a run that must fail.
async function failure(running: Promise<unknown>): Promise<unknown> {
  const error = await running.then(
    () => assert.fail('the run succeeded'),
    (error: unknown) => error,
  );
  assert.ok(error instanceof PipelineError, String(error));
  return error.errors[0];
}

// That a run failed because the values stored in raw_items have another shape,
// which difference says.
function assertRefused(error: unknown, difference: string): void {
  assert.ok(error instanceof StoredRowsRefusedError, String(error));
  assert.equal(error.refusal, 'type');
  assert.equal(
    error.message,
    `The rows stored in "_warehouse"."raw_items" do not fit the new shape of stream items: ${difference}. Clear the copy to load it again, or change the stream so they fit.`,
  );
}

// The newest position.
async function newest(destination: PostgresDestination): Promise<string> {
  const reading = await destination.reading();
  if ('expired' in reading) assert.fail(reading.expired);
  await using open = reading;
  return open.position;
}

const expiredByType = 'expired by a change of type';

// The items as of the position, or that a change of type expired it.
async function itemsAt(
  destination: PostgresDestination,
  position: string,
): Promise<unknown> {
  const reading = await destination.reading(position);
  if ('expired' in reading) {
    assert.match(reading.expired, /changed the type of a column/);
    return expiredByType;
  }
  await using open = reading;
  return [...(await open.sql`SELECT id, part FROM marts.items ORDER BY id`)];
}

const partsNow = async (sql: postgres.Sql) => [
  ...(await sql`SELECT id, part FROM marts.items ORDER BY id`),
];

const catalogType = async (sql: postgres.Sql, column: string) =>
  (
    await sql<{ type: string }[]>`
      SELECT data_type AS type FROM marts.catalog WHERE name = ${`items.${column}`}`
  )[0]?.type;

// How many tables have a recorded shape, and how many of those are gone. No
// run shows the record of a hidden table that is gone, since the next hidden
// table records its own over it, so a test of what a reload leaves counts the
// records.
const shapedTables = async (sql: postgres.Sql) =>
  (
    await sql<{ recorded: number; gone: number }[]>`
      SELECT count(DISTINCT "table")::int AS recorded,
        (count(DISTINCT "table") FILTER (WHERE to_regclass(format('_warehouse.%I', "table")) IS NULL))::int AS gone
      FROM _warehouse._elt_shapes`
  )[0];

test('one pipeline loads each shape of a nested field into one jsonb column, whose parts read back equal and whose shape the catalog shows, and a second run of the same records writes nothing', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const stream = items({
    address: {
      type: ['object', 'null'],
      description: 'Where it goes.',
      properties: {
        city: { type: 'string', description: 'The city.' },
        floor: { type: ['integer', 'null'], description: 'The floor.' },
      },
      required: ['city', 'floor'],
    },
    grid: {
      type: 'array',
      description: 'Rows of cells.',
      items: { type: 'array', items: { type: ['integer', 'null'] } },
    },
    variants: {
      type: 'array',
      description: 'The variants.',
      items: {
        type: 'object',
        properties: {
          gtin: { type: 'string', description: 'The barcode.' },
          images: {
            type: 'array',
            description: 'The images.',
            items: { type: 'string' },
          },
        },
        required: ['gtin', 'images'],
      },
    },
    attributes: {
      type: 'array',
      description: 'The attributes, by key.',
      items: {
        type: 'object',
        properties: {
          key: { type: 'string', description: 'The key.' },
          value: { type: 'integer', description: 'The value.' },
        },
        required: ['key', 'value'],
      },
    },
    extra: { type: 'object', description: 'What the upstream adds.' },
    blobs: {
      type: 'array',
      description: 'Bytes.',
      items: { type: 'string', contentEncoding: 'base64' },
    },
    exact: {
      type: 'object',
      description: 'Exact scalars.',
      properties: {
        big: { type: 'string', format: 'int64', description: 'An int64.' },
        price: {
          type: 'string',
          format: 'decimal',
          precision: 38,
          scale: 10,
          description: 'A decimal.',
        },
        at: {
          type: 'string',
          format: 'date-time',
          precision: 9,
          description: 'An instant.',
        },
      },
      required: ['big', 'price', 'at'],
    },
  });
  const full = {
    id: 'a',
    address: { city: 'Amman', floor: null },
    grid: [[1, null, 3], [], [-2]],
    variants: [
      { gtin: '01', images: ['x.png', 'y.png'] },
      { gtin: '02', images: [] },
    ],
    attributes: [
      { key: 'size', value: 4 },
      { key: 'size', value: 5 },
    ],
    extra: { b: [1, { c: null }], a: 'x', null: 'null' },
    blobs: ['AAEC/w==', ''],
    exact: {
      big: '9223372036854775807',
      price: '1234567890123456789012345678.0123456789',
      at: '2026-01-02T03:04:05.123456789Z',
    },
  };
  const bare = {
    id: 'b',
    address: null,
    grid: [],
    variants: [],
    attributes: [],
    extra: {},
    blobs: [],
    exact: {
      big: '-1',
      price: '0.0000000001',
      at: '2026-01-01T00:00:00.000000000Z',
    },
  };
  const names = [
    'address',
    'grid',
    'variants',
    'attributes',
    'extra',
    'blobs',
    'exact',
  ];
  const stored = async () => [
    ...(await sql`SELECT * FROM _warehouse.raw_items ORDER BY id`),
  ];

  await pipeline(url, stream, [full, bare]).run();
  const first = await stored();
  await pipeline(url, stream, [full, bare]).run();

  assert.deepEqual(
    [
      ...(await sql`SELECT id, address, grid, variants, attributes, extra, blobs, exact FROM marts.items ORDER BY id`),
    ],
    [full, bare],
  );
  assert.deepEqual(await stored(), first);
  assert.deepEqual(
    (
      await sql<{ type: string }[]>`
        SELECT data_type AS type FROM information_schema.columns
        WHERE table_schema = '_warehouse' AND table_name = 'raw_items' AND column_name IN ${sql(names)}`
    ).map(({ type }) => type),
    names.map(() => 'jsonb'),
  );
  assert.deepEqual(
    Object.fromEntries(
      (
        await sql<{ name: string; type: string }[]>`
          SELECT name, data_type AS type FROM marts.catalog
          WHERE name LIKE 'items.%' ORDER BY name`
      ).map(({ name, type }) => [name.replace('items.', ''), type]),
    ),
    {
      id: 'text',
      address: 'struct(city text, floor integer?)',
      grid: 'integer?[][]',
      variants: 'struct(gtin text, images text[])[]',
      attributes: 'struct(key text, value integer)[]',
      extra: 'json',
      blobs: 'base64[]',
      exact: 'struct(at date-time(9), big int64, price decimal(38,10))',
      loaded_at: 'timestamp with time zone',
    },
  );
  assert.deepEqual(
    [
      ...(await sql`
        SELECT address->>'city' AS city, address->>'floor' AS floor,
          ARRAY(SELECT cell::int FROM jsonb_array_elements_text(grid->0) WITH ORDINALITY AS c (cell, n) ORDER BY n) AS cells,
          jsonb_array_length(grid->1) AS empty,
          ARRAY(SELECT v->>'gtin' || ':' || image FROM jsonb_array_elements(variants) AS v, jsonb_array_elements_text(v->'images') AS image ORDER BY 1) AS images,
          ARRAY(SELECT (e->>'value')::int FROM jsonb_array_elements(attributes) WITH ORDINALITY AS a (e, n) WHERE e->>'key' = 'size' ORDER BY n) AS sizes,
          extra->'b'->1->'c' = 'null'::jsonb AS holds_null,
          encode(decode(blobs->>0, 'base64'), 'hex') AS bytes,
          (exact->>'big')::bigint::text AS big, (exact->>'price')::numeric(38,10)::text AS price, exact->>'at' AS at
        FROM marts.items WHERE id = 'a'`),
    ],
    [
      {
        city: 'Amman',
        floor: null,
        cells: [1, null, 3],
        empty: 0,
        images: ['01:x.png', '01:y.png'],
        sizes: [4, 5],
        holds_null: true,
        bytes: '000102ff',
        ...full.exact,
      },
    ],
  );
});

test('each finite number of a list reads back as the same double, also the smallest and the largest, which jsonb spells in another way', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const ratios = [
    2.5e-20,
    Number.MIN_VALUE,
    1e37,
    Number.MAX_VALUE,
    0.1,
    -(2 ** 53) - 2,
  ];

  await pipeline(
    url,
    items({
      ratios: {
        type: 'array',
        description: 'Ratios.',
        items: { type: 'number' },
      },
    }),
    [{ id: 'a', ratios }],
  ).run();

  assert.deepEqual(
    (
      await sql<{ ratio: number }[]>`
        SELECT ratio::float8 AS ratio FROM marts.items,
          jsonb_array_elements_text(ratios) WITH ORDINALITY AS r (ratio, n) ORDER BY n`
    ).map(({ ratio }) => ratio),
    ratios,
  );
});

test('a record whose open object lists its keys in another order at each depth is the version that is stored, and one whose list has another order is a new version', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const stream = items({
    extra: { type: 'object', description: 'What the upstream adds.' },
  });
  const load = (extra: object) =>
    pipeline(url, stream, [{ id: 'a', extra }]).run();
  const versions = async () => ({
    row: [
      ...(await sql`SELECT committed_in, loaded_at FROM _warehouse.raw_items`),
    ],
    extras: (
      await sql<{ list: number[] }[]>`
        SELECT extra->'list' AS list FROM ${sql(await history(sql))}`
    ).map(({ list }) => list),
  });

  await load({ list: [1, 2], part: { long: 1, b: 2 } });
  const first = await versions();
  await load({ part: { b: 2, long: 1 }, list: [1, 2] });
  const reordered = await versions();
  await load({ list: [2, 1], part: { long: 1, b: 2 } });
  const changed = await versions();

  assert.deepEqual(reordered, first);
  assert.deepEqual([first.extras, changed.extras], [[], [[1, 2]]]);
});

// The one history of a warehouse with one target. No reading tells that a commit
// replaced no row, so the test counts the rows that it keeps.
async function history(sql: postgres.Sql): Promise<string> {
  const tables = await sql<{ name: string }[]>`
    SELECT tablename AS name FROM pg_tables
    WHERE schemaname = '_warehouse' AND starts_with(tablename, '_elt_history_')`;
  assert.equal(tables.length, 1);
  return `_warehouse.${tables.map(({ name }) => name).join('')}`;
}

test('an open object that nests as deep as a stream allows, 1,000 levels, loads, and SQL reads it', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  let deepest: object = {};
  for (let level = 1; level < 1000; level += 1) deepest = { in: deepest };

  await pipeline(
    url,
    items({
      extra: { type: 'object', description: 'What the upstream adds.' },
    }),
    [{ id: 'a', extra: deepest }],
  ).run();

  assert.deepEqual(
    [
      ...(await sql`
        SELECT length(extra::text) - length(replace(extra::text, '{', '')) AS levels
        FROM marts.items`),
    ],
    [{ levels: 1000 }],
  );
});

test('a list whose text is longer than one string can be fails its copy by the name of its table, its column and its key, and loads no row', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const megabyte = 'x'.repeat(2 ** 20);

  const failed = await failure(
    pipeline(url, items({ part: list({ type: 'string' }) }), [
      { id: 'huge', part: Array.from({ length: 520 }, () => megabyte) },
    ]).run(),
  );

  assert.ok(failed instanceof RangeError, String(failed));
  assert.equal(
    failed.message,
    'A record of "_warehouse"."raw_items" with key {"id":"huge"} is too large to stage: the text of its value in column part is longer than Node.js can hold in one string',
  );
  assert.deepEqual(
    [...(await sql`SELECT to_regclass('marts.items') AS items`)],
    [{ items: null }],
  );
});

const city = {
  type: 'object',
  description: 'The part.',
  properties: { city: { type: 'string', description: 'The city.' } },
  required: ['city'],
} as const satisfies FieldSchema;

// Changes of the shape of the field part, each with a value of the old shape
// and one of the new, the type that the catalog shows of each, and how a
// refusal says that the two differ.
const reshapes = [
  {
    change: 'the items of a list change their type',
    from: { schema: list({ type: 'integer' }), value: [1], type: 'integer[]' },
    to: { schema: list({ type: 'string' }), value: ['1'], type: 'text[]' },
    difference:
      'column part is integer[] in the table, and is text[] in the stream',
  },
  {
    change: 'a struct gains a field that may be null',
    from: { schema: city, value: { city: 'Amman' }, type: 'struct(city text)' },
    to: {
      schema: {
        ...city,
        properties: {
          ...city.properties,
          floor: { type: ['integer', 'null'], description: 'The floor.' },
        },
        required: ['city', 'floor'],
      },
      value: { city: 'Amman', floor: null },
      type: 'struct(city text, floor integer?)',
    },
    difference:
      'column part is struct(city text) in the table, and is struct(city text, floor integer?) in the stream',
  },
  {
    change: 'the items of a list may now be null',
    from: { schema: list({ type: 'string' }), value: ['x'], type: 'text[]' },
    to: {
      schema: list({ type: ['string', 'null'] }),
      value: ['x', null],
      type: 'text?[]',
    },
    difference:
      'column part is text[] in the table, and is text?[] in the stream',
  },
  {
    change: 'a struct becomes a list of structs',
    from: { schema: city, value: { city: 'Amman' }, type: 'struct(city text)' },
    to: {
      schema: list(city),
      value: [{ city: 'Amman' }],
      type: 'struct(city text)[]',
    },
    difference:
      'column part is struct(city text) in the table, and is struct(city text)[] in the stream',
  },
  {
    change: 'a struct becomes an open object',
    from: { schema: city, value: { city: 'Amman' }, type: 'struct(city text)' },
    to: {
      schema: { type: 'object', description: 'The part.' },
      value: { city: 'Amman' },
      type: 'json',
    },
    difference:
      'column part is struct(city text) in the table, and is json in the stream',
  },
  {
    change: 'a text that holds JSON becomes an open object',
    from: {
      schema: { type: 'string', description: 'The part.' },
      value: '{"a": 1}',
      type: 'text',
    },
    to: {
      schema: { type: 'object', description: 'The part.' },
      value: { a: 1 },
      type: 'json',
    },
    difference:
      'column part is text with no recorded shape in the table, and is json in the stream',
  },
  {
    change: 'a number, whose type Postgres casts to no jsonb, becomes a list',
    from: {
      schema: { type: 'number', description: 'The part.' },
      value: 1.5,
      type: 'double precision',
    },
    to: { schema: list({ type: 'number' }), value: [1.5], type: 'real[]' },
    difference:
      'column part is double precision with no recorded shape in the table, and is real[] in the stream',
  },
  {
    change: 'a list becomes a text',
    from: { schema: list({ type: 'string' }), value: ['x'], type: 'text[]' },
    to: {
      schema: { type: 'string', description: 'The part.' },
      value: 'x',
      type: 'text',
    },
    difference: 'column part is text[] in the table, and is text in the stream',
  },
] as const satisfies readonly {
  change: string;
  from: { schema: FieldSchema; value: unknown; type: string };
  to: { schema: FieldSchema; value: unknown; type: string };
  difference: string;
}[];

void test.each(reshapes, ({ change, from, to, difference }) =>
  test(`over stored values, when ${change}, the copy is refused, naming both shapes, and keeps its rows and its checkpoint, and loads once it is cleared`, async () => {
    await using database = await databases.database();
    await using clients = new AsyncDisposableStack();
    const url = database.connectionString;
    const sql = client(url, clients);
    const states: unknown[] = [];
    const before = items({ part: from.schema });
    const after = items({ part: to.schema });
    const stored = async () => ({
      type: await catalogType(sql, 'part'),
      rows: await partsNow(sql),
    });
    await pipeline(url, before, [{ id: 'a', part: from.value }], {
      run: 1,
      states,
    }).run();

    const refused = await failure(
      pipeline(url, after, [{ id: 'a', part: to.value }], {
        run: 2,
        states,
      }).run(),
    );
    const kept = await stored();
    await pipeline(url, before, [], { run: 3, states }).run();
    await pipeline(url, after, []).clear();
    await pipeline(url, after, [{ id: 'a', part: to.value }], {
      run: 4,
      states,
    }).run();

    assertRefused(refused, difference);
    assert.deepEqual(kept, {
      type: from.type,
      rows: [{ id: 'a', part: from.value }],
    });
    assert.deepEqual(await stored(), {
      type: to.type,
      rows: [{ id: 'a', part: to.value }],
    });
    assert.deepEqual(states, [null, { run: 1 }, null]);
  }),
);

void test.each(reshapes, ({ change, from, to }) =>
  test(`over stored values of a stream that lists every row, when ${change}, the copy loads again from its upstream, once, and the position before it expires`, async () => {
    await using database = await databases.database();
    await using clients = new AsyncDisposableStack();
    const url = database.connectionString;
    const sql = client(url, clients);
    const destination = new PostgresDestination({ url });
    const states: unknown[] = [];
    const load = (
      { schema, value }: { schema: FieldSchema; value: unknown },
      run: number,
    ) =>
      pipeline(url, items({ part: schema }, true), [{ id: 'a', part: value }], {
        run,
        states,
      }).run();
    await load(from, 1);
    const old = await newest(destination);
    const before = await itemsAt(destination, old);

    await load(to, 2);
    await load(to, 3);

    assert.equal(await catalogType(sql, 'part'), to.type);
    assert.deepEqual(await partsNow(sql), [{ id: 'a', part: to.value }]);
    assert.deepEqual(states, [null, null, { run: 2 }]);
    assert.deepEqual(
      [before, await itemsAt(destination, old)],
      [[{ id: 'a', part: from.value }], expiredByType],
    );
  }),
);

void test.each(
  ['overwrite', 'overwrite_dedup'] as const,
  (destinationSyncMode) =>
    test(`an ${destinationSyncMode} whose list changes the type of its items replaces the rows and is not refused`, async () => {
      await using database = await databases.database();
      await using clients = new AsyncDisposableStack();
      const url = database.connectionString;
      const sql = client(url, clients);
      await pipeline(
        url,
        items({ part: list({ type: 'integer' }) }),
        [{ id: 'a', part: [1] }],
        { destinationSyncMode },
      ).run();

      await pipeline(
        url,
        items({ part: list({ type: 'string' }) }),
        [{ id: 'b', part: ['x'] }],
        { destinationSyncMode },
      ).run();

      assert.deepEqual(await partsNow(sql), [{ id: 'b', part: ['x'] }]);
      assert.equal(await catalogType(sql, 'part'), 'text[]');
    }),
);

void test.each(
  [
    {
      again: 'the same shape goes on with it',
      type: 'string',
      value: 'c',
      from: { run: 2 },
      loaded: [
        { id: 'b', part: ['b'] },
        { id: 'c', part: ['c'] },
      ],
      shape: 'text[]',
    },
    {
      again: 'another shape starts it over',
      type: 'boolean',
      value: true,
      from: null,
      loaded: [{ id: 'c', part: [true] }],
      shape: 'boolean[]',
    },
  ] as const,
  ({ again, type, value, from, loaded, shape }) =>
    test(`while a run leaves the reload of a changed shape open, readers keep the old rows and their shape, and the next run with ${again}; no shape of the hidden table stays`, async () => {
      await using database = await databases.database();
      await using clients = new AsyncDisposableStack();
      const url = database.connectionString;
      const sql = client(url, clients);
      const states: unknown[] = [];
      const parts = (type: 'integer' | 'string' | 'boolean') =>
        items({ part: list({ type }) }, true);
      const stored = async () => ({
        rows: await partsNow(sql),
        shape: await catalogType(sql, 'part'),
        tables: await shapedTables(sql),
      });
      await pipeline(url, parts('integer'), [{ id: 'a', part: [1] }], {
        run: 1,
        states,
      }).run();

      const failed = await failure(
        pipeline(url, parts('string'), [{ id: 'b', part: ['b'] }], {
          run: 2,
          states,
          fails: 'after its checkpoint',
        }).run(),
      );
      const during = await stored();
      await pipeline(url, parts(type), [{ id: 'c', part: [value] }], {
        run: 3,
        states,
      }).run();

      assert.match(String(failed), /the upstream went away/);
      assert.deepEqual(during, {
        rows: [{ id: 'a', part: [1] }],
        shape: 'integer[]',
        tables: { recorded: 3, gone: 0 },
      });
      assert.deepEqual(await stored(), {
        rows: loaded,
        shape,
        tables: { recorded: 2, gone: 0 },
      });
      assert.deepEqual(states, [null, null, from]);
    }),
);

test('a clear of a copy whose reload a run left open leaves no shape of the hidden table, and the next run loads from the start', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const states: unknown[] = [];
  const parts = (type: 'integer' | 'string') =>
    items({ part: list({ type }) }, true);
  await pipeline(url, parts('integer'), [{ id: 'a', part: [1] }], {
    run: 1,
    states,
  }).run();
  await failure(
    pipeline(url, parts('string'), [{ id: 'b', part: ['b'] }], {
      run: 2,
      states,
      fails: 'after its checkpoint',
    }).run(),
  );
  const open = await shapedTables(sql);

  await pipeline(url, parts('string'), []).clear();
  const cleared = await shapedTables(sql);
  await pipeline(url, parts('string'), [{ id: 'c', part: ['c'] }], {
    run: 3,
    states,
  }).run();

  assert.deepEqual(
    [open, cleared],
    [
      { recorded: 3, gone: 0 },
      { recorded: 2, gone: 0 },
    ],
  );
  assert.deepEqual(await partsNow(sql), [{ id: 'c', part: ['c'] }]);
  assert.deepEqual(states, [null, null, null]);
});

test('a list whose items change their type while no row holds a value of it keeps its rows and its checkpoint, and each position before the change expires, since its rows had the old shape', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const destination = new PostgresDestination({ url });
  const states: unknown[] = [];
  const parts = (type: 'integer' | 'string') =>
    items({ part: { ...list({ type }), type: ['array', 'null'] } });
  await pipeline(url, parts('integer'), [{ id: 'a', part: [1] }], {
    run: 1,
    states,
  }).run();
  const listed = await newest(destination);
  await pipeline(url, parts('integer'), [{ id: 'a', part: null }], {
    run: 2,
    states,
  }).run();
  const emptied = await newest(destination);
  const before = [
    await itemsAt(destination, listed),
    await itemsAt(destination, emptied),
  ];

  await pipeline(url, parts('string'), [], { run: 3, states }).run();

  assert.deepEqual(before, [
    [{ id: 'a', part: [1] }],
    [{ id: 'a', part: null }],
  ]);
  assert.deepEqual(
    [await itemsAt(destination, listed), await itemsAt(destination, emptied)],
    [expiredByType, expiredByType],
  );
  assert.deepEqual(await partsNow(sql), [{ id: 'a', part: null }]);
  assert.equal(await catalogType(sql, 'part'), 'text[]');
  assert.deepEqual(states, [null, { run: 1 }, { run: 2 }]);
});

test('a changed list that is null in every row does not hide the next one, whose stored value refuses the change, and neither changes', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const lists = (type: 'integer' | 'string') =>
    items({
      part: { ...list({ type }), type: ['array', 'null'] },
      tags: list({ type }),
    });
  await pipeline(url, lists('integer'), [
    { id: 'a', part: null, tags: [1] },
  ]).run();

  const refused = await failure(
    pipeline(url, lists('string'), [], { run: 2 }).run(),
  );

  assertRefused(
    refused,
    'column tags is integer[] in the table, and is text[] in the stream',
  );
  assert.deepEqual(
    [await catalogType(sql, 'part'), await catalogType(sql, 'tags')],
    ['integer[]', 'integer[]'],
  );
});

test('a list that a stream gains keeps the rows and the checkpoint, also when that run fails before it commits a record, and a later change of the type of its items is refused', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const states: unknown[] = [];
  const gained = items({ part: list({ type: 'integer' }) });
  await pipeline(url, items({}), [{ id: 'a' }], { run: 1, states }).run();

  const failed = await failure(
    pipeline(url, gained, [], {
      run: 2,
      states,
      fails: 'before its records',
    }).run(),
  );
  const shape = await catalogType(sql, 'part');
  await pipeline(url, gained, [{ id: 'b', part: [1] }], {
    run: 3,
    states,
  }).run();
  const refused = await failure(
    pipeline(url, items({ part: list({ type: 'string' }) }), [], {
      run: 4,
      states,
    }).run(),
  );

  assert.match(String(failed), /the upstream went away/);
  assert.equal(shape, 'integer[]');
  assertRefused(
    refused,
    'column part is integer[] in the table, and is text[] in the stream',
  );
  assert.deepEqual(await partsNow(sql), [
    { id: 'a', part: null },
    { id: 'b', part: [1] },
  ]);
  assert.deepEqual(states, [null, { run: 1 }, { run: 1 }]);
});

test('a list whose rows hold values keeps its shape when its stream gains another field in a run that fails before it commits a record, so the next run is not refused', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const states: unknown[] = [];
  const part = list({ type: 'integer' });
  const noted = items({
    part,
    note: { type: 'string', description: 'A note.' },
  });
  await pipeline(url, items({ part }), [{ id: 'a', part: [1] }], {
    run: 1,
    states,
  }).run();

  const failed = await failure(
    pipeline(url, noted, [], {
      run: 2,
      states,
      fails: 'before its records',
    }).run(),
  );
  await pipeline(url, noted, [{ id: 'b', part: [2], note: 'n' }], {
    run: 3,
    states,
  }).run();

  assert.match(String(failed), /the upstream went away/);
  assert.deepEqual(await partsNow(sql), [
    { id: 'a', part: [1] },
    { id: 'b', part: [2] },
  ]);
  assert.equal(await catalogType(sql, 'part'), 'integer[]');
  assert.deepEqual(states, [null, { run: 1 }, { run: 1 }]);
});

test('over stored values of a list whose recorded shape is lost, the copy is refused, naming the missing shape, and keeps its rows and its checkpoint, and loads once it is cleared', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const states: unknown[] = [];
  const listed = items({ part: list({ type: 'integer' }) });
  const load = (run: number, records: readonly object[]) =>
    pipeline(url, listed, records, { run, states });
  await load(1, [{ id: 'a', part: [1] }]).run();
  const checkpoints = async () => [
    ...(await sql`
      SELECT consumer_group, position FROM _warehouse.zukhruf_checkpoints
      WHERE position IS NOT NULL ORDER BY consumer_group`),
  ];
  const checkpoint = await checkpoints();
  // Stands for a restore that left _elt_shapes out, after which the host
  // applies the warehouse again. The view marts.catalog reads the table, so it
  // goes too.
  await sql`DROP TABLE _warehouse._elt_shapes CASCADE`;
  await warehouse.apply(postgresSession(sql), { rows: 'keep' });

  const refused = await failure(load(2, [{ id: 'b', part: [2] }]).run());
  const kept = { rows: await partsNow(sql), checkpoint: await checkpoints() };
  await load(3, []).clear();
  await load(3, [{ id: 'b', part: [2] }]).run();

  assertRefused(
    refused,
    'column part is jsonb with no recorded shape in the table, and is integer[] in the stream',
  );
  assert.deepEqual(kept, { rows: [{ id: 'a', part: [1] }], checkpoint });
  assert.deepEqual(await partsNow(sql), [{ id: 'b', part: [2] }]);
  assert.equal(await catalogType(sql, 'part'), 'integer[]');
  assert.deepEqual(states, [null, null]);
});

void test.each(
  [
    {
      again:
        'the same shape has its values, and keeps the position before it left',
      type: 'integer',
      old: [{ id: 'a', part: [1] }],
      part: [1],
    },
    {
      again:
        'another shape is empty in the stored rows, and expires the position before it left, whose value has the old shape',
      type: 'string',
      old: expiredByType,
      part: null,
    },
  ] as const,
  ({ again, type, old, part }) =>
    test(`a list that a stream loses and later has again with ${again}`, async () => {
      await using database = await databases.database();
      await using clients = new AsyncDisposableStack();
      const url = database.connectionString;
      const sql = client(url, clients);
      const destination = new PostgresDestination({ url });
      await pipeline(url, items({ part: list({ type: 'integer' }) }), [
        { id: 'a', part: [1] },
      ]).run();
      const before = await newest(destination);
      await pipeline(url, items({}), [], { run: 2 }).run();

      await pipeline(
        url,
        items({ part: list({ type }) }),
        [{ id: 'b', part: [] }],
        { run: 3 },
      ).run();

      assert.deepEqual(await itemsAt(destination, before), old);
      assert.deepEqual(await partsNow(sql), [
        { id: 'a', part },
        { id: 'b', part: [] },
      ]);
    }),
);

void test.each(
  [
    {
      fault: 'has a key that its schema does not declare',
      part: { city: 'Amman', zip: '1' },
    },
    { fault: 'lacks a key that its schema declares', part: {} },
    { fault: 'has a value of another type', part: { city: 1 } },
    {
      fault: 'has a null that its schema does not allow',
      part: { city: null },
    },
    { fault: 'is null where it may not be', part: null },
  ],
  ({ fault, part }) =>
    test(`a struct that ${fault} fails its copy by the name of its field, alone and as an item of a list, and loads no row`, async () => {
      await using database = await databases.database();
      await using clients = new AsyncDisposableStack();
      const url = database.connectionString;
      const sql = client(url, clients);

      const alone = await failure(
        pipeline(url, items({ part: city }), [{ id: 'a', part }]).run(),
      );
      const item = await failure(
        pipeline(url, items({ part: list(city) }), [
          { id: 'a', part: [part] },
        ]).run(),
      );

      assert.ok(alone instanceof TypeError, String(alone));
      assert.ok(item instanceof TypeError, String(item));
      assert.deepEqual(
        [alone.message, item.message],
        [
          'Field "part" requires struct(city text) (not null)',
          'Field "part" requires struct(city text)[] (not null)',
        ],
      );
      assert.deepEqual(
        [...(await sql`SELECT to_regclass('marts.items') AS items`)],
        [{ items: null }],
      );
    }),
);

test('two keys of an open object that are one without their NUL characters fail the copy, since one of their values would be lost', async () => {
  await using database = await databases.database();

  const failed = await failure(
    pipeline(
      database.connectionString,
      items({
        extra: { type: 'object', description: 'What the upstream adds.' },
      }),
      [{ id: 'a', extra: { part: { a: 1, 'a\0': 2 } } }],
    ).run(),
  );

  assert.match(String(failed), /Field extra has an object with two keys/);
});

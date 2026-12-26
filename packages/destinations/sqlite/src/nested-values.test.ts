import assert from 'node:assert/strict';
import { join } from 'node:path';

import { SemaphoreSlim } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { test } from '@zukhruf/parameterized-test';
import { open } from '@zukhruf/sqlite-open';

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
  type Properties,
  Source,
  StoredRowsRefusedError,
  Stream,
  type Upstream,
} from '@eltjs/elt';

import { SQLiteDestination, SQLiteSyncHistory } from './index.ts';
import { jsonObject } from './testing/json-rows.ts';
import { storedRows } from './testing/stored-rows.ts';
import { withWarehouse } from './testing/warehouse.ts';

// The upstream of a test source, which the test fills before it reads.
class Filled extends Gauge<number> {
  protected async read(): Promise<number> {
    return 0;
  }
}

// What one run of the orders copy reads, and how it loads it.
interface Run {
  properties: Properties;
  records: readonly object[];
  // Whether the stream declares that it lists every row.
  listed?: boolean;
  destinationSyncMode?: 'append_dedup' | 'overwrite';
  // Whether the source starts the whole stream over.
  resets?: boolean;
  // When the source fails, if it does.
  fails?: 'before its records' | 'after its checkpoint';
}

// Orders keyed by id. It checks no record, so the destination is the last
// check, and it keeps the state that each read starts from.
class Orders extends Source {
  readonly identity = 'orders';
  readonly orders: Stream;
  protected readonly catalog: Catalog;
  readonly #run: Run;
  readonly #states: unknown[];

  constructor(run: Run, states: unknown[]) {
    super();
    const properties = {
      id: { type: 'string', description: 'Id of the order.' },
      ...run.properties,
    } satisfies Properties;
    this.orders = new Stream({
      name: 'orders',
      jsonSchema: {
        type: 'object',
        description: 'One order.',
        properties,
        required: Object.keys(properties),
      },
      primaryKey: ['id'],
      supportedSyncModes: ['full_refresh', 'incremental'],
      sourceDefinedCursor: true,
      emitsDeletes: true,
      ...(run.listed && { listsEveryRow: true }),
    });
    this.catalog = new Catalog([this.orders]);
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
    if (this.#run.fails === 'before its records')
      throw new Error('the upstream went away');
    if (this.#run.resets) yield { type: 'RESET' as const, stream };
    for (const data of this.#run.records) yield { stream, data };
    yield {
      type: 'STATE' as const,
      stream,
      state: { read: this.#states.length },
    };
    if (this.#run.fails === 'after its checkpoint')
      throw new Error('the upstream went away');
  }
}

// The orders copy into one file. states holds the state that each run read
// from: null for a read from the start.
class OrdersCopy {
  readonly path: string;
  readonly states: unknown[] = [];

  constructor(directory: string) {
    this.path = join(directory, 'orders.sqlite');
  }

  #pipeline(run: Run) {
    const source = new Orders(run, this.states);
    const destination = withWarehouse(
      new SQLiteDestination({ path: this.path }),
    );
    const { destinationSyncMode = 'append_dedup' } = run;
    return new Pipeline({
      clock: globalThis,
      history: new SQLiteSyncHistory(),
      connections: [
        new Connection({
          name: 'orders',
          source,
          destination,
          steps: [
            new Copy(source.orders, destination.table('orders'), {
              id: 'orders',
              syncMode:
                destinationSyncMode === 'overwrite'
                  ? 'full_refresh'
                  : 'incremental',
              destinationSyncMode,
            }),
          ],
        }),
      ],
      admission: new SemaphoreSlim(1),
    });
  }

  run(run: Run) {
    return this.#pipeline(run).run();
  }

  clear(run: Run) {
    return this.#pipeline(run).clear();
  }

  read(sql: string) {
    return storedRows(this.path, sql);
  }

  // The rows of the target that commits replaced or removed, from the table
  // that keeps them: a reading gives the rows of one position, and does not
  // tell that a commit replaced none.
  replaced() {
    const [recorded] = this.read(
      "SELECT history FROM _elt_histories WHERE target = 'raw_orders'",
    );
    return this.read(`SELECT * FROM "${String(recorded?.history)}"`);
  }

  // The shapes the file records, of every table. No run shows a shape left
  // behind by a hidden table that is gone, since the next hidden table records
  // its own over it, so a test of what a reload leaves reads the records.
  shapes() {
    return this.read('SELECT "table", "column", "shape" FROM _elt_shapes');
  }
}

const refusedRows = (error: unknown): StoredRowsRefusedError => {
  assert.ok(error instanceof PipelineError, String(error));
  const first: unknown = error.errors[0];
  assert.ok(first instanceof StoredRowsRefusedError, String(first));
  return first;
};

test('a struct, nested lists, a list of structs that hold a list, a map, an open object, a list of base64 text and exact scalars load as JSON that SQL reads part by part, the catalog spells their shapes, and a second load of the same values writes no version', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-nested-');
  const copy = new OrdersCopy(scratch.path);
  const properties = {
    address: {
      description: 'Where it goes.',
      type: 'object',
      properties: {
        zip: { type: ['string', 'null'] },
        city: { type: 'string' },
      },
      required: ['zip', 'city'],
    },
    grid: {
      description: 'Its grid.',
      type: 'array',
      items: { type: 'array', items: { type: ['integer', 'null'] } },
    },
    variants: {
      description: 'Its variants.',
      type: 'array',
      items: {
        type: 'object',
        properties: {
          gtin: { type: 'string' },
          images: { type: 'array', items: { type: 'string' } },
        },
        required: ['gtin', 'images'],
      },
    },
    attributes: {
      description: 'Its attributes by key.',
      type: 'array',
      items: {
        type: 'object',
        properties: { key: { type: 'string' }, value: { type: 'integer' } },
        required: ['key', 'value'],
      },
    },
    extra: { description: 'What the shop adds.', type: ['object', 'null'] },
    files: {
      description: 'Its files.',
      type: 'array',
      items: { type: 'string', contentEncoding: 'base64' },
    },
    exact: {
      description: 'Its exact values.',
      type: 'object',
      properties: {
        ref: { type: 'string', format: 'int64' },
        total: {
          type: 'string',
          format: 'decimal',
          precision: 38,
          scale: 10,
        },
        at: { type: 'string', format: 'date-time', precision: 9 },
      },
      required: ['ref', 'total', 'at'],
    },
  } as const satisfies Properties;
  const nested = {
    address: { zip: null, city: 'Amman "West" \u{1f600}' },
    grid: [[1, null], [], [3]],
    variants: [
      { gtin: '0001', images: ['a.png', 'b.png'] },
      { gtin: '0002', images: [] },
    ],
    attributes: [
      { key: 'size', value: 4 },
      { key: 'size', value: 5 },
    ],
    extra: { note: null, tiny: 2.5e-20, deep: [{ on: true }] },
    files: ['AAEC', ''],
    exact: {
      ref: '9223372036854775807',
      total: '1234567890123456789012345678.0123456789',
      at: '2026-12-24T10:00:00.123456789Z',
    },
  };
  const records = [
    { id: 'a', ...nested },
    { id: 'b', ...nested, extra: null },
  ];

  await copy.run({ properties, records });
  const first = copy.read('SELECT id, committed_in FROM raw_orders');
  await copy.run({ properties, records });

  const names = Object.keys(properties);
  const [row] = copy.read(`SELECT ${names.join(', ')} FROM orders`);
  assert.deepEqual(
    names.map((name): unknown => JSON.parse(String(row?.[name]))),
    Object.values(nested),
  );
  assert.deepEqual(copy.read("SELECT extra FROM orders WHERE id = 'b'"), [
    { extra: null },
  ]);
  const orderA = "orders WHERE id = 'a'";
  assert.deepEqual(
    copy.read(
      `SELECT address ->> '$.city' AS city, address ->> '$.zip' AS zip, exact ->> '$.ref' AS ref, exact ->> '$.total' AS total, exact ->> '$.at' AS at, extra ->> '$.tiny' AS tiny FROM ${orderA}`,
    ),
    [
      {
        city: nested.address.city,
        zip: null,
        ...nested.exact,
        tiny: 2.5e-20,
      },
    ],
  );
  assert.deepEqual(
    copy.read(
      `SELECT o.key AS outer, i.value AS value FROM (SELECT grid FROM ${orderA}) AS g, json_each(g.grid) AS o, json_each(o.value) AS i`,
    ),
    [
      { outer: 0, value: 1 },
      { outer: 0, value: null },
      { outer: 2, value: 3 },
    ],
  );
  assert.deepEqual(
    copy.read(
      `SELECT v.value ->> '$.gtin' AS gtin, i.value AS image FROM (SELECT variants FROM ${orderA}) AS o, json_each(o.variants) AS v, json_each(v.value, '$.images') AS i`,
    ),
    [
      { gtin: '0001', image: 'a.png' },
      { gtin: '0001', image: 'b.png' },
    ],
  );
  assert.deepEqual(
    copy.read(
      `SELECT a.value ->> '$.key' AS key, a.value ->> '$.value' AS value FROM (SELECT attributes FROM ${orderA}) AS o, json_each(o.attributes) AS a`,
    ),
    nested.attributes,
  );
  assert.deepEqual(
    copy.read(
      "SELECT name, data_type FROM catalog WHERE name LIKE 'orders.%' ORDER BY name",
    ),
    [
      ['orders.address', 'struct(city text, zip text?)'],
      ['orders.attributes', 'struct(key text, value integer)[]'],
      [
        'orders.exact',
        'struct(at date-time(9), ref int64, total decimal(38,10))',
      ],
      ['orders.extra', 'json'],
      ['orders.files', 'base64[]'],
      ['orders.grid', 'integer?[][]'],
      ['orders.id', 'text'],
      ['orders.loaded_at', 'timestamp'],
      ['orders.variants', 'struct(gtin text, images text[])[]'],
    ].map(([name, data_type]) => ({ name, data_type })),
  );
  assert.deepEqual(
    copy.read(
      `SELECT DISTINCT type FROM pragma_table_info('raw_orders') WHERE name IN (${names.map((name) => `'${name}'`).join(', ')})`,
    ),
    [{ type: 'TEXT' }],
  );
  assert.deepEqual(copy.read('SELECT id, committed_in FROM raw_orders'), first);
  assert.deepEqual(copy.replaced(), []);
});

void test.each(
  [
    ['a list', { type: 'array', items: { type: 'integer' } }, [1], '{}'],
    ['a list', { type: 'array', items: { type: 'integer' } }, [1], 'AAEC'],
    ['an open object', { type: 'object' }, { a: 1 }, '[]'],
    [
      'a struct',
      {
        type: 'object',
        properties: { a: { type: 'integer' } },
        required: ['a'],
      },
      { a: 1 },
      '[]',
    ],
  ] as const satisfies readonly (readonly [
    string,
    FieldSchema,
    unknown,
    string,
  ])[],
  ([name, schema, value, broken]) =>
    test(`the column of ${name} takes no ${broken} from another writer`, async () => {
      await using scratch = await new TemporaryFiles().directory('elt-nested-');
      const copy = new OrdersCopy(scratch.path);
      await copy.run({
        properties: { parts: { ...schema, description: 'Its parts.' } },
        records: [{ id: 'a', parts: value }],
      });

      using writable = open(copy.path);

      assert.throws(
        () => writable.prepare('UPDATE raw_orders SET parts = ?').run(broken),
        /CHECK constraint failed/,
      );
    }),
);

test('an open object that nests as deep as a stream allows loads, and SQL reads it', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-nested-');
  const copy = new OrdersCopy(scratch.path);
  let deepest: object = {};
  for (let level = 1; level < 1000; level += 1) deepest = { in: deepest };

  await copy.run({
    properties: { extra: { type: 'object', description: 'Its extra.' } },
    records: [{ id: 'a', extra: deepest }],
  });

  assert.deepEqual(
    copy.read(
      'SELECT count(*) AS levels FROM orders, json_tree(orders.extra) AS part',
    ),
    [{ levels: 1000 }],
  );
});

test('a record whose objects have the same values in another key order, at any depth, writes no version, and one with another value does', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-nested-');
  const copy = new OrdersCopy(scratch.path);
  const properties = {
    address: {
      type: 'object',
      description: 'Where it goes.',
      properties: { city: { type: 'string' }, zip: { type: 'string' } },
      required: ['city', 'zip'],
    },
    extra: { type: 'object', description: 'What the shop adds.' },
  } as const satisfies Properties;
  const read = () =>
    copy.read(
      "SELECT committed_in, loaded_at, address, extra FROM raw_orders WHERE id = 'a'",
    );
  await copy.run({
    properties,
    records: [
      {
        id: 'a',
        address: { city: 'Amman', zip: '11181' },
        extra: { b: [{ y: 1, x: 2 }], a: null },
      },
    ],
  });
  const first = read();

  await copy.run({
    properties,
    records: [
      {
        id: 'a',
        address: { zip: '11181', city: 'Amman' },
        extra: { a: null, b: [{ x: 2, y: 1 }] },
      },
    ],
  });
  const reordered = read();
  const versions = copy.replaced().length;
  await copy.run({
    properties,
    records: [
      {
        id: 'a',
        address: { zip: '11181', city: 'Amman' },
        extra: { a: null, b: [{ x: 2, y: 3 }] },
      },
    ],
  });

  assert.deepEqual(reordered, first);
  assert.equal(versions, 0);
  assert.deepEqual(
    copy.replaced().map(({ extra }) => jsonObject(String(extra))),
    [{ a: null, b: [{ x: 2, y: 1 }] }],
  );
});

const list = (type: 'integer' | 'string' | 'boolean'): FieldSchema => ({
  type: 'array',
  description: 'Its parts.',
  items: { type },
});

const parts = (parts: FieldSchema): Properties => ({ parts });

// A field parts whose shape changes, with a value of each shape and what the
// refusal says.
const changes = [
  {
    change: 'a list whose items become text',
    from: list('integer'),
    before: [1],
    to: list('string'),
    after: ['a'],
    refusal: 'is integer[] in the table, and is text[] in the stream',
  },
  {
    change: 'an object that gains a field',
    from: {
      type: 'object',
      description: 'Its parts.',
      properties: { city: { type: 'string' } },
      required: ['city'],
    },
    before: { city: 'Amman' },
    to: {
      type: 'object',
      description: 'Its parts.',
      properties: {
        city: { type: 'string' },
        zip: { type: ['string', 'null'] },
      },
      required: ['city', 'zip'],
    },
    after: { city: 'Amman', zip: null },
    refusal:
      'is struct(city text) in the table, and is struct(city text, zip text?) in the stream',
  },
  {
    change: 'a list whose items may be null',
    from: list('string'),
    before: ['a'],
    to: {
      type: 'array',
      description: 'Its parts.',
      items: { type: ['string', 'null'] },
    },
    after: ['a', null],
    refusal: 'is text[] in the table, and is text?[] in the stream',
  },
  {
    change: 'an object whose fields become unknown',
    from: {
      type: 'object',
      description: 'Its parts.',
      properties: { city: { type: 'string' } },
      required: ['city'],
    },
    before: { city: 'Amman' },
    to: { type: 'object', description: 'Its parts.' },
    after: { zip: 1 },
    refusal: 'is struct(city text) in the table, and is json in the stream',
  },
  {
    change: 'a text that holds a list and becomes one',
    from: { type: 'string', description: 'Its parts.' },
    before: '["a"]',
    to: list('string'),
    after: ['b'],
    refusal:
      'is TEXT with no recorded shape in the table, and is text[] in the stream',
  },
  {
    change: 'a list that becomes a text',
    from: list('string'),
    before: ['a'],
    to: { type: 'string', description: 'Its parts.' },
    after: 'b',
    refusal: 'is text[] in the table, and is text in the stream',
  },
  {
    change: 'a list that becomes a time of 7 digits',
    from: list('string'),
    before: ['a'],
    to: {
      type: 'string',
      format: 'date-time',
      precision: 7,
      description: 'Its parts.',
    },
    after: '2026-12-24T10:00:00.1234567Z',
    refusal: 'is text[] in the table, and is date-time(7) in the stream',
  },
] as const satisfies readonly {
  change: string;
  from: FieldSchema;
  before: unknown;
  to: FieldSchema;
  after: unknown;
  refusal: string;
}[];

const spelled = (value: unknown) =>
  typeof value === 'string' ? value : JSON.stringify(value);

void test.each(changes, ({ change, from, before, to, after, refusal }) =>
  test(`${change} is refused by name over stored rows, which stay with their checkpoint, and loads after a clear`, async () => {
    await using scratch = await new TemporaryFiles().directory('elt-nested-');
    const copy = new OrdersCopy(scratch.path);
    const stored = { properties: parts(from), records: [] };
    const changed = {
      properties: parts(to),
      records: [{ id: 'b', parts: after }],
    };
    const read = () => copy.read('SELECT id, parts FROM orders');
    await copy.run({ ...stored, records: [{ id: 'a', parts: before }] });

    const refused = refusedRows(
      await copy.run(changed).then(
        () => assert.fail('the load succeeded'),
        (error: unknown) => error,
      ),
    );
    const kept = read();
    await copy.run(stored);
    await copy.clear(changed);
    await copy.run(changed);
    await copy.run({ ...changed, records: [] });

    assert.equal(refused.refusal, 'type');
    assert.ok(
      refused.message.includes(`column parts ${refusal}`),
      refused.message,
    );
    assert.deepEqual(kept, [{ id: 'a', parts: spelled(before) }]);
    assert.deepEqual(read(), [{ id: 'b', parts: spelled(after) }]);
    assert.deepEqual(copy.states, [null, { read: 1 }, null, { read: 3 }]);
  }),
);

void test.each(changes, ({ change, from, before, to, after }) =>
  test(`${change} loads again from the upstream of a stream that lists every row, once, and the history keeps the stored row`, async () => {
    await using scratch = await new TemporaryFiles().directory('elt-nested-');
    const copy = new OrdersCopy(scratch.path);
    const changed = { properties: parts(to), listed: true };
    await copy.run({
      properties: parts(from),
      records: [{ id: 'a', parts: before }],
      listed: true,
    });

    await copy.run({ ...changed, records: [{ id: 'a', parts: after }] });
    await copy.run({ ...changed, records: [] });

    assert.deepEqual(copy.read('SELECT id, parts FROM orders'), [
      { id: 'a', parts: spelled(after) },
    ]);
    assert.deepEqual(
      copy.replaced().map(({ id, parts }) => ({ id, parts })),
      [{ id: 'a', parts: spelled(before) }],
    );
    assert.deepEqual(copy.states, [null, null, { read: 2 }]);
  }),
);

const listOrNull = (type: 'integer' | 'string'): FieldSchema => ({
  type: ['array', 'null'],
  description: 'Its parts.',
  items: { type },
});

const textOrNull: FieldSchema = {
  type: ['string', 'null'],
  description: 'Its parts.',
};

void test.each(
  [
    {
      change: 'a list whose items become text',
      from: listOrNull('integer'),
      to: listOrNull('string'),
      after: ['b'],
    },
    {
      change: 'a text that becomes a list',
      from: textOrNull,
      to: listOrNull('string'),
      after: ['b'],
    },
    {
      change: 'a list that becomes a text',
      from: listOrNull('string'),
      to: textOrNull,
      after: 'b',
    },
  ].flatMap((shapes) => [
    {
      ...shapes,
      over: 'rows that all hold NULL',
      records: [{ id: 'a', parts: null }],
      listed: false,
    },
    {
      ...shapes,
      over: 'rows that all hold NULL, of a stream that lists every row',
      records: [{ id: 'a', parts: null }],
      listed: true,
    },
    { ...shapes, over: 'a table with no rows', records: [], listed: false },
  ]),
  ({ change, over, from, to, after, records, listed }) =>
    test(`${change} takes its new shape in place over ${over}, keeping the rows and the checkpoint, and the next run fits`, async () => {
      await using scratch = await new TemporaryFiles().directory('elt-nested-');
      const copy = new OrdersCopy(scratch.path);
      const read = () => copy.read('SELECT id, parts FROM orders ORDER BY id');
      const changed = { properties: parts(to), listed };
      await copy.run({ properties: parts(from), records, listed });
      const stored = read();

      await copy.run({ ...changed, records: [{ id: 'b', parts: after }] });
      await copy.run({ ...changed, records: [] });

      assert.deepEqual(stored, records);
      assert.deepEqual(read(), [
        ...records,
        { id: 'b', parts: spelled(after) },
      ]);
      assert.deepEqual(copy.states, [null, { read: 1 }, { read: 2 }]);
    }),
);

test('two lists that change their item type, the first NULL in every row and the second with a value, are refused by the name of the second, and the row stays', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-nested-');
  const copy = new OrdersCopy(scratch.path);
  const lists = (type: 'integer' | 'string') => ({
    first: listOrNull(type),
    second: listOrNull(type),
  });
  await copy.run({
    properties: lists('integer'),
    records: [{ id: 'a', first: null, second: [1] }],
  });

  const refused = refusedRows(
    await copy.run({ properties: lists('string'), records: [] }).then(
      () => assert.fail('the load succeeded'),
      (error: unknown) => error,
    ),
  );

  assert.match(
    refused.message,
    /: column second is integer\[\] in the table, and is text\[\] in the stream\./,
  );
  assert.deepEqual(copy.read('SELECT id, first, second FROM orders'), [
    { id: 'a', first: null, second: '[1]' },
  ]);
});

void test.each(
  [
    {
      again: 'the same shape has its value in the stored row',
      to: list('integer'),
      value: [2],
      kept: '[1]',
    },
    {
      again: 'another shape is NULL in the stored row',
      to: list('string'),
      value: ['b'],
      kept: null,
    },
  ],
  ({ again, to, value, kept }) =>
    test(`a list that a stream loses and later has again with ${again}, takes new values, and still reads as it was at the position before it left`, async () => {
      await using scratch = await new TemporaryFiles().directory('elt-nested-');
      const copy = new OrdersCopy(scratch.path);
      const destination = new SQLiteDestination({ path: copy.path });
      await copy.run({
        properties: parts(list('integer')),
        records: [{ id: 'a', parts: [1] }],
      });
      const positions = destination.positions();
      assert.ok(!('expired' in positions), JSON.stringify(positions));
      const before = positions.at(-1);
      await copy.run({ properties: {}, records: [] });

      await copy.run({
        properties: parts(to),
        records: [{ id: 'b', parts: value }],
      });

      const reading = destination.reading(before);
      assert.ok(!('expired' in reading), JSON.stringify(reading));
      using _reading = reading;
      assert.deepEqual(
        reading.sql
          .prepare('SELECT id, parts FROM orders')
          .all()
          .map((row) => ({ ...row })),
        [{ id: 'a', parts: '[1]' }],
      );
      assert.deepEqual(copy.read('SELECT id, parts FROM orders ORDER BY id'), [
        { id: 'a', parts: kept },
        { id: 'b', parts: JSON.stringify(value) },
      ]);
      assert.deepEqual(copy.states, [null, { read: 1 }, { read: 2 }]);
    }),
);

test('the smallest and the largest numbers of a list read back equal, from its text and item by item in SQL', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-nested-');
  const copy = new OrdersCopy(scratch.path);
  const ratios = [2.5e-20, 5e-324, 1.7976931348623157e308];

  await copy.run({
    properties: {
      ratios: {
        type: 'array',
        description: 'Its ratios.',
        items: { type: 'number' },
      },
    },
    records: [{ id: 'a', ratios }],
  });

  const [order] = copy.read('SELECT ratios FROM orders');
  assert.deepEqual(JSON.parse(String(order?.ratios)), ratios);
  assert.deepEqual(
    copy
      .read(
        'SELECT ratio.value FROM orders, json_each(orders.ratios) AS ratio ORDER BY ratio.key',
      )
      .map(({ value }) => value),
    ratios,
  );
});

test('a source that starts the whole stream over with the same list shape replaces the rows in place, and no other table keeps a shape', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-nested-');
  const copy = new OrdersCopy(scratch.path);
  const properties = parts(list('integer'));
  await copy.run({ properties, records: [{ id: 'a', parts: [1] }] });

  await copy.run({
    properties,
    records: [{ id: 'b', parts: [2] }],
    resets: true,
  });

  assert.deepEqual(copy.read('SELECT id, parts FROM orders'), [
    { id: 'b', parts: '[2]' },
  ]);
  assert.deepEqual(copy.shapes(), [
    { table: 'raw_orders', column: 'parts', shape: 'integer[]' },
  ]);
});

test('an overwrite whose list changes its item type replaces the rows, and no other table keeps a shape', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-nested-');
  const copy = new OrdersCopy(scratch.path);
  const destinationSyncMode = 'overwrite';
  await copy.run({
    properties: parts(list('integer')),
    records: [{ id: 'a', parts: [1] }],
    destinationSyncMode,
  });

  await copy.run({
    properties: parts(list('string')),
    records: [{ id: 'a', parts: ['a'] }],
    destinationSyncMode,
  });

  assert.deepEqual(copy.read('SELECT id, parts FROM orders'), [
    { id: 'a', parts: '["a"]' },
  ]);
  assert.deepEqual(copy.shapes(), [
    { table: 'raw_orders', column: 'parts', shape: 'text[]' },
  ]);
});

test('a list that a stream gains evolves in place, keeping the rows and the checkpoint, also when that run fails before it commits, and a later change of its item type is refused', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-nested-');
  const copy = new OrdersCopy(scratch.path);
  await copy.run({ properties: {}, records: [{ id: 'a' }] });

  await assert.rejects(
    copy.run({
      properties: parts(list('integer')),
      records: [],
      fails: 'before its records',
    }),
    /the upstream went away/,
  );
  // Without the record, the next run would rebuild a table that already fits.
  assert.deepEqual(copy.shapes(), [
    { table: 'raw_orders', column: 'parts', shape: 'integer[]' },
  ]);
  await copy.run({
    properties: parts(list('integer')),
    records: [{ id: 'b', parts: [1] }],
  });
  const refused = refusedRows(
    await copy.run({ properties: parts(list('string')), records: [] }).then(
      () => assert.fail('the load succeeded'),
      (error: unknown) => error,
    ),
  );

  assert.match(refused.message, /column parts is integer\[\] in the table/);
  assert.deepEqual(copy.read('SELECT id, parts FROM orders ORDER BY id'), [
    { id: 'a', parts: null },
    { id: 'b', parts: '[1]' },
  ]);
  assert.deepEqual(copy.states, [null, { read: 1 }, { read: 1 }]);
});

test('a reload that a run left open goes on in the next run while the shape stays, and starts over when the item type of a list changes', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-nested-');
  const copy = new OrdersCopy(scratch.path);
  const listed = true;
  await copy.run({
    properties: parts(list('integer')),
    records: [{ id: 'a', parts: [1] }],
    listed,
  });
  const text = {
    properties: parts(list('string')),
    listed,
    fails: 'after its checkpoint',
  } as const;
  await assert.rejects(
    copy.run({ ...text, records: [{ id: 'b', parts: ['b'] }] }),
    /the upstream went away/,
  );
  await assert.rejects(
    copy.run({ ...text, records: [{ id: 'c', parts: ['c'] }] }),
    /the upstream went away/,
  );

  await copy.run({
    properties: parts(list('boolean')),
    records: [{ id: 'd', parts: [true] }],
    listed,
  });

  assert.deepEqual(copy.states, [null, null, { read: 2 }, null]);
  assert.deepEqual(copy.read('SELECT id, parts FROM orders'), [
    { id: 'd', parts: '[true]' },
  ]);
  assert.deepEqual(copy.shapes(), [
    { table: 'raw_orders', column: 'parts', shape: 'boolean[]' },
  ]);
});

void test.each(
  [
    ['an undeclared field', { city: 'Amman', zip: '11181' }],
    ['no declared field', {}],
    ['a declared field of another type', { city: 1 }],
    ['a null declared field', { city: null }],
  ] as const,
  ([fault, address]) =>
    test(`an object with ${fault} fails its copy by name, alone and as an item of a list`, async () => {
      await using scratch = await new TemporaryFiles().directory('elt-nested-');
      const copy = new OrdersCopy(scratch.path);
      const struct = {
        type: 'object',
        description: 'Where it goes.',
        properties: { city: { type: 'string' } },
        required: ['city'],
      } as const satisfies FieldSchema;
      const alone = {
        properties: { address: struct },
        records: [{ id: 'a', address }],
      };
      const item = {
        properties: {
          address: {
            type: 'array',
            description: 'Where it goes.',
            items: struct,
          },
        },
        records: [{ id: 'a', address: [address] }],
      } as const;

      await assert.rejects(copy.run(alone), {
        name: 'PipelineError',
        message: /Field "address" requires struct\(city text\) \(not null\)/,
      });
      await assert.rejects(copy.run(item), {
        name: 'PipelineError',
        message:
          /Field "address" requires struct\(city text\)\[\] \(not null\)/,
      });
    }),
);

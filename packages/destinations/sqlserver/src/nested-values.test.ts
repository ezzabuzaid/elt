import assert from 'node:assert/strict';

import { test } from '@testrig/parameterized';
import { SqlServer } from '@testrig/sqlserver';
import { SemaphoreSlim } from '@zukhruf/async';
import {
  SqlServerCheckConstraintViolationError,
  type SqlServerQueryable,
} from '@zukhruf/sql/sqlserver';

import {
  Catalog,
  Connection,
  Copy,
  type CopyConfiguration,
  type DestinationSyncMode,
  type FieldSchema,
  Pipeline,
  PipelineError,
  Source,
  StoredRowsRefusedError,
  Stream,
  type Upstream,
} from '@eltjs/elt';
import { SqlServerDatabase } from '@eltjs/sdk-microsoft-sql-server';

import {
  SqlServerDestination,
  type SqlServerLogin,
  SqlServerSyncHistory,
  warehouse,
} from './index.ts';
import { passwordLogin } from './testing/password-login.ts';

const sqlServer = new SqlServer({ environment: process.env });

const emulation = await SqlServer.emulation({ environment: process.env });

// A database of its own for one test, with the warehouse, which a host applies
// before the first load.
async function scratch() {
  await using made = new AsyncDisposableStack();
  const database = made.use(await sqlServer.database());
  const login = passwordLogin(database.config);
  const admin = made.use(new SqlServerDatabase(login).dataSource());
  await admin.query(
    `ALTER DATABASE [${database.database}] SET ALLOW_SNAPSHOT_ISOLATION ON; ALTER DATABASE [${database.database}] SET READ_COMMITTED_SNAPSHOT ON WITH ROLLBACK IMMEDIATE`,
    {},
  );
  {
    await using host = new SqlServerDatabase(login).dataSource();
    await warehouse.apply(host, { rows: 'keep' });
  }
  const kept = made.move();
  return { login, admin, [Symbol.asyncDispose]: () => kept.disposeAsync() };
}

// Reads the records of a run, then a checkpoint of its run number, and keeps
// each state that the engine gave it.
class Orders extends Source {
  readonly identity = 'orders';
  protected readonly catalog: Catalog;
  readonly #run: Run;

  constructor(stream: Stream, run: Run) {
    super();
    this.catalog = new Catalog([stream]);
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
    configuration: CopyConfiguration,
    state: unknown,
  ) {
    const { records = [], number = 1, states, fails } = this.#run;
    states?.push(state);
    const stream = configuration.stream.name;
    if (fails === 'before its records')
      throw new Error('the upstream went away');
    for (const data of records) yield { stream, data };
    yield { type: 'STATE' as const, stream, state: { run: number } };
    if (fails === 'after its checkpoint')
      throw new Error('the upstream went away');
  }
}

type Run = {
  // The fields that the run declares beside id, the key.
  readonly properties: Record<string, FieldSchema>;
  readonly records?: readonly object[];
  readonly number?: number;
  readonly states?: unknown[];
  readonly mode?: DestinationSyncMode;
  // The stream lists every row, so a refusal of its stored rows reloads it.
  readonly listed?: boolean;
  readonly target?: string;
  // When the source fails, if it does.
  readonly fails?: 'before its records' | 'after its checkpoint';
};

// The pipeline of one run of the orders copy.
function orders(login: SqlServerLogin, run: Run) {
  const {
    properties,
    mode = 'append_dedup',
    listed = false,
    target = 'orders',
  } = run;
  const fields: Record<string, FieldSchema> = {
    id: { type: 'string' },
    ...properties,
  };
  const stream = new Stream({
    name: 'orders',
    jsonSchema: {
      type: 'object',
      description: 'Orders.',
      properties: Object.fromEntries(
        Object.entries(fields).map(([name, schema]) => [
          name,
          { ...schema, description: `The ${name} of the order.` },
        ]),
      ),
      required: ['id'],
    },
    primaryKey: ['id'],
    supportedSyncModes: ['full_refresh', 'incremental'],
    sourceDefinedCursor: true,
    ...(listed && { emitsDeletes: true, listsEveryRow: true }),
  });
  const destination = new SqlServerDestination({ login });
  return new Pipeline({
    clock: globalThis,
    history: new SqlServerSyncHistory({ login }),
    connections: [
      new Connection({
        name: 'orders',
        source: new Orders(stream, run),
        destination,
        steps: [
          new Copy(stream, destination.table(target), {
            id: 'orders',
            syncMode: mode === 'append_dedup' ? 'incremental' : 'full_refresh',
            destinationSyncMode: mode,
          }),
        ],
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
}

// The type that marts.catalog shows for a column of a reader view.
async function shown(
  admin: SqlServerQueryable,
  column: string,
  target = 'orders',
) {
  const [row] = await admin.query(
    `SELECT data_type FROM marts.catalog WHERE kind = N'column' AND name = @name`,
    { name: `${target}.${column}` },
  );
  return row?.data_type;
}

async function positionsOf(login: SqlServerLogin) {
  const positions = await new SqlServerDestination({ login }).positions();
  if ('expired' in positions) assert.fail(positions.expired);
  return positions;
}

// The rows of _elt_shapes of a table that is gone. No reader sees one, and the
// next hidden table records its own over it, so only the table itself shows
// what a reload leaves.
const ownerless = (admin: SqlServerQueryable) =>
  admin.query(
    `SELECT [table] FROM _warehouse._elt_shapes WHERE OBJECT_ID(CONCAT(N'_warehouse.', [table])) IS NULL`,
    {},
  );

// The first error of a run that fails.
async function failure(running: Promise<unknown>): Promise<unknown> {
  const error = await running.then(
    () => assert.fail('the run fails'),
    (error: unknown) => error,
  );
  assert.ok(error instanceof PipelineError, String(error));
  return error.errors[0];
}

// The messages of an error and of each of its causes.
function messages(error: unknown): string {
  const each: string[] = [];
  for (let at = error; Error.isError(at); at = at.cause) each.push(at.message);
  return each.join('\n');
}

const text = { type: 'string' } as const satisfies FieldSchema;
const boolean = { type: 'boolean' } as const satisfies FieldSchema;
const integer = { type: 'integer' } as const satisfies FieldSchema;
const open = { type: 'object' } as const satisfies FieldSchema;

const list = (items: FieldSchema): FieldSchema => ({ type: 'array', items });

const struct = (properties: Record<string, FieldSchema>): FieldSchema => ({
  type: 'object',
  properties,
  required: Object.keys(properties),
});

// bottom inside levels lists or objects, each the only part of the one around
// it.
function nested(
  levels: number,
  around: (inner: unknown) => unknown,
  bottom: unknown = 'bottom',
): unknown {
  let value = bottom;
  for (let level = 0; level < levels; level += 1) value = around(value);
  return value;
}

test(
  'one stream loads a struct, a list of lists, a list of structs that hold a list, a map as key and value objects, an open object, a list of base64 strings and exact scalars, and readers get each part as it was with OPENJSON and JSON_VALUE',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const { admin } = database;
    const record = {
      id: 'a',
      address: { city: 'عمّان 😀', floor: null },
      grid: [[1, null], []],
      variants: [
        { gtin: '0012', sizes: ['S', 'M'] },
        { gtin: '0013', sizes: [] },
      ],
      attributes: [
        { key: 'color', value: 'red' },
        { key: 'color', value: 'blue' },
      ],
      extra: { z: [true, null], a: { 'a key': "it's" } },
      scans: ['AAEC/w==', ''],
      exact: {
        big: '9223372036854775807',
        price: '1234567890123456789012345678.0123456789',
        at: '2026-11-20T10:11:12.123456789Z',
      },
    };

    await orders(database.login, {
      properties: {
        address: struct({ city: text, floor: { type: ['integer', 'null'] } }),
        grid: list(list({ type: ['integer', 'null'] })),
        variants: list(struct({ gtin: text, sizes: list(text) })),
        attributes: list(struct({ key: text, value: text })),
        extra: open,
        scans: list({ type: 'string', contentEncoding: 'base64' }),
        exact: struct({
          big: { type: 'string', format: 'int64' },
          price: {
            type: 'string',
            format: 'decimal',
            precision: 38,
            scale: 10,
          },
          at: { type: 'string', format: 'date-time', precision: 9 },
        }),
      },
      records: [record],
    }).run();

    const [row] = await admin.query('SELECT * FROM marts.orders', {});
    assert.deepEqual(
      Object.fromEntries(
        Object.entries(row ?? {}).flatMap(([name, value]) =>
          name === 'id' || name === 'loaded_at'
            ? []
            : [[name, JSON.parse(String(value))]],
        ),
      ),
      Object.fromEntries(
        Object.entries(record).filter(([name]) => name !== 'id'),
      ),
    );
    assert.deepEqual(
      await admin.query(
        `SELECT DISTINCT TYPE_NAME(user_type_id) AS [type], max_length FROM sys.columns WHERE object_id = OBJECT_ID(N'marts.orders') AND name NOT IN (N'id', N'loaded_at')`,
        {},
      ),
      [{ type: 'nvarchar', max_length: -1 }],
    );
    assert.deepEqual(
      await admin.query(
        `SELECT c.name, c.data_type FROM marts.catalog AS c WHERE c.kind = N'column' AND c.name LIKE N'orders.%' ORDER BY c.name`,
        {},
      ),
      [
        {
          name: 'orders.address',
          data_type: 'struct(city text, floor integer?)',
        },
        {
          name: 'orders.attributes',
          data_type: 'struct(key text, value text)[]',
        },
        {
          name: 'orders.exact',
          data_type: 'struct(at date-time(9), big int64, price decimal(38,10))',
        },
        { name: 'orders.extra', data_type: 'json' },
        { name: 'orders.grid', data_type: 'integer?[][]' },
        { name: 'orders.id', data_type: 'nvarchar(max)' },
        { name: 'orders.loaded_at', data_type: 'datetimeoffset(3)' },
        { name: 'orders.scans', data_type: 'base64[]' },
        {
          name: 'orders.variants',
          data_type: 'struct(gtin text, sizes text[])[]',
        },
      ],
    );
    assert.deepEqual(
      await admin.query(
        `SELECT JSON_VALUE(address, '$.city') AS city, JSON_VALUE(address, '$.floor') AS floor,
           JSON_VALUE(extra, '$.a."a key"') AS [key]
         FROM marts.orders`,
        {},
      ),
      [{ city: 'عمّان 😀', floor: null, key: "it's" }],
    );
    assert.deepEqual(
      await admin.query(
        `SELECT v.gtin, s.size FROM marts.orders CROSS APPLY OPENJSON(variants) WITH (gtin nvarchar(20) '$.gtin', sizes nvarchar(max) '$.sizes' AS JSON) AS v
         OUTER APPLY OPENJSON(v.sizes) WITH (size nvarchar(10) '$') AS s ORDER BY v.gtin, s.size`,
        {},
      ),
      [
        { gtin: '0012', size: 'M' },
        { gtin: '0012', size: 'S' },
        { gtin: '0013', size: null },
      ],
    );
    assert.deepEqual(
      await admin.query(
        `SELECT a.[key], a.[value] FROM marts.orders CROSS APPLY OPENJSON(attributes) WITH ([key] nvarchar(max) '$.key', [value] nvarchar(max) '$.value') AS a ORDER BY a.[value]`,
        {},
      ),
      [
        { key: 'color', value: 'blue' },
        { key: 'color', value: 'red' },
      ],
    );
    assert.deepEqual(
      await admin.query(
        `SELECT DATALENGTH(BASE64_DECODE(CAST(s.scan AS varchar(max)))) AS bytes, e.big, CONVERT(nvarchar(50), e.price) AS price, e.at
         FROM marts.orders CROSS APPLY OPENJSON(scans) WITH (scan nvarchar(max) '$') AS s
         CROSS APPLY OPENJSON(exact) WITH (big bigint '$.big', price decimal(38, 10) '$.price', at nvarchar(40) '$.at') AS e
         ORDER BY bytes`,
        {},
      ),
      [0, 4].map((bytes) => ({
        bytes: String(bytes),
        ...record.exact,
      })),
    );
  },
);

test(
  'a list of numbers is stored as the text that JavaScript writes for each, and each reads back equal as a float, but 5e-324, which the float of SQL Server reads as 0 while the stored text keeps it',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const numbers = [
      2.5e-20, 5e-324, 1e37, 1.7976931348623157e308, 0.1, 1e21,
      123456789012345680000,
    ];

    await orders(database.login, {
      properties: { amounts: list({ type: 'number' }) },
      records: [{ id: 'a', amounts: numbers }],
    }).run();

    assert.deepEqual(
      await database.admin.query('SELECT amounts FROM marts.orders', {}),
      [
        {
          amounts:
            '[2.5e-20,5e-324,1e+37,1.7976931348623157e+308,0.1,1e+21,123456789012345680000]',
        },
      ],
    );
    const read = await database.admin.query(
      `SELECT j.v FROM marts.orders CROSS APPLY OPENJSON(amounts) WITH (v float '$') AS j ORDER BY j.v`,
      {},
    );
    assert.deepEqual(
      read.map(({ v }) => v),
      numbers
        .map((number) => (number === 5e-324 ? 0 : number))
        .toSorted((a, b) => a - b),
    );
  },
);

test(
  'a record whose objects have the same fields in another order is the version that the target holds: the pass changes no row and gives no position',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const properties = {
      extra: open,
      lines: list(struct({ sku: text, count: integer })),
    };
    await orders(database.login, {
      properties,
      records: [
        {
          id: 'a',
          extra: { b: 1, a: { d: [{ y: 1, x: 2 }], c: 2 } },
          lines: [{ sku: 'x', count: 1 }],
        },
      ],
    }).run();
    const before = await positionsOf(database.login);

    await orders(database.login, {
      properties,
      records: [
        {
          id: 'a',
          extra: { a: { c: 2, d: [{ x: 2, y: 1 }] }, b: 1 },
          lines: [{ count: 1, sku: 'x' }],
        },
      ],
      number: 2,
    }).run();
    const same = await positionsOf(database.login);
    await orders(database.login, {
      properties,
      records: [
        {
          id: 'a',
          extra: { a: { c: 2, d: [{ x: 2, y: 2 }] }, b: 1 },
          lines: [{ count: 1, sku: 'x' }],
        },
      ],
      number: 3,
    }).run();

    assert.deepEqual(same, before);
    assert.equal(
      (await positionsOf(database.login)).length,
      before.length + 1,
      'a changed value is a new version',
    );
  },
);

const storedText = (part: unknown) =>
  typeof part === 'string' ? part : JSON.stringify(part);

const reshapings = [
  {
    change: 'a list of integers becomes a list of strings',
    from: list(integer),
    value: [1],
    to: list(text),
    next: ['1'],
    shown: ['integer[]', 'text[]'],
    differs: 'is integer[] in the table, and is text[] in the stream',
  },
  {
    change: 'a struct gains a field that may be null',
    from: struct({ city: text }),
    value: { city: 'Amman' },
    to: struct({ city: text, zip: { type: ['string', 'null'] } }),
    next: { city: 'Amman', zip: null },
    shown: ['struct(city text)', 'struct(city text, zip text?)'],
    differs:
      'is struct(city text) in the table, and is struct(city text, zip text?) in the stream',
  },
  {
    change: 'an item of a list becomes nullable',
    from: list(text),
    value: ['x'],
    to: list({ type: ['string', 'null'] }),
    next: ['x', null],
    shown: ['text[]', 'text?[]'],
    differs: 'is text[] in the table, and is text?[] in the stream',
  },
  {
    change: 'a struct becomes a list',
    from: struct({ city: text }),
    value: { city: 'Amman' },
    to: list(text),
    next: ['Amman'],
    shown: ['struct(city text)', 'text[]'],
    differs: 'is struct(city text) in the table, and is text[] in the stream',
  },
  {
    change: 'a string becomes a list of strings',
    from: text,
    value: '["x"]',
    to: list(text),
    next: ['x'],
    shown: ['nvarchar(max)', 'text[]'],
    differs:
      'is nvarchar(max) with no recorded shape in the table, and is text[] in the stream',
  },
  {
    change: 'a list of strings becomes a string',
    from: list(text),
    value: ['x'],
    to: text,
    next: 'no JSON',
    shown: ['text[]', 'nvarchar(max)'],
    differs: 'is text[] in the table, and is text in the stream',
  },
] as const satisfies readonly {
  change: string;
  from: FieldSchema;
  value: unknown;
  to: FieldSchema;
  next: unknown;
  // What the catalog shows before and after the change.
  shown: readonly [string, string];
  differs: string;
}[];

void test.each(reshapings, (reshaping) => {
  const { change, from, value, to, next, differs } = reshaping;
  return test(
    `${change} over a stored value: the copy fails with a type refusal that names the column and both shapes, its row and checkpoint stay, and it loads the new shape once it is cleared`,
    { skip: emulation },
    async () => {
      await using database = await scratch();
      const { login, admin } = database;
      const states: unknown[] = [];
      await orders(login, {
        properties: { part: from },
        records: [{ id: 'a', part: value }],
        states,
      }).run();
      const stored = await admin.query('SELECT id, part FROM marts.orders', {});
      const reshaped = orders(login, {
        properties: { part: to },
        records: [{ id: 'a', part: next }],
        number: 2,
        states,
      });

      const refused = await failure(reshaped.run());

      assert.ok(refused instanceof StoredRowsRefusedError, String(refused));
      assert.equal(refused.refusal, 'type');
      assert.ok(
        refused.message.includes(
          `: column part ${differs}. Clear the copy to load it again`,
        ),
        refused.message,
      );
      assert.deepEqual(states, [null]);
      assert.deepEqual(
        await admin.query('SELECT id, part FROM marts.orders', {}),
        stored,
      );
      assert.equal(await shown(admin, 'part'), reshaping.shown[0]);

      await reshaped.clear();
      await reshaped.run();

      assert.deepEqual(
        await admin.query('SELECT id, part FROM marts.orders', {}),
        [{ id: 'a', part: storedText(next) }],
      );
      assert.equal(await shown(admin, 'part'), reshaping.shown[1]);
      assert.deepEqual(states, [null, null]);
    },
  );
});

test(
  'a changed list that holds a value is refused by its name also when a changed list before it is null in each row, and both keep the shape that they had',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const { login, admin } = database;
    const optional = (items: FieldSchema): FieldSchema => ({
      type: ['array', 'null'],
      items,
    });
    await orders(login, {
      properties: { empty: optional(integer), part: list(integer) },
      records: [{ id: 'a', empty: null, part: [1] }],
    }).run();

    const refused = await failure(
      orders(login, {
        properties: { empty: optional(text), part: list(text) },
        number: 2,
      }).run(),
    );

    assert.ok(refused instanceof StoredRowsRefusedError, String(refused));
    assert.match(
      refused.message,
      /: column part is integer\[\] in the table, and is text\[\] in the stream\./,
    );
    assert.deepEqual(
      [await shown(admin, 'empty'), await shown(admin, 'part')],
      ['integer[]', 'integer[]'],
    );
  },
);

void test.each(
  [
    ...reshapings.map((each) => ({ ...each, mode: 'append_dedup' as const })),
    { ...reshapings[0], mode: 'overwrite' as const },
  ],
  (reshaping) => {
    const { change, from, value, to, next, mode } = reshaping;
    return test(
      `${change} over a stored value in ${mode} of a stream that lists every row: the copy loads again and swaps the new shape in, and the positions of the old shape expire`,
      { skip: emulation },
      async () => {
        await using database = await scratch();
        const { login, admin } = database;
        const states: unknown[] = [];
        const copy = { mode, states, listed: true };
        await orders(login, {
          ...copy,
          properties: { part: from },
          records: [{ id: 'a', part: value }],
        }).run();
        const before = await positionsOf(login);

        const again = (number: number) =>
          orders(login, {
            ...copy,
            properties: { part: to },
            records: [{ id: 'a', part: next }],
            number,
          }).run();
        await again(2);
        const swapped = await positionsOf(login);
        const left = await ownerless(admin);
        await again(3);

        assert.deepEqual(
          await admin.query('SELECT id, part FROM marts.orders', {}),
          [{ id: 'a', part: storedText(next) }],
        );
        assert.equal(await shown(admin, 'part'), reshaping.shown[1]);
        assert.equal(swapped.length, 1);
        assert.equal(before.includes(String(swapped[0])), false);
        assert.deepEqual(
          await positionsOf(login),
          swapped,
          'the next run finds that the table fits and holds the row',
        );
        assert.deepEqual(left, []);
      },
    );
  },
);

test(
  'a list that a stream gains enters in place, keeping the rows and the checkpoint, also when that run fails before it commits a row, and a later change of its item type is refused',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const { login, admin } = database;
    const states: unknown[] = [];
    await orders(login, {
      properties: {},
      records: [{ id: 'a' }],
      states,
    }).run();
    const gains = { properties: { part: list(integer) }, number: 2, states };

    const failed = await failure(
      orders(login, { ...gains, fails: 'before its records' }).run(),
    );
    await orders(login, {
      ...gains,
      records: [{ id: 'b', part: [1] }],
    }).run();
    const refused = await failure(
      orders(login, { properties: { part: list(text) }, number: 3 }).run(),
    );

    assert.match(messages(failed), /the upstream went away/);
    assert.deepEqual(states, [null, { run: 1 }, { run: 1 }]);
    assert.match(
      messages(refused),
      /column part is integer\[\] in the table, and is text\[\] in the stream/,
    );
    assert.deepEqual(
      await admin.query('SELECT id, part FROM marts.orders ORDER BY id', {}),
      [
        { id: 'a', part: null },
        { id: 'b', part: '[1]' },
      ],
    );
    assert.equal(await shown(admin, 'part'), 'integer[]');
  },
);

test(
  'a position from after a stream gained a list still reads its rows once the stream gains another field',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const { login } = database;
    const part = list(integer);
    await orders(login, { properties: {}, records: [{ id: 'a' }] }).run();
    await orders(login, {
      properties: { part },
      records: [{ id: 'b', part: [1] }],
      number: 2,
    }).run();
    const position = (await positionsOf(login)).at(-1);

    await orders(login, { properties: { part, note: text }, number: 3 }).run();

    const read = await new SqlServerDestination({ login }).reading(position);
    if ('expired' in read) assert.fail(read.expired);
    await using _read = read;
    assert.deepEqual(
      await read.sql.query('SELECT id, part FROM marts.orders ORDER BY id', {}),
      [
        { id: 'a', part: null },
        { id: 'b', part: '[1]' },
      ],
    );
  },
);

test(
  'a reload that a run left open goes on in the next run with the same shape, and one whose list then changes its item type starts over: readers see the stored shape until the swap, and no shape of a dropped table stays',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const { login, admin } = database;
    const states: unknown[] = [];
    const reads = () =>
      admin.query('SELECT id, part FROM marts.orders ORDER BY id', {});
    const copy = (items: FieldSchema, run: Omit<Run, 'properties'>) =>
      orders(login, {
        properties: { part: list(items) },
        states,
        listed: true,
        ...run,
      }).run();
    await copy(integer, { records: [{ id: 'a', part: [1] }] });

    const opened = await failure(
      copy(text, {
        records: [{ id: 'b', part: ['b'] }],
        number: 2,
        fails: 'after its checkpoint',
      }),
    );
    const whileOpen = {
      rows: await reads(),
      shown: await shown(admin, 'part'),
    };
    await copy(text, { records: [{ id: 'c', part: ['c'] }], number: 3 });
    const resumed = { rows: await reads(), shown: await shown(admin, 'part') };
    const reopened = await failure(
      copy(boolean, {
        records: [{ id: 'd', part: [true] }],
        number: 4,
        fails: 'after its checkpoint',
      }),
    );
    await copy(integer, { records: [{ id: 'e', part: [5] }], number: 5 });

    assert.match(messages(opened), /the upstream went away/);
    assert.match(messages(reopened), /the upstream went away/);
    assert.deepEqual(whileOpen, {
      rows: [{ id: 'a', part: '[1]' }],
      shown: 'integer[]',
    });
    assert.deepEqual(resumed, {
      rows: [
        { id: 'b', part: '["b"]' },
        { id: 'c', part: '["c"]' },
      ],
      shown: 'text[]',
    });
    assert.deepEqual(await reads(), [{ id: 'e', part: '[5]' }]);
    assert.equal(await shown(admin, 'part'), 'integer[]');
    assert.deepEqual(states, [null, null, { run: 2 }, null, null]);
    assert.deepEqual(await ownerless(admin), []);
  },
);

test(
  'a nested field that is null in each stored row changes from a list to a struct and to another list in place, keeping the rows and the checkpoint, the table then holds only a list, and a position from when it held a value expires',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const { login, admin } = database;
    const states: unknown[] = [];
    const nullable = {
      properties: { part: { type: ['array', 'null'], items: text } },
      states,
    } satisfies Run;
    await orders(login, {
      ...nullable,
      records: [{ id: 'a', part: ['x'] }],
    }).run();
    const [holding] = await positionsOf(login);
    await orders(login, {
      ...nullable,
      records: [{ id: 'a', part: null }],
      number: 2,
    }).run();
    const nulled = await positionsOf(login);

    await orders(login, {
      properties: { part: struct({ city: text }) },
      number: 3,
      states,
    }).run();
    const between = await shown(admin, 'part');
    const reshaped = await positionsOf(login);
    const reading = await new SqlServerDestination({ login }).reading(holding);
    if (!('expired' in reading)) await reading[Symbol.asyncDispose]();
    await orders(login, {
      properties: { part: list(integer) },
      records: [{ id: 'b', part: [1] }],
      number: 4,
      states,
    }).run();

    assert.deepEqual(
      await admin.query('SELECT id, part FROM marts.orders ORDER BY id', {}),
      [
        { id: 'a', part: null },
        { id: 'b', part: '[1]' },
      ],
    );
    assert.deepEqual(
      [between, await shown(admin, 'part')],
      ['struct(city text)', 'integer[]'],
    );
    assert.deepEqual(states, [null, { run: 1 }, { run: 2 }, { run: 3 }]);
    assert.equal(nulled.includes(String(holding)), true);
    assert.equal(reshaped.includes(String(holding)), false);
    assert.ok('expired' in reading, 'the position reads as it was');
    await assert.rejects(
      admin.query(`UPDATE _warehouse.raw_orders SET part = N'{}'`, {}),
      SqlServerCheckConstraintViolationError,
    );
  },
);

void test.each(
  [
    {
      again: 'the same shape',
      to: list(integer),
      then: 'still reads its value, now and at the position before the drop',
      before: [{ id: 'a', part: '[1]' }],
      now: '[1]',
    },
    {
      again: 'another shape',
      to: list(text),
      then: 'has no value in the row stored before, and expires the position before the drop',
      before: 'expired',
      now: null,
    },
  ],
  ({ again, to, then, before, now }) =>
    test(
      `a list field that a stream drops and later adds back with ${again} ${then}`,
      { skip: emulation },
      async () => {
        await using database = await scratch();
        const { login, admin } = database;
        await orders(login, {
          properties: { part: list(integer) },
          records: [{ id: 'a', part: [1] }],
        }).run();
        const [position] = await positionsOf(login);
        await orders(login, { properties: {}, number: 2 }).run();

        await orders(login, {
          properties: { part: to },
          records: [{ id: 'b', part: [] }],
          number: 3,
        }).run();

        assert.deepEqual(
          await admin.query(
            'SELECT id, part FROM marts.orders ORDER BY id',
            {},
          ),
          [
            { id: 'a', part: now },
            { id: 'b', part: '[]' },
          ],
        );
        const read = await new SqlServerDestination({ login }).reading(
          position,
        );
        if ('expired' in read) assert.equal(before, 'expired', read.expired);
        else {
          await using _read = read;
          assert.deepEqual(
            await read.sql.query('SELECT id, part FROM marts.orders', {}),
            before,
          );
        }
      },
    ),
);

void test.each(
  [
    {
      fault: 'a key that its struct does not declare',
      part: { city: 'Amman', zip: '11118' },
    },
    { fault: 'no value for a key that its struct declares', part: {} },
    { fault: 'a value of another type', part: { city: 1 } },
    { fault: 'null for a key that may not be null', part: { city: null } },
  ],
  ({ fault, part }) =>
    test(
      `an object with ${fault} fails its copy, alone and as an item of a list, which names the field and its shape and loads no row`,
      { skip: emulation },
      async () => {
        await using database = await scratch();

        const fits = { city: 'Amman' };
        const alone = await failure(
          orders(database.login, {
            properties: { part: struct({ city: text }) },
            records: [
              { id: 'a', part: fits },
              { id: 'b', part },
            ],
          }).run(),
        );
        const item = await failure(
          orders(database.login, {
            properties: { part: list(struct({ city: text })) },
            records: [
              { id: 'a', part: [fits] },
              { id: 'b', part: [fits, part] },
            ],
          }).run(),
        );

        assert.match(
          messages(alone),
          /Field "part" requires struct\(city text\) \(not null\)/,
        );
        assert.match(
          messages(item),
          /Field "part" requires struct\(city text\)\[\] \(not null\)/,
        );
        assert.deepEqual(
          await database.admin.query(
            `SELECT OBJECT_ID(N'marts.orders') AS [view]`,
            {},
          ),
          [{ view: null }],
        );
      },
    ),
);

// A list of lists down to the level that holds a string.
const nestedLists = (levels: number) => {
  let field: FieldSchema = text;
  for (let level = 0; level < levels; level += 1) field = list(field);
  return field;
};

const structsAroundOpen = (structs: number) => {
  let field: FieldSchema = open;
  for (let level = 0; level < structs; level += 1)
    field = struct({ in_: field });
  return field;
};

void test.each(
  [
    { shape: '129 lists', part: nestedLists(129), levels: 129 },
    {
      shape: '130 structs around an open object',
      part: structsAroundOpen(130),
      levels: 131,
    },
  ],
  ({ shape, part, levels }) =>
    test(`a field declared as ${shape} is refused by name when the copy is configured, with no connection`, async (t) => {
      const unreached: SqlServerLogin = {
        server: 'never.invalid',
        database: 'none',
        signIn: { kind: 'password', user: 'nobody', password: 'never-sent' },
      };
      const [connection] = orders(unreached, {
        properties: { part },
      }).connections;
      assert.ok(connection);
      const catalog = await connection.source.discover({ signal: t.signal });

      assert.throws(() => connection.configure(catalog), {
        name: 'TypeError',
        message: `Field "part" nests ${levels} levels, and SQL Server reads JSON of at most 128`,
      });
    }),
);

test(
  'a field declared with 128 levels loads and reads back at its deepest level',
  { skip: emulation },
  async () => {
    await using database = await scratch();

    await orders(database.login, {
      properties: { part: nestedLists(128) },
      records: [{ id: 'a', part: nested(128, (inner) => [inner]) }],
    }).run();

    assert.deepEqual(
      await database.admin.query(
        `SELECT JSON_VALUE(part, '$${'[0]'.repeat(128)}') AS bottom FROM marts.orders`,
        {},
      ),
      [{ bottom: 'bottom' }],
    );
  },
);

test(
  'an open object of 128 levels loads and reads back at its deepest level, and a value of 129 levels, also one whose deepest object is empty, fails its copy by the name of the field',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const properties = { part: open };
    const deeper = async (part: unknown) =>
      messages(
        await failure(
          orders(database.login, {
            properties,
            records: [{ id: 'b', part }],
            number: 2,
          }).run(),
        ),
      );
    await orders(database.login, {
      properties,
      records: [{ id: 'a', part: nested(128, (in_) => ({ in_ })) }],
    }).run();

    for (const refusal of [
      await deeper(nested(129, (in_) => ({ in_ }))),
      await deeper(nested(128, (in_) => ({ in_ }), {})),
    ])
      assert.match(
        refusal,
        /Field "part" nests deeper than the 128 levels of JSON that SQL Server reads/,
      );
    assert.deepEqual(
      await database.admin.query(
        `SELECT id, JSON_VALUE(part, '$${'.in_'.repeat(128)}') AS bottom FROM marts.orders`,
        {},
      ),
      [{ id: 'a', bottom: 'bottom' }],
    );
  },
);

test(
  'the catalog shows the shape of a nested column of a reader view whose name is too long to keep the prefix of its raw table',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const target = 'o'.repeat(126);

    await orders(database.login, {
      properties: { part: list(text) },
      records: [{ id: 'a', part: ['x'] }],
      target,
    }).run();

    assert.equal(await shown(database.admin, 'part', target), 'text[]');
  },
);

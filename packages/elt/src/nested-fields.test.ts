import assert from 'node:assert/strict';

import { test } from '@zukhruf/parameterized-test';

import {
  type FieldSchema,
  Identifiers,
  type JsonValue,
  type ScalarSchema,
  type SchemaRecord,
  Stream,
  changedShapes,
  declaredFormat,
  schemaColumns,
  validateRecords,
} from './index.ts';

// A field of each nested shape, with the constraints and formats of a scalar
// inside them.
const properties = {
  id: { type: 'string' },
  address: {
    type: ['object', 'null'],
    properties: {
      city: { type: 'string', minLength: 1 },
      floor: { type: ['integer', 'null'], minimum: 0 },
    },
    required: ['city', 'floor'],
  },
  grid: {
    type: 'array',
    items: { type: ['array', 'null'], items: { type: ['number', 'null'] } },
  },
  variants: {
    type: 'array',
    items: {
      type: 'object',
      properties: {
        gtin: { type: 'string', enum: ['1', '2'] },
        images: { type: 'array', items: { type: 'string', minLength: 1 } },
      },
      required: ['gtin', 'images'],
    },
  },
  attributes: {
    type: 'array',
    items: {
      type: 'object',
      properties: { key: { type: 'string' }, value: { type: 'integer' } },
      required: ['key', 'value'],
    },
  },
  extra: { type: 'object' },
  exact: {
    type: 'object',
    properties: {
      count: { type: 'string', format: 'int64' },
      money: { type: 'string', format: 'decimal', precision: 19, scale: 4 },
      at: { type: 'string', format: 'date-time', precision: 7 },
      local: { type: 'string', format: 'date-time-local' },
      clock: { type: 'string', format: 'time-local', precision: 0 },
      day: { type: 'string', format: 'date' },
      bytes: {
        type: 'array',
        items: { type: 'string', contentEncoding: 'base64' },
      },
    },
    required: ['count', 'money', 'at', 'local', 'clock', 'day', 'bytes'],
  },
} as const;

const exact = {
  count: '9223372036854775807',
  money: '1.5000',
  at: '2026-12-24T10:11:12.1234567Z',
  local: '2026-12-24T10:11:12.123',
  clock: '10:11:12',
  day: '2026-12-24',
  bytes: ['AAEC/w=='],
};

const order = {
  id: 'a',
  address: { city: 'Amman', floor: null },
  grid: [[1.5, null], null, []],
  variants: [{ gtin: '1', images: ['a.png', 'b.png'] }],
  attributes: [
    { key: 'weight', value: 3 },
    { key: 'weight', value: 4 },
  ],
  extra: { any: [{ thing: null }, 'x', 2], none: {} },
  exact,
};

const orders = new Stream({
  name: 'orders',
  jsonSchema: { type: 'object', properties },
  supportedSyncModes: ['full_refresh'],
});

test('record validation takes a struct, a list in a list, a null item, a list in an object item, a map as key and value objects, an open object and each format inside a struct', () => {
  const records = [order, { ...order, address: null, grid: [], extra: {} }];

  assert.deepEqual(validateRecords(orders, records, 'Test'), records);
});

void test.each(
  [
    ['a struct that lacks a key', 'address', { city: 'Amman' }],
    [
      'a struct with a key it does not declare',
      'address',
      { city: 'Amman', floor: 1, street: 'x' },
    ],
    [
      'a struct that breaks a constraint',
      'address',
      { city: 'Amman', floor: -1 },
    ],
    [
      'a struct that hides a declared key behind another',
      'address',
      Object.defineProperty({ city: 'Amman', street: 'x' }, 'floor', {
        value: 1,
      }),
    ],
    ['a list in place of a struct', 'address', ['Amman', 1]],
    ['a null item of a list that has none', 'variants', [null]],
    [
      'a list inside an object item that breaks a constraint',
      'variants',
      [{ gtin: '1', images: [''] }],
    ],
    [
      'an object item outside its enum',
      'variants',
      [{ gtin: '3', images: [] }],
    ],
    ['-0 in a list in a list', 'grid', [[-0]]],
    ['NaN in a list in a list', 'grid', [[Number.NaN]]],
    ['a hole in a list', 'grid', Object.assign([], { length: 2 })],
    [
      'an integer past the safe integers in a map',
      'attributes',
      [{ key: 'a', value: 2 ** 53 }],
    ],
    ['-0 in a map', 'attributes', [{ key: 'a', value: -0 }]],
    ['a list in place of an open object', 'extra', []],
    ['a date in an open object', 'extra', { at: new Date(0) }],
    ['-0 in an open object', 'extra', { deep: [{ n: -0 }] }],
    ['an int64 with a leading zero', 'exact', { ...exact, count: '01' }],
    ['a decimal of another scale', 'exact', { ...exact, money: '1.5' }],
    ['base64 without its padding', 'exact', { ...exact, bytes: ['AAEC/w'] }],
  ] as const,
  ([problem, field, value]) =>
    test(`record validation refuses ${problem} and names only the field`, () => {
      assert.throws(
        () => validateRecords(orders, [{ ...order, [field]: value }], 'Test'),
        { name: 'TypeError', message: `Test returned invalid orders.${field}` },
      );
    }),
);

// A host that reads its schema as JSON can still give those that the type
// refuses.
const unsupported: readonly FieldSchema[] = [
  // @ts-expect-error -- a field has one value type
  { type: ['string', 'integer'] },
  // @ts-expect-error -- null stands beside a value type
  { type: 'null' },
  // @ts-expect-error -- as above
  { type: ['null'] },
  // @ts-expect-error -- a type is named once
  { type: ['string', 'string'] },
  // @ts-expect-error -- as above, beside null
  { type: ['string', 'string', 'null'] },
  // @ts-expect-error -- a field has a type
  { type: [] },
  // @ts-expect-error -- no field has this type
  { type: 'date' },
  // @ts-expect-error -- a field is a list or an object
  { type: ['array', 'object'], items: { type: 'string' } },
  // @ts-expect-error -- an item has one value type
  { type: 'array', items: { type: ['string', 'number'] } },
  // @ts-expect-error -- a list takes no format
  { type: 'array', format: 'date', items: { type: 'string' } },
  // @ts-expect-error -- a list takes no minimum
  { type: 'array', minimum: 0, items: { type: 'number' } },
  // @ts-expect-error -- a list has no properties
  { type: 'array', items: { type: 'string' }, properties: {} },
  // @ts-expect-error -- a list requires no field
  { type: 'array', items: { type: 'string' }, required: [] },
  // @ts-expect-error -- a scalar has no items
  { type: 'string', items: { type: 'string' } },
  // @ts-expect-error -- a scalar has no properties
  { type: 'string', properties: {} },
  // @ts-expect-error -- an object has no items
  { type: 'object', items: { type: 'string' } },
  // @ts-expect-error -- an object with properties requires each of them
  { type: 'object', properties: { city: { type: 'string' } } },
  // @ts-expect-error -- an object without properties requires none
  { type: 'object', required: ['city'] },
  // @ts-expect-error -- an object takes no enum
  { type: 'object', enum: ['a'] },
  { type: 'object', properties: {}, required: [] },
  {
    type: 'object',
    properties: { city: { type: 'string' } },
    required: ['city', 'street'],
  },
  {
    type: 'array',
    items: {
      type: 'object',
      properties: {
        sizes: { type: 'array', items: { type: 'integer', format: 'int64' } },
      },
      required: ['sizes'],
    },
  },
];

void test.each(unsupported, (field) =>
  test(`a stream and record validation refuse the field ${JSON.stringify(field)} without a record`, () => {
    const declared = {
      name: 'orders',
      jsonSchema: { type: 'object', properties: { field } },
    } as const;
    const refused = {
      name: 'TypeError',
      message: 'Stream orders.field declares an unsupported type',
    };

    assert.throws(
      () => new Stream({ ...declared, supportedSyncModes: ['full_refresh'] }),
      refused,
    );
    assert.throws(() => validateRecords(declared, [], 'Test'), refused);
  }),
);

test('a stream refuses a required field that its schema does not describe', () => {
  assert.throws(
    () =>
      new Stream({
        name: 'orders',
        jsonSchema: {
          type: 'object',
          properties: { id: { type: 'string' } },
          required: ['id', 'street'],
        },
        supportedSyncModes: ['full_refresh'],
      }),
    {
      name: 'TypeError',
      message: 'Stream orders does not describe field street',
    },
  );
});

// An open object of so many levels.
function nestedObject(levels: number): { [key: string]: JsonValue } {
  let value = {};
  for (let level = 1; level < levels; level++) value = { a: value };
  return value;
}

// Lists around a string, whose schema has so many levels.
function nestedList(levels: number): FieldSchema {
  let schema: FieldSchema = { type: 'string' };
  for (let level = 1; level < levels; level++)
    schema = { type: 'array', items: schema };
  return schema;
}

// Objects around a string, whose schema has two levels for each.
function nestedStruct(objects: number): FieldSchema {
  let schema: FieldSchema = { type: 'string' };
  for (let object = 0; object < objects; object++)
    schema = { type: 'object', properties: { a: schema }, required: ['a'] };
  return schema;
}

test('an open object of 1,000 levels is valid and has JSON text', () => {
  const extra = nestedObject(1000);

  validateRecords(orders, [{ ...order, extra }], 'Test');
  assert.equal(
    declaredShape(properties.extra).json(extra, 'extra', (value) => value),
    `${'{"a":'.repeat(999)}{}${'}'.repeat(999)}`,
  );
});

void test.each([1001, 100_000], (levels) =>
  test(`an open object of ${levels} levels is refused by the name of its field`, () => {
    const extra = nestedObject(levels);

    assert.throws(
      () => validateRecords(orders, [{ ...order, extra }], 'Test'),
      { name: 'TypeError', message: 'Test returned invalid orders.extra' },
    );
    assert.throws(() => declaredShape(properties.extra).json(extra, 'extra'), {
      name: 'TypeError',
      message: 'Field extra nests deeper than 1000 levels',
    });
  }),
);

test('the lists and objects around an open object count as levels of its value', () => {
  const shape = declaredShape({
    type: 'array',
    items: {
      type: 'object',
      properties: { open: { type: 'object' } },
      required: ['open'],
    },
  });

  assert.equal(shape.accepts([{ open: nestedObject(998) }]), true);
  assert.equal(shape.accepts([{ open: nestedObject(999) }]), false);
});

void test.each(
  [
    ['lists', nestedList(1000), '[]'.repeat(999)],
    ['objects', nestedStruct(499), ')'.repeat(499)],
  ] as const,
  ([kind, field, end]) =>
    test(`a stream takes ${kind} whose schema has as many levels as a field may have`, () => {
      const stream = new Stream({
        name: 'orders',
        jsonSchema: { type: 'object', properties: { field } },
        supportedSyncModes: ['full_refresh'],
      });
      const [column] = schemaColumns(stream.jsonSchema, 'Test');
      let value: unknown = 'a';
      for (let level = 0; level < (column?.shape.declaredLevels ?? 0); level++)
        value = kind === 'lists' ? [value] : { a: value };

      assert.ok(column?.shape.spelling.endsWith(end));
      validateRecords(stream, [{ field: value }], 'Test');
    }),
);

void test.each(
  [
    ['lists', nestedList(1001)],
    ['objects', nestedStruct(500)],
    ['very many lists', nestedList(100_000)],
    ['very many objects', nestedStruct(100_000)],
  ] as const,
  ([kind, field]) =>
    test(`a stream refuses ${kind} whose schema nests deeper than a field may`, () => {
      assert.throws(
        () =>
          new Stream({
            name: 'orders',
            jsonSchema: { type: 'object', properties: { field } },
            supportedSyncModes: ['full_refresh'],
          }),
        {
          name: 'TypeError',
          message: 'Stream orders.field declares an unsupported type',
          cause: new TypeError('a field schema nests at most 1000 levels'),
        },
      );
    }),
);

// A when it is the same type as B, and not only assignable to it, or never.
type Exactly<A, B> =
  (<T>(value: T) => T extends A ? 1 : 2) extends <T>(
    value: T,
  ) => T extends B ? 1 : 2
    ? A
    : never;

test('the record type of a schema of scalars, lists and object items is the type of its values', () => {
  const fields = {
    id: { type: 'string', minLength: 1 },
    count: { type: ['integer', 'null'] },
    done: { type: 'boolean' },
    seen: { type: ['array', 'null'], items: { type: 'number' } },
    copies: {
      type: 'array',
      items: {
        type: 'object',
        properties: {
          language: { type: 'string' },
          checked: { type: ['string', 'null'], format: 'date-time' },
        },
        required: ['language', 'checked'],
      },
    },
  } as const;
  const records: Exactly<
    SchemaRecord<typeof fields>,
    {
      id: string;
      count: number | null;
      done: boolean;
      seen: number[] | null;
      copies: { language: string; checked: string | null }[];
    }
  >[] = [
    {
      id: 'a',
      count: null,
      done: true,
      seen: [0.5],
      copies: [{ language: 'de', checked: null }],
    },
  ];

  assert.deepEqual(
    validateRecords(
      { name: 'flat', jsonSchema: { properties: fields } },
      records,
      'Test',
    ),
    records,
  );
});

test('the record type of a schema of four levels is the type of its values at each of them', () => {
  const fields = {
    one: {
      type: ['object', 'null'],
      properties: {
        two: {
          type: 'array',
          items: {
            type: ['object', 'null'],
            properties: {
              three: { type: 'array', items: { type: ['integer', 'null'] } },
              open: { type: ['object', 'null'] },
            },
            required: ['three', 'open'],
          },
        },
      },
      required: ['two'],
    },
  } as const;
  const records: Exactly<
    SchemaRecord<typeof fields>,
    {
      one: {
        two: ({
          three: (number | null)[];
          open: { [key: string]: JsonValue } | null;
        } | null)[];
      } | null;
    }
  >[] = [
    { one: { two: [null, { three: [1, null], open: { any: [true] } }] } },
    { one: null },
  ];

  assert.deepEqual(
    validateRecords(
      { name: 'deep', jsonSchema: { properties: fields } },
      records,
      'Test',
    ),
    records,
  );
});

type ScalarKeyword = Exclude<keyof ScalarSchema, 'description'>;

test('a keyword that a field does not take, written as undefined, changes neither its record type nor its check', () => {
  const scalars = {
    items: { type: 'string', items: undefined },
    properties: { type: 'string', properties: undefined },
    required: { type: 'string', required: undefined },
  } as const satisfies Record<'items' | 'properties' | 'required', FieldSchema>;
  const lists = {
    enum: { type: 'array', items: { type: 'integer' }, enum: undefined },
    format: { type: 'array', items: { type: 'integer' }, format: undefined },
    precision: {
      type: 'array',
      items: { type: 'integer' },
      precision: undefined,
    },
    scale: { type: 'array', items: { type: 'integer' }, scale: undefined },
    contentEncoding: {
      type: 'array',
      items: { type: 'integer' },
      contentEncoding: undefined,
    },
    minimum: { type: 'array', items: { type: 'integer' }, minimum: undefined },
    maximum: { type: 'array', items: { type: 'integer' }, maximum: undefined },
    minLength: {
      type: 'array',
      items: { type: 'integer' },
      minLength: undefined,
    },
    properties: {
      type: 'array',
      items: { type: 'integer' },
      properties: undefined,
    },
    required: {
      type: 'array',
      items: { type: 'integer' },
      required: undefined,
    },
  } as const satisfies Record<
    ScalarKeyword | 'properties' | 'required',
    FieldSchema
  >;
  const structs = {
    enum: {
      type: 'object',
      properties: { a: { type: 'integer' } },
      required: ['a'],
      enum: undefined,
    },
    format: {
      type: 'object',
      properties: { a: { type: 'integer' } },
      required: ['a'],
      format: undefined,
    },
    precision: {
      type: 'object',
      properties: { a: { type: 'integer' } },
      required: ['a'],
      precision: undefined,
    },
    scale: {
      type: 'object',
      properties: { a: { type: 'integer' } },
      required: ['a'],
      scale: undefined,
    },
    contentEncoding: {
      type: 'object',
      properties: { a: { type: 'integer' } },
      required: ['a'],
      contentEncoding: undefined,
    },
    minimum: {
      type: 'object',
      properties: { a: { type: 'integer' } },
      required: ['a'],
      minimum: undefined,
    },
    maximum: {
      type: 'object',
      properties: { a: { type: 'integer' } },
      required: ['a'],
      maximum: undefined,
    },
    minLength: {
      type: 'object',
      properties: { a: { type: 'integer' } },
      required: ['a'],
      minLength: undefined,
    },
    items: {
      type: 'object',
      properties: { a: { type: 'integer' } },
      required: ['a'],
      items: undefined,
    },
  } as const satisfies Record<ScalarKeyword | 'items', FieldSchema>;
  const objects = {
    enum: { type: 'object', enum: undefined },
    format: { type: 'object', format: undefined },
    precision: { type: 'object', precision: undefined },
    scale: { type: 'object', scale: undefined },
    contentEncoding: { type: 'object', contentEncoding: undefined },
    minimum: { type: 'object', minimum: undefined },
    maximum: { type: 'object', maximum: undefined },
    minLength: { type: 'object', minLength: undefined },
    items: { type: 'object', items: undefined },
    properties: { type: 'object', properties: undefined },
    required: { type: 'object', required: undefined },
  } as const satisfies Record<
    ScalarKeyword | 'items' | 'properties' | 'required',
    FieldSchema
  >;

  const scalarRecords: Exactly<
    SchemaRecord<typeof scalars>,
    Record<keyof typeof scalars, string>
  >[] = [{ items: 'x', properties: 'x', required: 'x' }];
  const listRecords: Exactly<
    SchemaRecord<typeof lists>,
    Record<keyof typeof lists, number[]>
  >[] = [
    {
      enum: [1],
      format: [1],
      precision: [1],
      scale: [1],
      contentEncoding: [1],
      minimum: [1],
      maximum: [1],
      minLength: [1],
      properties: [1],
      required: [1],
    },
  ];
  const structRecords: Exactly<
    SchemaRecord<typeof structs>,
    Record<keyof typeof structs, { a: number }>
  >[] = [
    {
      enum: { a: 1 },
      format: { a: 1 },
      precision: { a: 1 },
      scale: { a: 1 },
      contentEncoding: { a: 1 },
      minimum: { a: 1 },
      maximum: { a: 1 },
      minLength: { a: 1 },
      items: { a: 1 },
    },
  ];
  const objectRecords: Exactly<
    SchemaRecord<typeof objects>,
    Record<keyof typeof objects, { [key: string]: JsonValue }>
  >[] = [
    {
      enum: { any: [null] },
      format: { any: [null] },
      precision: { any: [null] },
      scale: { any: [null] },
      contentEncoding: { any: [null] },
      minimum: { any: [null] },
      maximum: { any: [null] },
      minLength: { any: [null] },
      items: { any: [null] },
      properties: { any: [null] },
      required: { any: [null] },
    },
  ];

  assert.deepEqual(
    validateRecords(
      { name: 'scalars', jsonSchema: { properties: scalars } },
      scalarRecords,
      'Test',
    ),
    scalarRecords,
  );
  assert.deepEqual(
    validateRecords(
      { name: 'lists', jsonSchema: { properties: lists } },
      listRecords,
      'Test',
    ),
    listRecords,
  );
  assert.deepEqual(
    validateRecords(
      { name: 'structs', jsonSchema: { properties: structs } },
      structRecords,
      'Test',
    ),
    structRecords,
  );
  assert.deepEqual(
    validateRecords(
      { name: 'objects', jsonSchema: { properties: objects } },
      objectRecords,
      'Test',
    ),
    objectRecords,
  );
});

// The shape of a column of the schema field.
function declaredShape(field: FieldSchema) {
  const [column] = schemaColumns(
    { type: 'object', properties: { field } },
    'Test',
  );
  assert.ok(column);
  return column.shape;
}

test('the columns of a schema give each field its shape: its spelling, the levels it declares and whether it may be null or absent', () => {
  const columns = schemaColumns(
    {
      type: 'object',
      properties: {
        ...properties,
        blobs: {
          type: 'array',
          items: {
            type: 'array',
            items: {
              type: 'object',
              properties: { 'a, b': { type: 'object' } },
              required: ['a, b'],
            },
          },
        },
        amount: { type: 'string', format: 'decimal' },
      },
      required: ['id', 'address'],
    },
    'Test',
  );

  assert.deepEqual(
    columns.map(({ field, shape, nullable, optional }) => [
      field,
      shape.kind,
      shape.spelling,
      shape.declaredLevels,
      nullable,
      optional,
    ]),
    [
      ['id', 'scalar', 'text', 0, false, false],
      [
        'address',
        'struct',
        'struct(city text, floor integer?)',
        1,
        true,
        false,
      ],
      ['grid', 'list', 'real?[]?[]', 2, false, true],
      [
        'variants',
        'list',
        'struct(gtin text, images text[])[]',
        3,
        false,
        true,
      ],
      [
        'attributes',
        'list',
        'struct(key text, value integer)[]',
        2,
        false,
        true,
      ],
      ['extra', 'open', 'json', 1, false, true],
      [
        'exact',
        'struct',
        'struct(at date-time(7), bytes base64[], clock time-local(0), count int64, day date, local date-time-local(3), money decimal(19,4))',
        2,
        false,
        true,
      ],
      ['blobs', 'list', 'struct("a, b" json)[][]', 4, false, true],
      ['amount', 'scalar', 'decimal', 0, false, true],
    ],
  );
});

test('an object declares one level more than its deepest field, also when a field beside it is an open object', () => {
  const lists: FieldSchema = {
    type: 'array',
    items: { type: 'array', items: { type: 'string' } },
  };
  const open: FieldSchema = { type: 'object' };
  const levels = (fields: Record<string, FieldSchema>) =>
    declaredShape({
      type: 'object',
      properties: fields,
      required: Object.keys(fields),
    }).declaredLevels;

  assert.deepEqual(
    [
      levels({ id: { type: 'string' }, open }),
      levels({ lists, open }),
      levels({ open, lists }),
    ],
    [2, 3, 3],
  );
});

test('shapes that differ only in whether an item or a field may be null, or in a name that holds the mark of it, have different spellings', () => {
  const fields: readonly FieldSchema[] = [
    { type: 'array', items: { type: 'string' } },
    { type: 'array', items: { type: ['string', 'null'] } },
    { type: 'object', properties: { a: { type: 'string' } }, required: ['a'] },
    {
      type: 'object',
      properties: { a: { type: ['string', 'null'] } },
      required: ['a'],
    },
    {
      type: 'object',
      properties: { 'a?': { type: 'string' } },
      required: ['a?'],
    },
  ];

  assert.deepEqual(
    fields.map((field) => declaredShape(field).spelling),
    [
      'text[]',
      'text?[]',
      'struct(a text)',
      'struct(a text?)',
      'struct("a?" text)',
    ],
  );
});

test('the JSON text of a shape is the same for two values that differ only in key order, and a store can spell each string and key', () => {
  const shape = declaredShape(properties.extra);

  assert.equal(
    shape.json({ b: [{ z: 2.5e-20, a: 1e37 }], a: null }, 'extra'),
    '{"a":null,"b":[{"a":1e+37,"z":2.5e-20}]}',
  );
  assert.equal(
    shape.json({ a: null, b: [{ a: 1e37, z: 2.5e-20 }] }, 'extra'),
    '{"a":null,"b":[{"a":1e+37,"z":2.5e-20}]}',
  );
  assert.equal(
    shape.json({ b: 1, '\0a': ['x\0', { 'c\0': '\0' }] }, 'extra', (value) =>
      value.replaceAll('\0', ''),
    ),
    '{"a":["x",{"c":""}],"b":1}',
  );
});

void test.each(
  [{ 'k\0': 1, k: 2 }, { k: 2, 'k\0': 1 }, { list: [{ 'k\0': 1, k: 2 }] }],
  (value) =>
    test(`the JSON text of ${JSON.stringify(value)} is refused for a store that spells two of its keys the same`, () => {
      assert.throws(
        () =>
          declaredShape(properties.extra).json(value, 'extra', (text) =>
            text.replaceAll('\0', ''),
          ),
        {
          name: 'TypeError',
          message:
            'Field extra has an object with two keys that are stored as one',
        },
      );
    }),
);

void test.each(
  [
    [
      'a struct',
      properties.address,
      Object.assign(Object.create({ toJSON: () => ({ secret: 1 }) }), {
        city: 'Amman',
        floor: 1,
      }),
      '{"city":"Amman","floor":1}',
    ],
    [
      'a list',
      { type: 'array', items: { type: 'string' } },
      Object.assign(['x'], { toJSON: () => ['y', 'z'] }),
      '["x"]',
    ],
    [
      'an open object',
      properties.extra,
      Object.defineProperty({ a: 'x' }, 'toJSON', { value: () => 'gone' }),
      '{"a":"x"}',
    ],
  ] as const satisfies readonly (readonly [
    string,
    FieldSchema,
    unknown,
    string,
  ])[],
  ([kind, field, value, json]) =>
    test(`the JSON text of ${kind} holds what the shape accepted, and not what a toJSON of the value returns`, () => {
      const shape = declaredShape(field);

      assert.equal(shape.accepts(value), true);
      assert.equal(shape.json(value, 'field'), json);
      assert.equal(
        shape.json(value, 'field', (text) => text),
        json,
      );
    }),
);

class Page {
  readonly a: string;

  constructor(a: string) {
    this.a = a;
  }
}

void test.each(
  [
    [
      'a string in a struct',
      {
        type: 'object',
        properties: { a: { type: 'string' } },
        required: ['a'],
      },
      new Page('x\ud800'),
      '{"a":"x"}',
    ],
    [
      'a key in a struct',
      {
        type: 'object',
        properties: { 'x\ud800': { type: 'string' } },
        required: ['x\ud800'],
      },
      { 'x\ud800': 'a' },
      '{"x":"a"}',
    ],
    [
      'a string in a list',
      { type: 'array', items: { type: 'string' } },
      ['a', 'x\ud800'],
      '["a","x"]',
    ],
    [
      'a key in a list of open objects',
      { type: 'array', items: { type: 'object' } },
      [{ 'x\ud800': 1 }],
      '[{"x":1}]',
    ],
    [
      'a string in an open object',
      { type: 'object' },
      { deep: [{ a: 'x\ud800' }] },
      '{"deep":[{"a":"x"}]}',
    ],
    [
      'a key in an open object',
      { type: 'object' },
      { deep: { 'x\ud800': 1 } },
      '{"deep":{"x":1}}',
    ],
  ] as const satisfies readonly (readonly [
    string,
    FieldSchema,
    unknown,
    string,
  ])[],
  ([place, field, value, json]) =>
    test(`the JSON text of ${place} with a lone surrogate is refused by the name of its field, unless the store spells it without one`, () => {
      const shape = declaredShape(field);
      const refused = {
        name: 'TypeError',
        message: 'Field extra has a lone surrogate',
      };

      assert.equal(shape.accepts(value), true);
      assert.throws(() => shape.json(value, 'extra'), refused);
      assert.throws(
        () => shape.json(value, 'extra', (text) => text.toUpperCase()),
        refused,
      );
      assert.equal(
        shape.json(value, 'extra', (text) => text.replaceAll('\ud800', '')),
        json,
      );
    }),
);

test('the JSON text of a string that the store itself spells with a lone surrogate is refused', () => {
  assert.throws(
    () =>
      declaredShape(properties.extra).json({ a: '😀' }, 'extra', (text) =>
        text === 'a' ? text : text.slice(0, 1),
      ),
    { name: 'TypeError', message: 'Field extra has a lone surrogate' },
  );
});

test('record validation refuses an unsupported schema on each call, with the name of the stream that gives it', () => {
  const field: FieldSchema = { type: 'object', properties: {}, required: [] };
  const jsonSchema = { properties: { field } };

  const refuses = (name: string) =>
    assert.throws(
      () => validateRecords({ name, jsonSchema }, [{ field: {} }], 'Test'),
      {
        name: 'TypeError',
        message: `Stream ${name}.field declares an unsupported type`,
      },
    );

  refuses('orders');
  refuses('orders');
  refuses('returns');
});

// A stream whose one field is a string of at least minLength.
function idStream(name: string, minLength: number): Stream {
  return new Stream({
    name,
    jsonSchema: {
      type: 'object',
      properties: { id: { type: 'string', minLength } },
    },
    supportedSyncModes: ['full_refresh'],
  });
}

test('two streams of equal schemas each check their records, on each call', () => {
  const orders = idStream('orders', 1);
  const returns = idStream('returns', 1);
  const checks = (stream: Stream) => {
    validateRecords(stream, [{ id: 'a' }], 'Test');
    assert.throws(() => validateRecords(stream, [{ id: '' }], 'Test'), {
      name: 'TypeError',
      message: `Test returned invalid ${stream.name}.id`,
    });
  };

  checks(orders);
  checks(returns);
  checks(orders);
});

test('two streams of one name each check their records against their own schema', () => {
  const loose = idStream('orders', 1);
  const strict = idStream('orders', 2);

  validateRecords(loose, [{ id: 'a' }], 'Test');
  assert.throws(() => validateRecords(strict, [{ id: 'a' }], 'Test'), {
    name: 'TypeError',
    message: 'Test returned invalid orders.id',
  });
});

test('a stream checks records against the schema it was made with, after its source changes that schema', () => {
  const kinds = ['a'];
  const id: { type: 'string'; minLength: number } = {
    type: 'string',
    minLength: 1,
  };
  const stream = new Stream({
    name: 'orders',
    jsonSchema: {
      type: 'object',
      properties: { id, kind: { type: 'string', enum: kinds } },
    },
    supportedSyncModes: ['full_refresh'],
  });

  id.minLength = 5;
  kinds.push('b');

  validateRecords(stream, [{ id: 'x', kind: 'a' }], 'Test');
  assert.throws(
    () => validateRecords(stream, [{ id: 'x', kind: 'b' }], 'Test'),
    { name: 'TypeError', message: 'Test returned invalid orders.kind' },
  );
});
class ExactIdentifiers extends Identifiers {
  protected readonly maxBytes = Infinity;
  protected readonly ownColumns = [];

  key(name: string): string {
    return name;
  }
}

// A store that takes parts and Parts for one name, as SQLite and SQL Server do.
class FoldingIdentifiers extends ExactIdentifiers {
  override key(name: string): string {
    return name.toLowerCase();
  }
}

const exactNames = new ExactIdentifiers();
const texts = declaredShape({ type: 'array', items: { type: 'string' } });
const integers = declaredShape({ type: 'array', items: { type: 'integer' } });
const decimal = declaredFormat({
  type: 'string',
  format: 'decimal',
  precision: 19,
  scale: 4,
});
assert.ok(decimal);

void test.each(
  [
    {
      name: 'a list whose items change type',
      type: texts,
      stored: { type: 'TEXT', shape: 'integer[]' },
      sentence:
        'column parts is integer[] in the table, and is text[] in the stream',
    },
    {
      name: 'a list that becomes an open object',
      type: declaredShape({ type: 'object' }),
      stored: { type: 'jsonb', shape: 'text[]' },
      sentence:
        'column parts is text[] in the table, and is json in the stream',
    },
    {
      name: 'a list over a column with no recorded shape',
      type: texts,
      stored: { type: 'nvarchar(max)', shape: null },
      sentence:
        'column parts is nvarchar(max) with no recorded shape in the table, and is text[] in the stream',
    },
    {
      name: 'a scalar kind over a stored list',
      type: 'text',
      stored: { type: 'TEXT', shape: 'text[]' },
      sentence:
        'column parts is text[] in the table, and is text in the stream',
    },
    {
      name: 'a scalar of a format over a stored list',
      type: decimal,
      stored: { type: 'TEXT', shape: 'text[]' },
      sentence:
        'column parts is text[] in the table, and is decimal(19,4) in the stream',
    },
    {
      name: 'the shape of a scalar over a stored list',
      type: declaredShape({ type: 'integer' }),
      stored: { type: 'TEXT', shape: 'text[]' },
      sentence:
        'column parts is text[] in the table, and is integer in the stream',
    },
  ],
  ({ name, type, stored, sentence }) =>
    test(`${name} is a changed shape, and the sentence says both sides`, () => {
      const changed = changedShapes(
        [{ name: 'parts', type }],
        [{ name: 'parts', ...stored }],
        exactNames,
      );

      assert.deepEqual([...changed], [['parts', sentence]]);
    }),
);

test('a list of the recorded shape, a scalar with no recorded shape and a column of one side only are no changed shapes', () => {
  const changed = changedShapes(
    [
      { name: 'parts', type: texts },
      { name: 'title', type: 'text' },
      { name: 'amount', type: decimal },
      { name: 'count', type: declaredShape({ type: 'integer' }) },
      { name: 'added', type: integers },
    ],
    [
      { name: 'parts', type: 'TEXT', shape: 'text[]' },
      { name: 'title', type: 'TEXT', shape: null },
      { name: 'amount', type: 'REAL', shape: null },
      { name: 'count', type: 'TEXT', shape: null },
      { name: 'dropped', type: 'TEXT', shape: 'text[]' },
    ],
    exactNames,
  );

  assert.deepEqual([...changed], []);
});

test('every changed shape is given, in the order of the declared columns', () => {
  const changed = changedShapes(
    [
      { name: 'tags', type: texts },
      { name: 'same', type: texts },
      { name: 'counts', type: integers },
    ],
    [
      { name: 'counts', type: 'jsonb', shape: 'text[]' },
      { name: 'same', type: 'jsonb', shape: 'text[]' },
      { name: 'tags', type: 'text', shape: null },
    ],
    exactNames,
  );

  assert.deepEqual(
    [...changed],
    [
      [
        'tags',
        'column tags is text with no recorded shape in the table, and is text[] in the stream',
      ],
      [
        'counts',
        'column counts is text[] in the table, and is integer[] in the stream',
      ],
    ],
  );
});

test('a column name with a quote, a space and a letter outside ASCII stands in the sentence as it is', () => {
  const name = `the "Größe" of 'it'`;

  const changed = changedShapes(
    [{ name, type: texts }],
    [{ name, type: 'TEXT', shape: 'integer[]' }],
    exactNames,
  );

  assert.deepEqual(
    [...changed],
    [
      [
        name,
        `column the "Größe" of 'it' is integer[] in the table, and is text[] in the stream`,
      ],
    ],
  );
});

test('two names are one column when the destination takes them for one, and the declared name is given', () => {
  const declared = [{ name: 'Parts', type: texts }];
  const stored = [{ name: 'parts', type: 'TEXT', shape: 'integer[]' }];

  const folded = changedShapes(declared, stored, new FoldingIdentifiers());
  const apart = changedShapes(declared, stored, exactNames);

  assert.deepEqual(
    [...folded],
    [
      [
        'Parts',
        'column Parts is integer[] in the table, and is text[] in the stream',
      ],
    ],
  );
  assert.deepEqual([...apart], []);
});

import assert from 'node:assert/strict';
import { writeFile } from 'node:fs/promises';
import { join } from 'node:path';

import { TemporaryFiles } from '@zukhruf/fs';
import { test } from '@zukhruf/parameterized-test';
import { DuckDB } from '@zukhruf/testing/duckdb';
import type { SchemaElement } from 'hyparquet';
import {
  ByteWriter,
  ParquetWriter,
  parquetWriteBuffer,
} from 'hyparquet-writer';

import {
  ParquetDecimal,
  type ParquetType,
  type ParquetValue,
  openParquet,
} from './index.ts';

const root = (columns: number): SchemaElement => ({
  name: 'root',
  num_children: columns,
});

const int32 = {
  kind: 'integer',
  physical: { name: 'INT32' },
  bitWidth: 32,
  signed: true,
} as const satisfies ParquetType;
const text = {
  kind: 'string',
  physical: { name: 'BYTE_ARRAY' },
} as const satisfies ParquetType;

// Breaks when a nested value loses a null, an order, an empty list or a type
// that a scalar column keeps.
void test.each(
  [
    [
      'a list keeps a null item, and an empty list is not a null one',
      `VALUES ([1, NULL, 3]), ([]), (NULL)`,
      {
        kind: 'list',
        element: { name: 'element', nullable: true, type: int32 },
      },
      [[1, null, 3], [], null],
    ],
    [
      'a list of lists keeps each level',
      `VALUES ([[1], [], NULL, [2, 3]])`,
      {
        kind: 'list',
        element: {
          name: 'element',
          nullable: true,
          type: {
            kind: 'list',
            element: { name: 'element', nullable: true, type: int32 },
          },
        },
      },
      [[[1], [], null, [2, 3]]],
    ],
    [
      'a list of structs keeps each field, and a null struct is not one of nulls',
      `VALUES ([{'price': -0.05::DECIMAL(38,2), 'tags': ['a', NULL]}, NULL, {'price': NULL, 'tags': NULL}])`,
      {
        kind: 'list',
        element: {
          name: 'element',
          nullable: true,
          type: {
            kind: 'group',
            fields: [
              {
                name: 'price',
                nullable: true,
                type: {
                  kind: 'decimal',
                  physical: { name: 'FIXED_LEN_BYTE_ARRAY', length: 16 },
                  precision: 38,
                  scale: 2,
                },
              },
              {
                name: 'tags',
                nullable: true,
                type: {
                  kind: 'list',
                  element: { name: 'element', nullable: true, type: text },
                },
              },
            ],
          },
        },
      },
      [
        [
          { price: new ParquetDecimal(-5n, 2), tags: ['a', null] },
          null,
          { price: null, tags: null },
        ],
      ],
    ],
    [
      'a map keeps the type and the order of its keys, and a key named __proto__',
      `VALUES (MAP {'b': 1, '10': 2, '2': NULL, '__proto__': 4}), (MAP {}), (NULL)`,
      {
        kind: 'map',
        key: { name: 'key', nullable: false, type: text },
        value: { name: 'value', nullable: true, type: int32 },
      },
      [
        [
          { key: 'b', value: 1 },
          { key: '10', value: 2 },
          { key: '2', value: null },
          { key: '__proto__', value: 4 },
        ],
        [],
        null,
      ],
    ],
    [
      'a map with a struct for a key keeps two keys',
      `VALUES (MAP {{'k': 1}: 'v', {'k': 2}: 'w'})`,
      {
        kind: 'map',
        key: {
          name: 'key',
          nullable: false,
          type: {
            kind: 'group',
            fields: [{ name: 'k', nullable: true, type: int32 }],
          },
        },
        value: { name: 'value', nullable: true, type: text },
      },
      [
        [
          { key: { k: 1 }, value: 'v' },
          { key: { k: 2 }, value: 'w' },
        ],
      ],
    ],
  ] as const satisfies readonly (readonly [
    string,
    string,
    ParquetType,
    readonly ParquetValue[],
  ])[],
  ([name, sql, type, values]) =>
    test(name, async () => {
      await using scratch = await new TemporaryFiles().directory(
        'codec-parquet-',
      );
      await using database = await new DuckDB().database();
      const path = join(scratch.path, 'nested.parquet');
      await database.connection.run(
        `COPY (SELECT col0 AS x FROM (${sql})) TO '${path}' (FORMAT parquet)`,
      );
      await using file = await openParquet(path);

      assert.deepEqual(file.columns[0]?.type, type);
      assert.deepEqual(
        await file.rowGroups[0]?.rows(),
        values.map((value) => [value]),
      );
    }),
);

// Breaks when a map is an object, which holds one value for a key.
test('a map keeps a key that it holds twice', async () => {
  await using scratch = await new TemporaryFiles().directory('codec-parquet-');
  const path = join(scratch.path, 'map.parquet');
  const entries = [
    { key: 'a', value: 1 },
    { key: 'a', value: 2 },
  ];
  await writeFile(
    path,
    new Uint8Array(
      parquetWriteBuffer({
        schema: [
          root(1),
          {
            name: 'counts',
            converted_type: 'MAP',
            repetition_type: 'REQUIRED',
            num_children: 1,
          },
          { name: 'key_value', repetition_type: 'REPEATED', num_children: 2 },
          {
            name: 'key',
            type: 'BYTE_ARRAY',
            converted_type: 'UTF8',
            repetition_type: 'REQUIRED',
          },
          { name: 'value', type: 'INT32', repetition_type: 'OPTIONAL' },
        ],
        columnData: [{ name: 'counts', data: [entries] }],
      }),
    ),
  );
  await using file = await openParquet(path);

  assert.deepEqual(await file.rowGroups[0]?.rows(), [[entries]]);
});

// A shape that hyparquet-writer does not write as it is. It writes the same
// levels under a schema that it knows, and the footer gets the schema of the
// shape: a leaf of Parquet stores its levels and no name.
interface Shape {
  // Below the root.
  readonly schema: readonly SchemaElement[];
  readonly written?: readonly SchemaElement[];
  readonly paths: readonly string[][];
  // The one row, as the writer takes it.
  readonly data: unknown;
  readonly type: ParquetType;
  readonly value: ParquetValue;
  // For a shape that DuckDB does not read.
  readonly duckdb?: 'refuses';
}

const group = (
  name: string,
  num_children: number,
  rest: Partial<SchemaElement> = {},
): SchemaElement => ({
  name,
  num_children,
  repetition_type: 'REQUIRED',
  ...rest,
});
const repeated = { repetition_type: 'REPEATED' } as const;
const number = (
  name: string,
  repetition_type: SchemaElement['repetition_type'] = 'REQUIRED',
): SchemaElement => ({ name, type: 'INT32', repetition_type });

const listType = (name: string, type: ParquetType): ParquetType => ({
  kind: 'list',
  element: { name, nullable: false, type },
});
const groupType = (
  fields: Readonly<Record<string, ParquetType>>,
): Extract<ParquetType, { kind: 'group' }> => ({
  kind: 'group',
  fields: Object.entries(fields).map(([name, type]) => ({
    name,
    nullable: false,
    type,
  })),
});

const list = { converted_type: 'LIST' } as const;
const map = { converted_type: 'MAP' } as const;
const mapKeyValue = { converted_type: 'MAP_KEY_VALUE' } as const;

const numbers = {
  kind: 'map',
  key: { name: 'key', nullable: false, type: int32 },
  value: { name: 'value', nullable: false, type: int32 },
} as const satisfies ParquetType;

const shapes: Readonly<Record<string, Shape>> = {
  // hyparquet gives the one field in place of the struct (issue #249).
  'a list of an old writer whose repeated group is named array': {
    schema: [
      group('items', 1, list),
      group('array', 1, repeated),
      number('sku'),
    ],
    paths: [['items', 'array', 'sku']],
    data: [1, 2],
    type: listType('array', groupType({ sku: int32 })),
    value: [{ sku: 1 }, { sku: 2 }],
  },
  'a list of an old writer whose repeated group is named after the list': {
    schema: [
      group('items', 1, list),
      group('items_tuple', 1, repeated),
      number('sku'),
    ],
    paths: [['items', 'items_tuple', 'sku']],
    data: [1, 2],
    type: listType('items_tuple', groupType({ sku: int32 })),
    value: [{ sku: 1 }, { sku: 2 }],
  },
  'a list of an old writer whose repeated group has two fields': {
    schema: [
      group('items', 1, list),
      group('element', 2, repeated),
      number('sku'),
      number('size'),
    ],
    written: [
      group('items', 1, map),
      group('key_value', 2, repeated),
      number('key'),
      number('value'),
    ],
    paths: [
      ['items', 'element', 'sku'],
      ['items', 'element', 'size'],
    ],
    data: [
      { key: 1, value: 2 },
      { key: 3, value: 4 },
    ],
    type: listType('element', groupType({ sku: int32, size: int32 })),
    value: [
      { sku: 1, size: 2 },
      { sku: 3, size: 4 },
    ],
  },
  'a list of an old writer whose repeated group has a repeated field': {
    schema: [
      group('items', 1, list),
      group('element', 1, repeated),
      number('sizes', 'REPEATED'),
    ],
    written: [
      group('items', 1, list),
      group('list', 1, repeated),
      group('element', 1, list),
      group('list', 1, repeated),
      number('element'),
    ],
    paths: [['items', 'element', 'sizes']],
    data: [[1, 2], [3]],
    type: listType('element', groupType({ sizes: listType('sizes', int32) })),
    value: [{ sizes: [1, 2] }, { sizes: [3] }],
  },
  'a list of an old writer that repeats the value itself': {
    schema: [group('items', 1, list), number('element', 'REPEATED')],
    written: [
      group('items', 1, list),
      group('list', 1, repeated),
      number('element'),
    ],
    paths: [['items', 'element']],
    data: [1, 2],
    type: listType('element', int32),
    value: [1, 2],
  },
  // Old writers put MAP_KEY_VALUE on the entries, or on the map in place of MAP.
  'a map of an old writer with MAP_KEY_VALUE on its entries': {
    schema: [
      group('counts', 1, map),
      group('map', 2, { ...repeated, ...mapKeyValue }),
      number('key'),
      number('value'),
    ],
    paths: [
      ['counts', 'map', 'key'],
      ['counts', 'map', 'value'],
    ],
    data: [{ key: 1, value: 2 }],
    type: numbers,
    value: [{ key: 1, value: 2 }],
  },
  'a map of an old writer with MAP_KEY_VALUE in place of MAP': {
    schema: [
      group('counts', 1, mapKeyValue),
      group('map', 2, repeated),
      number('key'),
      number('value'),
    ],
    written: [
      group('counts', 1, map),
      group('map', 2, repeated),
      number('key'),
      number('value'),
    ],
    paths: [
      ['counts', 'map', 'key'],
      ['counts', 'map', 'value'],
    ],
    data: [{ key: 1, value: 2 }],
    type: numbers,
    value: [{ key: 1, value: 2 }],
    duckdb: 'refuses',
  },
  // The format lets a MAP leave the value out, for a set of keys.
  'a map with no value, as the groups that it stores': {
    schema: [
      group('tags', 1, map),
      group('key_value', 1, repeated),
      number('key'),
    ],
    paths: [['tags', 'key_value', 'key']],
    data: { key_value: [1, 2] },
    type: {
      kind: 'unknown',
      annotation: 'MAP',
      type: groupType({
        key_value: listType('key_value', groupType({ key: int32 })),
      }),
    },
    value: { key_value: [{ key: 1 }, { key: 2 }] },
    duckdb: 'refuses',
  },
  // FILE is the field 19 of the union LogicalType of the format.
  'a group with an annotation that this package does not know': {
    schema: [
      group('file', 2, { logical_type: { type: 'FILE' } }),
      number('offset'),
      number('length'),
    ],
    paths: [
      ['file', 'offset'],
      ['file', 'length'],
    ],
    data: { offset: 1, length: 2 },
    type: {
      kind: 'unknown',
      annotation: 19,
      type: groupType({ offset: int32, length: int32 }),
    },
    value: { offset: 1, length: 2 },
  },
};

// Breaks when a rule of the format for the groups of old writers is dropped: a
// struct then reads as its one field, or a list as a struct.
void test.each(
  Object.entries(shapes),
  ([name, { schema, written = schema, paths, data, type, value, duckdb }]) =>
    test(`${name} keeps each value and its type`, async () => {
      await using scratch = await new TemporaryFiles().directory(
        'codec-parquet-',
      );
      await using database = await new DuckDB().database();
      const path = join(scratch.path, 'shape.parquet');
      const buffer = new ByteWriter();
      const writer = new ParquetWriter({
        writer: buffer,
        schema: [root(1), ...written],
        // The writer finds the statistics of a leaf by the path it wrote.
        statistics: false,
      });
      await writer.write({
        columnData: [{ name: schema[0]?.name ?? '', data: [data] }],
      });
      writer.schema = [root(1), ...schema];
      for (const { columns } of writer.row_groups)
        for (const [place, { meta_data }] of columns.entries())
          Object.assign(meta_data ?? {}, { path_in_schema: paths[place] });
      await writer.finish();
      await writeFile(path, buffer.getBytes());
      await using file = await openParquet(path);

      assert.deepEqual(file.columns, [
        { name: schema[0]?.name, nullable: false, type },
      ]);
      assert.deepEqual(await file.rowGroups[0]?.rows(), [[value]]);
      const confirmation = database.connection.runAndReadAll(
        `SELECT * FROM read_parquet('${path}')`,
      );
      if (duckdb === 'refuses')
        await assert.rejects(confirmation, /IO Error: /);
      else assert.equal((await confirmation).getRows().length, 1);
    }),
);

// Breaks when a repeated field with no LIST around it reads as one value, or as
// a list that can be null.
test('a repeated field outside a LIST is a list that is never null', async () => {
  await using scratch = await new TemporaryFiles().directory('codec-parquet-');
  const path = join(scratch.path, 'repeated.parquet');
  await writeFile(
    path,
    new Uint8Array(
      parquetWriteBuffer({
        schema: [
          root(1),
          { name: 'lines', repetition_type: 'REPEATED', num_children: 1 },
          { name: 'sku', type: 'INT32', repetition_type: 'REQUIRED' },
        ],
        // The writer wraps each item in the struct itself.
        columnData: [{ name: 'lines', data: [[1, 2], []] }],
      }),
    ),
  );
  await using file = await openParquet(path);

  assert.deepEqual(file.columns, [
    {
      name: 'lines',
      nullable: false,
      type: {
        kind: 'list',
        element: {
          name: 'lines',
          nullable: false,
          type: {
            kind: 'group',
            fields: [{ name: 'sku', nullable: false, type: int32 }],
          },
        },
      },
    },
  ]);
  assert.deepEqual(await file.rowGroups[0]?.rows(), [
    [[{ sku: 1 }, { sku: 2 }]],
    [[]],
  ]);
});

// Breaks when the metadata of GeoParquet gives the column a type that its schema
// does not say, or its value the form of GeoJSON.
test('a geometry of GeoParquet is the bytes that its schema says', async () => {
  await using scratch = await new TemporaryFiles().directory('codec-parquet-');
  await using database = await new DuckDB().database();
  const path = join(scratch.path, 'places.parquet');
  await database.connection.run(
    `COPY (SELECT 'POINT(1.5 -2)'::GEOMETRY AS place) TO '${path}' (FORMAT parquet)`,
  );
  await using file = await openParquet(path);

  assert.deepEqual(file.columns[0]?.type, {
    kind: 'bytes',
    physical: { name: 'BYTE_ARRAY' },
  });
  assert.deepEqual(
    file.keyValueMetadata.map(({ key }) => key),
    ['geo'],
  );
  assert.deepEqual(await file.rowGroups[0]?.rows(), [
    [Uint8Array.fromHex('0101000000000000000000f83f00000000000000c0')],
  ]);
});

// Breaks when hyparquet decodes the VARIANT, which rounds the decimal in it.
test('a VARIANT gives its raw parts', async () => {
  await using scratch = await new TemporaryFiles().directory('codec-parquet-');
  await using database = await new DuckDB().database();
  const path = join(scratch.path, 'variant.parquet');
  await database.connection.run(
    `COPY (SELECT {'price': 12345678901234567890.12::DECIMAL(38,2)}::VARIANT AS x) TO '${path}' (FORMAT parquet)`,
  );
  await using file = await openParquet(path);

  const type = file.columns[0]?.type;
  assert.deepEqual(
    type?.kind === 'variant' ? type.fields.map(({ name }) => name) : type,
    ['metadata', 'value', 'typed_value'],
  );
  assert.deepEqual(await file.rowGroups[0]?.rows(), [
    [
      {
        // Version 1, and a dictionary of the one name.
        metadata: Uint8Array.of(
          1,
          1,
          0,
          5,
          ...new TextEncoder().encode('price'),
        ),
        value: null,
        typed_value: {
          price: {
            value: null,
            typed_value: new ParquetDecimal(1234567890123456789012n, 2),
          },
        },
      },
    ],
  ]);
});

// Breaks when a column is found by its name, which gives the first one twice.
test('two columns of one name each give their own values', async () => {
  await using scratch = await new TemporaryFiles().directory('codec-parquet-');
  const path = join(scratch.path, 'twice.parquet');
  await writeFile(
    path,
    new Uint8Array(
      parquetWriteBuffer({
        schema: [
          root(3),
          { name: 'id', type: 'INT32', repetition_type: 'REQUIRED' },
          { name: 'id', type: 'INT32', repetition_type: 'REQUIRED' },
          { name: '__proto__', type: 'INT32', repetition_type: 'REQUIRED' },
        ],
        columnData: [
          { name: 'id', data: [1, 2] },
          { name: 'id', data: [3, 4] },
          { name: '__proto__', data: [5, 6] },
        ],
      }),
    ),
  );
  await using file = await openParquet(path);

  assert.deepEqual(
    file.columns.map(({ name }) => name),
    ['id', 'id', '__proto__'],
  );
  assert.deepEqual(await file.rowGroups[0]?.rows(), [
    [1, 3, 5],
    [2, 4, 6],
  ]);
});

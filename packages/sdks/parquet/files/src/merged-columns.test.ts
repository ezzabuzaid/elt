import assert from 'node:assert/strict';
import { writeFile } from 'node:fs/promises';
import { join } from 'node:path';

import { TemporaryFiles } from '@zukhruf/fs';
import { test } from '@zukhruf/parameterized-test';
import { DuckDB } from '@zukhruf/testing/duckdb';
import type { SchemaElement } from 'hyparquet';
import { parquetWriteBuffer } from 'hyparquet-writer';

import type { ParquetField, ParquetType } from '@eltjs/codec-parquet';

import {
  ParquetColumnConflictError,
  ParquetFolder,
  type ParquetTypeInFile,
  RepeatedParquetColumnError,
} from './index.ts';

type Write = (path: string) => Promise<void>;

const directory = () => new TemporaryFiles().directory('sdk-parquet-files-');

// The columns of a folder with the files 0.parquet, 1.parquet and so on.
async function mergeFiles(files: readonly Write[]) {
  await using folder = await directory();
  for (const [place, write] of files.entries())
    await write(join(folder.path, `${place}.parquet`));
  const listing = await new ParquetFolder({
    root: folder.path,
    globs: ['*.parquet'],
  }).list();
  return await listing.columns();
}

// A file that DuckDB writes from a query.
const query =
  (sql: string): Write =>
  async (path) => {
    await using database = await new DuckDB().database();
    await database.connection.run(
      `COPY (${sql}) TO '${path}' (FORMAT parquet)`,
    );
  };

// A file with one column `v`, of one value.
const value = (expression: string) => query(`SELECT ${expression} AS v`);

// A file of a type that DuckDB does not write: one column `v` with no rows.
const element =
  (schema: Omit<SchemaElement, 'name'>): Write =>
  (path) =>
    writeFile(
      path,
      new Uint8Array(
        parquetWriteBuffer({
          columnData: [{ name: 'v', data: [] }],
          schema: [
            { name: 'root', num_children: 1 },
            { name: 'v', repetition_type: 'REQUIRED', ...schema },
          ],
        }),
      ),
    );

const required =
  (...columns: readonly string[]): Write =>
  (path) =>
    writeFile(
      path,
      new Uint8Array(
        parquetWriteBuffer({
          columnData: columns.map((name) => ({
            name,
            type: 'INT32',
            data: [1],
            nullable: false,
          })),
        }),
      ),
    );

// A file with the variant `v`, of which the writer shreds a part into columns of
// the shape.
const shredded =
  (expression: string, shape: string): Write =>
  async (path) => {
    await using database = await new DuckDB().database();
    await database.connection.run(
      `COPY (SELECT ${expression}::VARIANT AS v) TO '${path}' (FORMAT parquet, SHREDDING {v: '${shape}'})`,
    );
  };

interface Conflict {
  readonly name: string;
  readonly files: readonly [Write, Write];
  readonly columnPath: readonly string[];
  // That of each file.
  readonly types: readonly [ParquetType, ParquetType];
}

// The two files in each order, since the first type picks how the types merge.
const inBothOrders = (
  name: string,
  one: Write,
  other: Write,
  columnPath: readonly string[],
  oneType: ParquetType,
  otherType: ParquetType,
): Conflict[] => [
  { name, files: [one, other], columnPath, types: [oneType, otherType] },
  {
    name: `${name}, the other way round,`,
    files: [other, one],
    columnPath,
    types: [otherType, oneType],
  },
];

const integer = (bitWidth: 8 | 16 | 32, signed = true): ParquetType => ({
  kind: 'integer',
  physical: { name: 'INT32' },
  bitWidth,
  signed,
});
const int64: ParquetType = {
  kind: 'integer',
  physical: { name: 'INT64' },
  bitWidth: 64,
  signed: true,
};
const uint64: ParquetType = { ...int64, signed: false };
const float: ParquetType = {
  kind: 'float',
  physical: { name: 'FLOAT' },
  bitWidth: 32,
};
const double: ParquetType = {
  kind: 'float',
  physical: { name: 'DOUBLE' },
  bitWidth: 64,
};
const decimal = (
  name: 'INT32' | 'INT64' | 'BYTE_ARRAY',
  precision: number,
  scale: number,
): ParquetType => ({ kind: 'decimal', physical: { name }, precision, scale });
const timestamp = (
  unit: 'micros' | 'nanos',
  isAdjustedToUTC = false,
): ParquetType => ({
  kind: 'timestamp',
  physical: { name: 'INT64' },
  unit,
  isAdjustedToUTC,
});
const time = (unit: 'micros' | 'nanos'): ParquetType => ({
  kind: 'time',
  physical: { name: 'INT64' },
  unit,
  isAdjustedToUTC: true,
});
const date: ParquetType = { kind: 'date', physical: { name: 'INT32' } };
const bytes: ParquetType = { kind: 'bytes', physical: { name: 'BYTE_ARRAY' } };
const text: ParquetType = { kind: 'string', physical: { name: 'BYTE_ARRAY' } };

const nullable = (name: string, type: ParquetType): ParquetField => ({
  name,
  nullable: true,
  type,
});

const utcTime = (unit: 'MILLIS' | 'MICROS' | 'NANOS') =>
  element({
    type: unit === 'MILLIS' ? 'INT32' : 'INT64',
    logical_type: { type: 'TIME', isAdjustedToUTC: true, unit },
  });
const fixedBytes = (type_length: number) =>
  element({ type: 'FIXED_LEN_BYTE_ARRAY', type_length });
const optionalInteger = element({
  type: 'INT32',
  repetition_type: 'OPTIONAL',
});
// Required, so nothing but its type says that it has nulls.
const onlyNulls = element({
  type: 'INT32',
  logical_type: { type: 'NULL' },
});

// Breaks when a type is narrower than one of the files needs, so a value is cut,
// or wider than both need.
void test.each<[string, Write, Write, ParquetType]>(
  [
    ['INT8 and INT64', value('1::TINYINT'), value('1::BIGINT'), int64],
    ['INT8 and INT16', value('1::TINYINT'), value('1::SMALLINT'), integer(16)],
    [
      'UINT8 and UINT32',
      value('1::UTINYINT'),
      value('1::UINTEGER'),
      integer(32, false),
    ],
    ['UINT32 and UINT64', value('1::UINTEGER'), value('1::UBIGINT'), uint64],
    ['UINT8 and INT8', value('1::UTINYINT'), value('1::TINYINT'), integer(16)],
    ['UINT8 and INT32', value('1::UTINYINT'), value('1::INTEGER'), integer(32)],
    [
      'UINT16 and INT16',
      value('1::USMALLINT'),
      value('1::SMALLINT'),
      integer(32),
    ],
    ['UINT32 and INT8', value('1::UINTEGER'), value('1::TINYINT'), int64],
    ['FLOAT and DOUBLE', value('1::FLOAT'), value('1::DOUBLE'), double],
    [
      'FLOAT16 and FLOAT',
      element({
        type: 'FIXED_LEN_BYTE_ARRAY',
        type_length: 2,
        logical_type: { type: 'FLOAT16' },
      }),
      value('1::FLOAT'),
      float,
    ],
    [
      // Neither of the two holds the whole digits of one and the scale of the
      // other.
      'DECIMAL(9,0) and DECIMAL(9,4)',
      value('1::DECIMAL(9,0)'),
      value('1::DECIMAL(9,4)'),
      decimal('INT64', 13, 4),
    ],
    [
      'DECIMAL(4,1) and DECIMAL(5,3)',
      value('1::DECIMAL(4,1)'),
      value('1::DECIMAL(5,3)'),
      decimal('INT32', 6, 3),
    ],
    // The most digits that an INT32 and an INT64 hold, and one more of each.
    ...(
      [
        [8, 'INT32'],
        [9, 'INT64'],
        [17, 'INT64'],
        [18, 'BYTE_ARRAY'],
      ] as const
    ).map(([digits, stored]): [string, Write, Write, ParquetType] => [
      `DECIMAL(${digits},0) and DECIMAL(${digits},1), of ${digits + 1} digits,`,
      value(`1::DECIMAL(${digits},0)`),
      value(`1::DECIMAL(${digits},1)`),
      decimal(stored, digits + 1, 1),
    ]),
    [
      'DECIMAL(38,0) and DECIMAL(38,38), of more digits than DuckDB has',
      value('1::DECIMAL(38,0)'),
      value('0::DECIMAL(38,38)'),
      decimal('BYTE_ARRAY', 76, 38),
    ],
    ['TIME in ms and us', utcTime('MILLIS'), utcTime('MICROS'), time('micros')],
    ['TIME in ms and ns', utcTime('MILLIS'), utcTime('NANOS'), time('nanos')],
    [
      'TIMESTAMP in ms and us',
      value("'2024-01-01'::TIMESTAMP_MS"),
      value("'2024-01-01'::TIMESTAMP"),
      timestamp('micros'),
    ],
    [
      'TIMESTAMP in us and ns',
      value("'2024-01-01'::TIMESTAMP"),
      value("'2024-01-01'::TIMESTAMP_NS"),
      timestamp('nanos'),
    ],
    [
      'bytes of a fixed length and of another',
      fixedBytes(4),
      fixedBytes(8),
      bytes,
    ],
    [
      'a list of INT32 and of INT64',
      value('[1::INTEGER]'),
      value('[1::BIGINT]'),
      { kind: 'list', element: nullable('element', int64) },
    ],
    [
      'a map to INT32 and to INT64',
      value('MAP {1::INTEGER: 1::INTEGER}'),
      value('MAP {1::BIGINT: 1::BIGINT}'),
      {
        kind: 'map',
        key: { name: 'key', nullable: false, type: int64 },
        value: nullable('value', int64),
      },
    ],
    [
      'a list of lists of groups, member by member',
      value("[[{'price': 1::DECIMAL(9,0), 'note': 'a'}]]"),
      value("[[{'tax': 1::DOUBLE, 'price': 1::DECIMAL(9,4)}]]"),
      {
        kind: 'list',
        element: nullable('element', {
          kind: 'list',
          element: nullable('element', {
            kind: 'group',
            fields: [
              nullable('price', decimal('INT64', 13, 4)),
              nullable('note', text),
              nullable('tax', double),
            ],
          }),
        }),
      },
    ],
  ],
  ([name, one, other, type]) =>
    test(`${name} have one type that holds both, in each order of the files`, async () => {
      const forward = await mergeFiles([one, other]);
      const backward = await mergeFiles([other, one]);

      const types = [forward, backward].map(({ merged }) =>
        merged.map((column) => withSortedFields(column.type)),
      );
      const sorted = withSortedFields(type);
      assert.deepEqual(types, [[sorted], [sorted]]);
    }),
);

// Breaks when a column with only nulls gives its type to one with values, or
// stops a source whose first export was empty.
test('a column of only nulls takes the type of the others, and is nullable', async () => {
  const filled = element({ type: 'INT32' });

  assert.deepEqual((await mergeFiles([filled])).merged, [
    { name: 'v', nullable: false, type: integer(32) },
  ]);
  for (const files of [
    [filled, onlyNulls],
    [onlyNulls, filled],
  ])
    assert.deepEqual((await mergeFiles(files)).merged, [
      nullable('v', integer(32)),
    ]);
  assert.deepEqual((await mergeFiles([onlyNulls, onlyNulls])).merged, [
    nullable('v', { kind: 'null', physical: { name: 'INT32' } }),
  ]);
});

// Breaks when the first file alone says whether a column has nulls.
void test.each<[string, Write, Write]>(
  [
    ['the first', element({ type: 'INT32' }), optionalInteger],
    ['the last', optionalInteger, element({ type: 'INT32' })],
  ],
  ([name, one, other]) =>
    test(`a column that only ${name} file requires is nullable`, async () => {
      assert.deepEqual((await mergeFiles([one, other])).merged, [
        nullable('v', integer(32)),
      ]);
    }),
);

// Breaks when a value would be rounded, cut or read as another thing, or when
// the error does not say which files to look at.
void test.each<Conflict>(
  [
    ...inBothOrders(
      // DuckDB with union_by_name reads 9007199254740993 as 9007199254740992.
      'INT64 and DOUBLE',
      value('9007199254740993::BIGINT'),
      value('0.5::DOUBLE'),
      ['v'],
      int64,
      double,
    ),
    ...inBothOrders(
      'an integer and a text',
      value('1::INTEGER'),
      value("'1'"),
      ['v'],
      integer(32),
      text,
    ),
    ...inBothOrders(
      'an integer and a decimal',
      value('1::INTEGER'),
      value('1::DECIMAL(18,0)'),
      ['v'],
      integer(32),
      decimal('INT64', 18, 0),
    ),
    ...inBothOrders(
      'UINT64 and INT8',
      value('1::UBIGINT'),
      value('1::TINYINT'),
      ['v'],
      uint64,
      integer(8),
    ),
    ...inBothOrders(
      'a text and bytes',
      value("'a'"),
      value("'a'::BLOB"),
      ['v'],
      text,
      bytes,
    ),
    ...inBothOrders(
      'a time in UTC and a local one',
      value("'2024-01-01'::TIMESTAMP"),
      value("'2024-01-01'::TIMESTAMPTZ"),
      ['v'],
      timestamp('micros'),
      timestamp('micros', true),
    ),
    ...inBothOrders(
      'a date and a timestamp',
      value("'2024-01-01'::DATE"),
      value("'2024-01-01'::TIMESTAMP"),
      ['v'],
      date,
      timestamp('micros'),
    ),
    ...inBothOrders(
      'a value and a list of it',
      value('1::INTEGER'),
      value('[1::INTEGER]'),
      ['v'],
      integer(32),
      { kind: 'list', element: nullable('element', integer(32)) },
    ),
    ...inBothOrders(
      'the items of two lists',
      value('[1::INTEGER]'),
      value("['a']"),
      ['v', 'element'],
      integer(32),
      text,
    ),
    ...inBothOrders(
      'the keys of two maps',
      value('MAP {1::INTEGER: 1}'),
      value("MAP {'a': 1}"),
      ['v', 'key'],
      integer(32),
      text,
    ),
    ...inBothOrders(
      'a field of the groups in two lists',
      value("[{'id': 1, 'price': 1::BIGINT}]"),
      value("[{'id': 1, 'price': 1::DOUBLE}]"),
      ['v', 'element', 'price'],
      int64,
      double,
    ),
  ],
  ({ name, files, columnPath, types: [one, other] }) =>
    test(`${name} have no such type, and the error names the column, the types and the files`, async () => {
      await assertConflict(files, (error) => {
        assert.deepEqual(error.columnPath, columnPath);
        assert.deepEqual(error.types.toSorted(byFile), [
          { file: '0.parquet', type: one },
          { file: '1.parquet', type: other },
        ]);
        for (const part of [
          `"${columnPath.join('.')}"`,
          '"0.parquet"',
          '"1.parquet"',
        ])
          assert.ok(
            error.message.includes(part),
            `${part} in ${error.message}`,
          );
      });
    }),
);

// Breaks when the error spells a type as the objects of the codec do, or leaves
// out the part by which two types differ.
void test.each<[string, Write]>(
  [
    ['BOOLEAN', value('true')],
    ['INT8', value('1::TINYINT')],
    ['UINT64', value('1::UBIGINT')],
    [
      'FLOAT16',
      element({
        type: 'FIXED_LEN_BYTE_ARRAY',
        type_length: 2,
        logical_type: { type: 'FLOAT16' },
      }),
    ],
    ['FLOAT', value('1::FLOAT')],
    ['DOUBLE', value('1::DOUBLE')],
    ['DECIMAL(9, 4)', value('1::DECIMAL(9,4)')],
    ['DATE', value("'2024-01-01'::DATE")],
    ['TIME(millis, UTC)', utcTime('MILLIS')],
    ['TIMESTAMP(micros, no zone)', value("'2024-01-01'::TIMESTAMP")],
    ['TIMESTAMP(micros, UTC)', value("'2024-01-01'::TIMESTAMPTZ")],
    ['INT96', element({ type: 'INT96' })],
    ['UUID', value('uuid()')],
    ['BYTE_ARRAY', value("'a'::BLOB")],
    ['FIXED_LEN_BYTE_ARRAY(4)', fixedBytes(4)],
    [
      'GEOMETRY(OGC:CRS84)',
      element({ type: 'BYTE_ARRAY', logical_type: { type: 'GEOMETRY' } }),
    ],
    [
      'VARIANT<"metadata": BYTE_ARRAY, "value": optional BYTE_ARRAY, "typed_value": optional INT32>',
      value('1::VARIANT'),
    ],
    ['LIST<optional LIST<optional INT64>>', value('[[1::BIGINT]]')],
    [
      'MAP<DATE, optional DOUBLE>',
      value("MAP {'2024-01-01'::DATE: 1::DOUBLE}"),
    ],
    [
      'GROUP<"id": optional INT32, "unit price": optional DECIMAL(9, 2)>',
      value(`{'id': 1, 'unit price': 1::DECIMAL(9,2)}`),
    ],
    [
      'INT64 annotated as DATE',
      element({ type: 'INT64', logical_type: { type: 'DATE' } }),
    ],
  ],
  ([spelled, write]) =>
    test(`the error spells a type as ${spelled}`, async () => {
      await assertConflict([write, value("'x'")], ({ message }) => {
        assert.equal(
          message,
          `No type holds every value of the column "v": it is ${spelled} in "0.parquet" and STRING in "1.parquet"`,
        );
      });
    }),
);

// Breaks when a caller that leaves out a column that conflicts leaves out
// another one.
void test.each<[string, Write, Write, readonly string[]]>(
  [
    [
      'column with a dot in its name',
      query(`SELECT 1::INTEGER AS "a.b"`),
      query(`SELECT 'x' AS "a.b"`),
      ['a.b'],
    ],
    [
      'field of a group',
      query("SELECT {'b': 1::INTEGER} AS a"),
      query("SELECT {'b': 'x'} AS a"),
      ['a', 'b'],
    ],
  ],
  ([name, one, other, columnPath]) =>
    test(`the error gives the names of a ${name} one by one`, async () => {
      await assertConflict([one, other], (error) => {
        assert.deepEqual(error.columnPath, columnPath);
      });
    }),
);

// Breaks when the fields of two variants are united: of the first pair, the `b`
// of one file is in its bytes, and a reader of the united type takes it for
// missing.
void test.each<[string, Write, Write]>(
  [
    [
      'of which the second file shreds a field more',
      shredded("{'a': 1, 'b': 2}", 'STRUCT(a INTEGER)'),
      shredded("{'a': 1, 'b': 2}", 'STRUCT(a INTEGER, b INTEGER)'),
    ],
    [
      'of which the first file shreds a field more',
      shredded("{'a': 1, 'b': 2}", 'STRUCT(a INTEGER, b INTEGER)'),
      shredded("{'a': 1, 'b': 2}", 'STRUCT(a INTEGER)'),
    ],
    [
      'whose values are numbers in one file and texts in the other',
      value('1::VARIANT'),
      value("'x'::VARIANT"),
    ],
  ],
  ([name, one, other]) =>
    test(`two variants ${name} are refused as the column`, async () => {
      await assertConflict([one, other], ({ columnPath, types }) => {
        assert.deepEqual(columnPath, ['v']);
        assert.deepEqual(
          types.toSorted(byFile).map(({ file, type }) => [file, type.kind]),
          [
            ['0.parquet', 'variant'],
            ['1.parquet', 'variant'],
          ],
        );
      });
    }),
);

// Breaks when each file with a variant is refused.
test('two variants of one type keep it', async () => {
  const { merged, byFile: files } = await mergeFiles([
    shredded("{'a': 1}", 'STRUCT(a INTEGER)'),
    shredded("{'a': 2}", 'STRUCT(a INTEGER)'),
  ]);

  assert.equal(merged[0]?.type.kind, 'variant');
  assert.deepEqual(merged, files.get('1.parquet')?.columns);
});

// Breaks when the error blames the first file, or gives a merged type that no
// file has.
void test.each<
  [string, readonly Write[], readonly [ParquetTypeInFile, ParquetTypeInFile]]
>(
  [
    [
      'whose last two cannot be one integer',
      [value('1::UINTEGER'), value('1::TINYINT'), value('1::UBIGINT')],
      [
        { file: '1.parquet', type: integer(8) },
        { file: '2.parquet', type: uint64 },
      ],
    ],
    [
      'whose last one is of another kind',
      [value('1::TINYINT'), value('1::INTEGER'), value("'1'")],
      [
        { file: '0.parquet', type: integer(8) },
        { file: '2.parquet', type: text },
      ],
    ],
  ],
  ([name, files, conflicting]) =>
    test(`the error of three files ${name} names the two that conflict`, async () => {
      await assertConflict(files, ({ types }) => {
        assert.deepEqual(types.toSorted(byFile), conflicting);
      });
    }),
);

// Breaks when the columns are united by place, or when a column that a later
// file dropped is lost.
test('the columns are united by name, and one that a file lacks is nullable', async () => {
  const { merged, byFile: files } = await mergeFiles([
    required('id', 'legacy'),
    required('id', 'total'),
    required('total', 'id'),
  ]);

  assert.deepEqual(merged, [
    { name: 'id', nullable: false, type: integer(32) },
    nullable('legacy', integer(32)),
    nullable('total', integer(32)),
  ]);
  assert.deepEqual(
    files
      .get('2.parquet')
      ?.columns.map((column) => [column.name, column.nullable]),
    [
      ['total', false],
      ['id', false],
    ],
  );
});

// Breaks when only a sample of the files is read: Airbyte reads the 10 newest,
// and a column that only an older one has is in none of its rows. The file in the
// middle of 21 is in no 10 from either end.
test('a column that only one of many files has is merged', async () => {
  await using folder = await directory();
  const names = Array.from(
    { length: 21 },
    (_, place) => `${String(place).padStart(2, '0')}.parquet`,
  );
  for (const [place, name] of names.entries())
    await required(
      'id',
      ...(place === 0 ? ['oldest'] : []),
      ...(place === 10 ? ['middle'] : []),
    )(join(folder.path, name));
  const listing = await new ParquetFolder({
    root: folder.path,
    globs: ['*.parquet'],
  }).list();

  const { merged, byFile: files } = await listing.columns();

  assert.deepEqual(merged, [
    { name: 'id', nullable: false, type: integer(32) },
    nullable('oldest', integer(32)),
    nullable('middle', integer(32)),
  ]);
  assert.deepEqual([...files.keys()], names);
});

// Breaks when a caller cannot see that a value of a file has another type than
// the merged column.
test('each file keeps its own type beside the merged one', async () => {
  const { merged, byFile: files } = await mergeFiles([
    value('1::INTEGER'),
    value('1::BIGINT'),
  ]);

  assert.deepEqual(
    merged.map(({ type }) => type),
    [int64],
  );
  assert.deepEqual(
    [...files].map(([file, { columns }]) => [
      file,
      columns.map(({ type }) => type),
    ]),
    [
      ['0.parquet', [integer(32)]],
      ['1.parquet', [int64]],
    ],
  );
});

// Breaks when a partition key becomes a column of the files, whose type nothing
// in the files says.
test('a partition key is no merged column', async () => {
  await using folder = await new TemporaryFiles().directory(
    'sdk-parquet-files-',
    { files: { 'year=2024/README.md': '' } },
  );
  await required('id')(join(folder.path, 'year=2024', 'a.parquet'));
  const listing = await new ParquetFolder({
    root: folder.path,
    globs: ['**/*.parquet'],
  }).list();

  const { merged, byFile: files } = await listing.columns();

  assert.deepEqual(
    merged.map(({ name }) => name),
    ['id'],
  );
  assert.deepEqual([...files.keys()], ['year=2024/a.parquet:["year","2024"]']);
});

// Breaks when one of two columns with one name is lost.
test('a file with two columns of one name is refused', async () => {
  await assert.rejects(
    mergeFiles([required('id'), required('id', 'id')]),
    (error) => {
      assert.ok(error instanceof RepeatedParquetColumnError);
      assert.equal(error.column, 'id');
      assert.equal(error.file, '1.parquet');
      return true;
    },
  );
});

test('a folder with no files has no columns', async () => {
  assert.deepEqual(await mergeFiles([]), {
    merged: [],
    byFile: new Map(),
    clashes: [],
  });
});

// Asserts that the columns of a folder with the files have no merged type.
async function assertConflict(
  files: readonly Write[],
  check: (error: ParquetColumnConflictError) => void,
): Promise<void> {
  await assert.rejects(mergeFiles(files), (error) => {
    assert.ok(error instanceof ParquetColumnConflictError, String(error));
    check(error);
    return true;
  });
}

function byFile(a: ParquetTypeInFile, b: ParquetTypeInFile): number {
  return a.file.localeCompare(b.file);
}

// The order of the fields of a group is that of the files, which the table reads
// in both orders.
function withSortedFields(type: ParquetType): ParquetType {
  if (type.kind === 'list')
    return {
      ...type,
      element: { ...type.element, type: withSortedFields(type.element.type) },
    };
  if (type.kind === 'group')
    return {
      ...type,
      fields: type.fields.toSorted((a, b) => a.name.localeCompare(b.name)),
    };
  return type;
}

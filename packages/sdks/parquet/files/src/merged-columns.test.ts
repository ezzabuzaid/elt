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
  type ParquetFolderColumns,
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
      { kind: 'bytes', physical: { name: 'BYTE_ARRAY' } },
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

// Breaks when a value would be rounded, cut or read as another thing, or when
// the error does not say which files to look at.
void test.each<[string, Write, Write, string, [string, string]]>(
  [
    [
      // DuckDB with union_by_name reads 9007199254740993 as 9007199254740992.
      'INT64 and DOUBLE',
      value('9007199254740993::BIGINT'),
      value('0.5::DOUBLE'),
      'v',
      ['integer', 'float'],
    ],
    [
      'an integer and a text',
      value('1::INTEGER'),
      value("'1'"),
      'v',
      ['integer', 'string'],
    ],
    [
      'an integer and a decimal',
      value('1::INTEGER'),
      value('1::DECIMAL(18,0)'),
      'v',
      ['integer', 'decimal'],
    ],
    [
      'UINT64 and INT8',
      value('1::UBIGINT'),
      value('1::TINYINT'),
      'v',
      ['integer', 'integer'],
    ],
    [
      'a text and bytes',
      value("'a'"),
      value("'a'::BLOB"),
      'v',
      ['string', 'bytes'],
    ],
    [
      'a time in UTC and a local one',
      value("'2024-01-01'::TIMESTAMP"),
      value("'2024-01-01'::TIMESTAMPTZ"),
      'v',
      ['timestamp', 'timestamp'],
    ],
    [
      'a date and a timestamp',
      value("'2024-01-01'::DATE"),
      value("'2024-01-01'::TIMESTAMP"),
      'v',
      ['date', 'timestamp'],
    ],
    [
      'a value and a list of it',
      value('1::INTEGER'),
      value('[1::INTEGER]'),
      'v',
      ['integer', 'list'],
    ],
    [
      'the items of two lists',
      value('[1::INTEGER]'),
      value("['a']"),
      'v.element',
      ['integer', 'string'],
    ],
    [
      'a field of the groups in two lists',
      value("[{'id': 1, 'price': 1::BIGINT}]"),
      value("[{'id': 1, 'price': 1::DOUBLE}]"),
      'v.element.price',
      ['integer', 'float'],
    ],
  ],
  ([name, one, other, column, kinds]) =>
    test(`${name} have no such type, and the error names the column, the types and the files`, async () => {
      await assert.rejects(mergeFiles([one, other]), (error) => {
        assert.ok(error instanceof ParquetColumnConflictError);
        assert.equal(error.column, column);
        assert.deepEqual(
          error.types
            .toSorted((a, b) => a.file.localeCompare(b.file))
            .map(({ file, type }) => [file, type.kind]),
          [
            ['0.parquet', kinds[0]],
            ['1.parquet', kinds[1]],
          ],
        );
        assert.match(error.message, /0\.parquet/);
        assert.match(error.message, /1\.parquet/);
        return true;
      });
    }),
);

// Breaks when the error blames the first file, or gives a merged type that no
// file has.
test('the error of three files names the two that conflict', async () => {
  await assert.rejects(
    mergeFiles([
      value('1::UINTEGER'),
      value('1::TINYINT'),
      value('1::UBIGINT'),
    ]),
    (error) => {
      assert.ok(error instanceof ParquetColumnConflictError);
      assert.deepEqual(
        error.types.toSorted((a, b) => a.file.localeCompare(b.file)),
        [
          { file: '1.parquet', type: integer(8) },
          { file: '2.parquet', type: uint64 },
        ],
      );
      return true;
    },
  );
});

// Breaks when the columns are united by place, when a column that a later file
// dropped is lost, or when only a sample of the files is read: Airbyte reads the
// 10 newest, and a column that only an older one has is in none of its rows.
test('the columns are united by name, and one that a file lacks is nullable', async () => {
  const { merged, byFile }: ParquetFolderColumns = await mergeFiles([
    required('id', 'legacy'),
    ...Array.from({ length: 8 }, () => required('id', 'total')),
    required('total', 'id'),
  ]);

  assert.deepEqual(merged, [
    { name: 'id', nullable: false, type: integer(32) },
    nullable('legacy', integer(32)),
    nullable('total', integer(32)),
  ]);
  assert.equal(byFile.size, 10);
  assert.deepEqual(
    byFile.get('9.parquet')?.map((column) => [column.name, column.nullable]),
    [
      ['total', false],
      ['id', false],
    ],
  );
});

// Breaks when a caller cannot see that a value of a file has another type than
// the merged column.
test('each file keeps its own type beside the merged one', async () => {
  const { merged, byFile } = await mergeFiles([
    value('1::INTEGER'),
    value('1::BIGINT'),
  ]);

  assert.deepEqual(
    merged.map(({ type }) => type),
    [int64],
  );
  assert.deepEqual(
    [...byFile].map(([file, columns]) => [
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

  const { merged, byFile } = await listing.columns();

  assert.deepEqual(
    merged.map(({ name }) => name),
    ['id'],
  );
  assert.deepEqual([...byFile.keys()], ['year=2024/a.parquet']);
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

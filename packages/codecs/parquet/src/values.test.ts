import assert from 'node:assert/strict';
import { writeFile } from 'node:fs/promises';
import { join } from 'node:path';

import { TemporaryFiles } from '@zukhruf/fs';
import { test } from '@zukhruf/parameterized-test';
import { DuckDB } from '@zukhruf/testing/duckdb';
import * as fc from 'fast-check';
import type { SchemaElement } from 'hyparquet';
import {
  ByteWriter,
  ParquetWriter,
  parquetWriteBuffer,
} from 'hyparquet-writer';

import {
  DamagedParquetError,
  ParquetDecimal,
  type ParquetField,
  ParquetInt96,
  ParquetInterval,
  type ParquetLeafType,
  type ParquetRow,
  type ParquetType,
  type ParquetValue,
  ParquetValueError,
  openParquet,
} from './index.ts';

async function readFile(path: string): Promise<{
  columns: readonly ParquetField[];
  rowGroups: number;
  rows: ParquetRow[];
}> {
  await using file = await openParquet(path);
  const groups = await Promise.all(file.rowGroups.map((group) => group.rows()));
  return {
    columns: file.columns,
    rowGroups: groups.length,
    rows: groups.flat(),
  };
}

// A scalar type of DuckDB, and one text that both sides give for each value of
// it, with every bit or digit in it.
interface Scalar {
  readonly type: string;
  // An expression that gives one value.
  readonly value: fc.Arbitrary<string>;
  // DuckDB's text of the value that it reads from a column.
  readonly duckdb: (column: string) => string;
  readonly codec: (value: ParquetValue) => string;
}

// The text of a value, which has to be of the JavaScript type that the codec
// promises: the text of true is that of 'true'.
const typedText =
  (type: 'boolean' | 'number' | 'bigint' | 'string') =>
  (value: ParquetValue) => {
    assert.equal(typeof value, type);
    return typeof value === 'object' ? '' : String(value);
  };

const between = (min: bigint, max: bigint) => fc.bigInt({ min, max });

const integer = (
  type: string,
  read: 'number' | 'bigint',
  min: bigint,
  max: bigint,
): Scalar => ({
  type,
  value: between(min, max).map((value) => `CAST('${value}' AS ${type})`),
  duckdb: (column) => `${column}::VARCHAR`,
  codec: typedText(read),
});

const decimal = (precision: number, scale: number): Scalar => ({
  type: `DECIMAL(${precision},${scale})`,
  value: fc
    .tuple(
      fc.constantFrom('', '-'),
      between(0n, 10n ** BigInt(precision - scale) - 1n),
      between(0n, 10n ** BigInt(scale) - 1n),
    )
    .map(
      ([sign, whole, part]) =>
        `CAST('${sign}${whole}.${part.toString().padStart(scale, '0')}' AS DECIMAL(${precision},${scale}))`,
    ),
  duckdb: (column) => `${column}::VARCHAR`,
  codec: (read) => {
    assert.ok(read instanceof ParquetDecimal);
    return String(read);
  },
});

// The bits, so NaN, the infinities and -0 count.
const float = (type: string, value: fc.Arbitrary<number>): Scalar => ({
  type,
  value: value.map(
    (number) => `CAST('${Object.is(number, -0) ? '-0' : number}' AS ${type})`,
  ),
  duckdb: (column) => `${column}::DOUBLE::BIT::VARCHAR`,
  codec: (read) => {
    assert.equal(typeof read, 'number');
    const view = new DataView(new ArrayBuffer(8));
    view.setFloat64(0, Number(read));
    return view.getBigUint64(0).toString(2).padStart(64, '0');
  },
});

const hex = (bytes: Uint8Array) => bytes.toHex().toUpperCase();

const text = (type: string, value: fc.Arbitrary<string>): Scalar => ({
  type,
  value: value.map(
    (string) =>
      `CAST(decode(from_hex('${hex(new TextEncoder().encode(string))}')) AS ${type})`,
  ),
  duckdb: (column) => `hex(encode(${column}::VARCHAR))`,
  codec: (read) => hex(new TextEncoder().encode(typedText('string')(read))),
});

const day = 86_400_000_000n;
const instant = between(-(2n ** 62n), 2n ** 62n);

const scalars: readonly Scalar[] = [
  {
    type: 'BOOLEAN',
    value: fc.boolean().map(String),
    duckdb: (column) => `${column}::VARCHAR`,
    codec: typedText('boolean'),
  },
  integer('TINYINT', 'number', -(2n ** 7n), 2n ** 7n - 1n),
  integer('SMALLINT', 'number', -(2n ** 15n), 2n ** 15n - 1n),
  integer('INTEGER', 'number', -(2n ** 31n), 2n ** 31n - 1n),
  integer('BIGINT', 'bigint', -(2n ** 63n), 2n ** 63n - 1n),
  integer('UTINYINT', 'number', 0n, 2n ** 8n - 1n),
  integer('USMALLINT', 'number', 0n, 2n ** 16n - 1n),
  integer('UINTEGER', 'number', 0n, 2n ** 32n - 1n),
  integer('UBIGINT', 'bigint', 0n, 2n ** 64n - 1n),
  float('FLOAT', fc.float()),
  float('DOUBLE', fc.double()),
  // One for each storage: INT32, INT64 and FIXED_LEN_BYTE_ARRAY.
  decimal(9, 2),
  decimal(18, 4),
  decimal(38, 10),
  {
    type: 'DATE',
    value: between(-2_000_000n, 2_000_000n).map(
      (days) => `DATE '1970-01-01' + CAST(${days} AS INTEGER)`,
    ),
    duckdb: (column) => `(${column} - DATE '1970-01-01')::VARCHAR`,
    codec: typedText('number'),
  },
  {
    type: 'TIME',
    value: between(0n, day - 1n).map(
      (micros) => `TIME '00:00:00' + to_microseconds(${micros})`,
    ),
    duckdb: (column) => `epoch_us(${column})::VARCHAR`,
    codec: typedText('bigint'),
  },
  {
    type: 'TIME_NS',
    value: between(0n, 999_999_999n).map(
      (nanos) =>
        `CAST('23:59:59.${nanos.toString().padStart(9, '0')}' AS TIME_NS)`,
    ),
    duckdb: (column) => `epoch_ns(${column})::VARCHAR`,
    codec: typedText('bigint'),
  },
  {
    type: 'TIMESTAMP',
    value: instant.map((micros) => `make_timestamp(${micros})`),
    duckdb: (column) => `epoch_us(${column})::VARCHAR`,
    codec: typedText('bigint'),
  },
  {
    type: 'TIMESTAMPTZ',
    value: instant.map((micros) => `make_timestamptz(${micros})`),
    duckdb: (column) => `epoch_us(${column})::VARCHAR`,
    codec: typedText('bigint'),
  },
  {
    type: 'TIMESTAMP_MS',
    value: instant.map((micros) => `make_timestamp_ms(${micros / 1000n})`),
    duckdb: (column) => `(epoch_us(${column}::TIMESTAMP) // 1000)::VARCHAR`,
    codec: typedText('bigint'),
  },
  {
    type: 'TIMESTAMP_NS',
    value: instant.map((nanos) => `make_timestamp_ns(${nanos})`),
    duckdb: (column) => `epoch_ns(${column})::VARCHAR`,
    codec: typedText('bigint'),
  },
  {
    // The file holds no part of an interval below a millisecond, and no
    // negative one.
    type: 'INTERVAL',
    value: fc
      .tuple(
        between(0n, 2n ** 31n - 1n),
        between(0n, 2n ** 31n - 1n),
        between(0n, 2n ** 32n - 1n),
      )
      .map(
        ([months, days, millis]) =>
          `to_months(${months}) + to_days(${days}) + to_milliseconds(${millis})`,
      ),
    duckdb: (column) => {
      const months = `(datepart('year', ${column}) * 12 + datepart('month', ${column}))::INTEGER`;
      const days = `datepart('day', ${column})::INTEGER`;
      return `${months} || ' ' || ${days} || ' ' || epoch_ms(${column} - to_months(${months}) - to_days(${days}))`;
    },
    codec: (read) => {
      assert.ok(read instanceof ParquetInterval);
      return `${read.months} ${read.days} ${read.milliseconds}`;
    },
  },
  text('VARCHAR', fc.string({ unit: 'binary', maxLength: 12 })),
  text(
    'JSON',
    fc.jsonValue().map((value) => JSON.stringify(value)),
  ),
  {
    type: 'BLOB',
    value: fc
      .uint8Array({ maxLength: 12 })
      .map((bytes) => `from_hex('${hex(bytes)}')`),
    duckdb: (column) => `hex(${column})`,
    codec: (read) => {
      assert.ok(read instanceof Uint8Array);
      return hex(read);
    },
  },
  {
    type: 'UUID',
    value: fc.uuid().map((uuid) => `CAST('${uuid}' AS UUID)`),
    duckdb: (column) => `${column}::VARCHAR`,
    codec: typedText('string'),
  },
];

// A row gives each scalar as a column that is never null, as one that can be,
// and as the two items of a list.
const table = fc.record({
  rows: fc.array(
    fc.tuple(
      ...scalars.map(({ value }) =>
        fc.record({ whole: value, part: fc.option(value, { nil: 'NULL' }) }),
      ),
    ),
    { minLength: 10, maxLength: 20 },
  ),
  // The rows of the file, which repeat those above. DuckDB closes a row group
  // at 2048 rows, so every file has two.
  length: fc.integer({ min: 2049, max: 2100 }),
  version: fc.constantFrom('V1', 'V2'),
  dictionary: fc.constantFrom(1, 100_000),
});

// Breaks when a value of any scalar type is rounded, shifted, put in another
// row or turned into null, in a column or in a list, on any encoding that
// DuckDB chooses.
test('each value of each scalar type is the one that DuckDB reads from the file', async () => {
  await using scratch = await new TemporaryFiles().directory('codec-parquet-');
  await using database = await new DuckDB().database();
  const { connection } = database;
  const path = join(scratch.path, 'scalars.parquet');

  await fc.assert(
    fc.property(table, async ({ rows, length, version, dictionary }) => {
      await connection.run(
        `CREATE OR REPLACE TABLE scalars (${scalars.map(({ type }, column) => `whole${column} ${type}, part${column} ${type}`).join(', ')})`,
      );
      await connection.run(
        `INSERT INTO scalars SELECT * EXCLUDE (range) FROM (VALUES ${rows.map((row) => `(${row.map(({ whole, part }) => `${whole}, ${part}`).join(', ')})`).join(', ')}), range(${Math.ceil(length / rows.length)}) LIMIT ${length}`,
      );
      await connection.run(
        `COPY (SELECT ${scalars.map((_, column) => `whole${column}, part${column}, [whole${column}, part${column}]`).join(', ')} FROM scalars) TO '${path}' (FORMAT parquet, ROW_GROUP_SIZE 2048, PARQUET_VERSION ${version}, DICTIONARY_SIZE_LIMIT ${dictionary})`,
      );
      const oracle = await connection.runAndReadAll(
        `SELECT ${scalars.map(({ duckdb }, column) => `${duckdb(`whole${column}`)}, ${duckdb(`part${column}`)}`).join(', ')} FROM read_parquet('${path}')`,
      );

      const read = await readFile(path);

      assert.equal(read.rowGroups, 2);
      assert.equal(read.rows.length, length);
      // Row by row, since the difference of two whole files is slow to find.
      for (const [index, expected] of oracle.getRows().entries())
        assert.deepEqual(
          scalars.flatMap(({ codec }, scalar) => {
            const texts = (values: readonly ParquetValue[]) =>
              values.map((value) => (value === null ? null : codec(value)));
            const [whole = null, part = null, list] =
              read.rows[index]?.slice(scalar * 3, scalar * 3 + 3) ?? [];
            assert.ok(Array.isArray(list));
            assert.deepEqual(texts(list), texts([whole, part]));
            return texts([whole, part]);
          }),
          expected,
          `row ${index}`,
        );
    }),
    // A run writes a file of two row groups, so a failure ends the search: to
    // shrink it would write hundreds more, and the row says what differs.
    { numRuns: 8, endOnFailure: true },
  );
});

const bytes = (length: number, value: bigint) =>
  Uint8Array.fromHex(
    BigInt.asUintN(length * 8, value)
      .toString(16)
      .padStart(length * 2, '0'),
  );

const point = { type: 'Point', coordinates: [1.5, -2] };
// Little-endian, a point, and the two doubles.
const wkb = Uint8Array.fromHex('0101000000000000000000f83f00000000000000c0');

type Leaf = Omit<SchemaElement, 'name' | 'repetition_type'>;

// A leaf of a schema with values of it as hyparquet-writer takes them, and what
// the codec gives for them.
interface Example {
  readonly leaf: Leaf;
  readonly written: readonly unknown[];
  readonly type: ParquetType;
  readonly values: readonly ParquetValue[];
  // For a type, or a value, that DuckDB does not read.
  readonly duckdb?: 'refuses';
}

const same = (
  leaf: Leaf,
  type: ParquetType,
  values: readonly ParquetValue[],
): Example => ({ leaf, written: values, type, values });

const onInt32 = { name: 'INT32' } as const;
const onInt64 = { name: 'INT64' } as const;
const onBytes = { name: 'BYTE_ARRAY' } as const;
const fixed = <Length extends number>(length: Length) =>
  ({ name: 'FIXED_LEN_BYTE_ARRAY', length }) as const;

const decimals = (
  leaf: Leaf,
  precision: number,
  scale: number,
  physical: Extract<ParquetLeafType, { kind: 'decimal' }>['physical'],
  unscaled: readonly bigint[],
): Example => ({
  leaf: { ...leaf, converted_type: 'DECIMAL', precision, scale },
  written: unscaled,
  type: { kind: 'decimal', physical, precision, scale },
  values: unscaled.map((value) => new ParquetDecimal(value, scale)),
});

const nines = 10n ** 38n - 1n;
const int64 = [2n ** 63n - 1n, -(2n ** 63n), 2n ** 53n + 1n, 0n];

const converted = (
  converted_type: 'INT_8' | 'INT_16' | 'INT_32' | 'UINT_8' | 'UINT_16',
  bitWidth: 8 | 16 | 32,
  signed: boolean,
  values: readonly number[],
): Example =>
  same(
    { type: 'INT32', converted_type },
    { kind: 'integer', physical: onInt32, bitWidth, signed },
    values,
  );

const examples: Readonly<Record<string, Example>> = {
  BOOLEAN: same(
    { type: 'BOOLEAN' },
    { kind: 'boolean', physical: { name: 'BOOLEAN' } },
    [true, false],
  ),
  INT_8: converted('INT_8', 8, true, [-128, 127]),
  INT_16: converted('INT_16', 16, true, [-(2 ** 15), 2 ** 15 - 1]),
  INT_32: converted('INT_32', 32, true, [-(2 ** 31), 2 ** 31 - 1]),
  UINT_8: converted('UINT_8', 8, false, [0, 255]),
  UINT_16: converted('UINT_16', 16, false, [0, 2 ** 16 - 1]),
  INT_64: same(
    { type: 'INT64', converted_type: 'INT_64' },
    { kind: 'integer', physical: onInt64, bitWidth: 64, signed: true },
    int64,
  ),
  'INT64 at both ends and past 2^53': same(
    { type: 'INT64' },
    { kind: 'integer', physical: onInt64, bitWidth: 64, signed: true },
    int64,
  ),
  'UINT_64 at its maximum': same(
    { type: 'INT64', converted_type: 'UINT_64' },
    { kind: 'integer', physical: onInt64, bitWidth: 64, signed: false },
    [2n ** 64n - 1n, 1n],
  ),
  'UINT_32 at its maximum': same(
    { type: 'INT32', converted_type: 'UINT_32' },
    { kind: 'integer', physical: onInt32, bitWidth: 32, signed: false },
    [2 ** 32 - 1, 1],
  ),
  'INTEGER(8, signed) of a logical type alone': same(
    {
      type: 'INT32',
      logical_type: { type: 'INTEGER', bitWidth: 8, isSigned: true },
    },
    { kind: 'integer', physical: onInt32, bitWidth: 8, signed: true },
    [-128, 127],
  ),
  'DECIMAL on INT32': decimals({ type: 'INT32' }, 9, 9, onInt32, [
    999999999n,
    -999999999n,
    -1n,
  ]),
  'DECIMAL on INT64': decimals({ type: 'INT64' }, 18, 10, onInt64, [
    10n ** 18n - 1n,
    1n - 10n ** 18n,
    -1n,
  ]),
  'DECIMAL(38,10) on FIXED_LEN_BYTE_ARRAY': decimals(
    { type: 'FIXED_LEN_BYTE_ARRAY', type_length: 16 },
    38,
    10,
    fixed(16),
    [nines, -nines, -1n, 0n],
  ),
  // As few bytes as each value needs, and none for 0.
  'DECIMAL(38,10) on BYTE_ARRAY': decimals(
    { type: 'BYTE_ARRAY' },
    38,
    10,
    onBytes,
    [nines, -nines, -1n, 0n, 128n, -128n],
  ),
  'DECIMAL of a logical type alone': {
    leaf: {
      type: 'FIXED_LEN_BYTE_ARRAY',
      type_length: 16,
      logical_type: { type: 'DECIMAL', precision: 38, scale: 0 },
    },
    written: [bytes(16, -nines)],
    type: { kind: 'decimal', physical: fixed(16), precision: 38, scale: 0 },
    values: [new ParquetDecimal(-nines, 0)],
  },
  // The format wants a precision of 1 at least and a scale up to the precision,
  // so the annotation of these two says nothing.
  'DECIMAL of precision 0': {
    leaf: { type: 'INT32', converted_type: 'DECIMAL', precision: 0, scale: 0 },
    written: [7n],
    type: {
      kind: 'unknown',
      annotation: 'DECIMAL',
      type: { kind: 'integer', physical: onInt32, bitWidth: 32, signed: true },
    },
    values: [7],
    duckdb: 'refuses',
  },
  'DECIMAL of a scale above its precision': {
    leaf: { type: 'INT32', converted_type: 'DECIMAL', precision: 2, scale: 3 },
    written: [7n],
    type: {
      kind: 'unknown',
      annotation: 'DECIMAL',
      type: { kind: 'integer', physical: onInt32, bitWidth: 32, signed: true },
    },
    values: [7],
    duckdb: 'refuses',
  },
  'DATE at both ends': same(
    { type: 'INT32', converted_type: 'DATE' },
    { kind: 'date', physical: onInt32 },
    [2 ** 31 - 1, -(2 ** 31), -1],
  ),
  'TIME in milliseconds': same(
    { type: 'INT32', converted_type: 'TIME_MILLIS' },
    { kind: 'time', physical: onInt32, unit: 'millis', isAdjustedToUTC: true },
    [86_399_999],
  ),
  'TIME in microseconds of a converted type alone': same(
    { type: 'INT64', converted_type: 'TIME_MICROS' },
    { kind: 'time', physical: onInt64, unit: 'micros', isAdjustedToUTC: true },
    [86_399_999_999n],
  ),
  'TIME in nanoseconds with no zone': same(
    {
      type: 'INT64',
      logical_type: { type: 'TIME', isAdjustedToUTC: false, unit: 'NANOS' },
    },
    { kind: 'time', physical: onInt64, unit: 'nanos', isAdjustedToUTC: false },
    [86_399_999_999_999n],
  ),
  'TIMESTAMP in milliseconds past the range of Date': same(
    { type: 'INT64', converted_type: 'TIMESTAMP_MILLIS' },
    {
      kind: 'timestamp',
      physical: onInt64,
      unit: 'millis',
      isAdjustedToUTC: true,
    },
    [2n ** 63n - 1n, -8_640_000_000_000_001n, 0n],
  ),
  'TIMESTAMP in microseconds of a converted type alone': same(
    { type: 'INT64', converted_type: 'TIMESTAMP_MICROS' },
    {
      kind: 'timestamp',
      physical: onInt64,
      unit: 'micros',
      isAdjustedToUTC: true,
    },
    [1_700_000_000_123_456n, -1n],
  ),
  // The converted type cannot say that there is no zone, so the logical type wins.
  'TIMESTAMP in microseconds with no zone': same(
    {
      type: 'INT64',
      converted_type: 'TIMESTAMP_MICROS',
      logical_type: {
        type: 'TIMESTAMP',
        isAdjustedToUTC: false,
        unit: 'MICROS',
      },
    },
    {
      kind: 'timestamp',
      physical: onInt64,
      unit: 'micros',
      isAdjustedToUTC: false,
    },
    [1_700_000_000_123_456n, -1n],
  ),
  'TIMESTAMP in nanoseconds at both ends': same(
    {
      type: 'INT64',
      logical_type: { type: 'TIMESTAMP', isAdjustedToUTC: true, unit: 'NANOS' },
    },
    {
      kind: 'timestamp',
      physical: onInt64,
      unit: 'nanos',
      isAdjustedToUTC: true,
    },
    int64,
  ),
  'FLOAT with NaN, the infinities and -0': same(
    { type: 'FLOAT' },
    { kind: 'float', physical: { name: 'FLOAT' }, bitWidth: 32 },
    [NaN, Infinity, -Infinity, -0, Math.fround(0.1)],
  ),
  'DOUBLE with NaN, the infinities and -0': same(
    { type: 'DOUBLE' },
    { kind: 'float', physical: { name: 'DOUBLE' }, bitWidth: 64 },
    [NaN, Infinity, -Infinity, -0, 0.1, 5e-324],
  ),
  'FLOAT16 with NaN, the infinities and -0': same(
    {
      type: 'FIXED_LEN_BYTE_ARRAY',
      type_length: 2,
      logical_type: { type: 'FLOAT16' },
    },
    { kind: 'float', physical: fixed(2), bitWidth: 16 },
    [NaN, Infinity, -Infinity, -0, 1.5, 2 ** -24],
  ),
  'BYTE_ARRAY of bytes that are not UTF-8': same(
    { type: 'BYTE_ARRAY' },
    { kind: 'bytes', physical: onBytes },
    [Uint8Array.of(0xff, 0, 0x80), Uint8Array.of()],
  ),
  FIXED_LEN_BYTE_ARRAY: same(
    { type: 'FIXED_LEN_BYTE_ARRAY', type_length: 4 },
    { kind: 'bytes', physical: fixed(4) },
    [Uint8Array.of(1, 2, 3, 0xff)],
  ),
  'STRING with a byte order mark and a NUL': same(
    { type: 'BYTE_ARRAY', converted_type: 'UTF8' },
    { kind: 'string', physical: onBytes },
    ['\uFEFFa\0é😀', ''],
  ),
  'ENUM of a converted type': {
    leaf: { type: 'BYTE_ARRAY', converted_type: 'ENUM' },
    written: [new TextEncoder().encode('RED')],
    type: { kind: 'enum', physical: onBytes },
    values: ['RED'],
  },
  'ENUM of a logical type': {
    leaf: { type: 'BYTE_ARRAY', logical_type: { type: 'ENUM' } },
    written: [new TextEncoder().encode('RED')],
    type: { kind: 'enum', physical: onBytes },
    values: ['RED'],
  },
  'BSON of a converted type': {
    ...same(
      { type: 'BYTE_ARRAY', converted_type: 'BSON' },
      { kind: 'bson', physical: onBytes },
      [Uint8Array.of(5, 0, 0, 0, 0)],
    ),
    duckdb: 'refuses',
  },
  'BSON of a logical type': same(
    { type: 'BYTE_ARRAY', logical_type: { type: 'BSON' } },
    { kind: 'bson', physical: onBytes },
    [Uint8Array.of(5, 0, 0, 0, 0)],
  ),
  UUID: same(
    {
      type: 'FIXED_LEN_BYTE_ARRAY',
      type_length: 16,
      logical_type: { type: 'UUID' },
    },
    { kind: 'uuid', physical: fixed(16) },
    ['00112233-4455-6677-8899-aabbccddeeff'],
  ),
  'INTERVAL at its maximum': {
    leaf: {
      type: 'FIXED_LEN_BYTE_ARRAY',
      type_length: 12,
      converted_type: 'INTERVAL',
    },
    written: [
      Uint8Array.of(1, 0, 0, 0, 2, 0, 0, 0, 3, 0, 0, 0),
      new Uint8Array(12).fill(0xff),
    ],
    type: { kind: 'interval', physical: fixed(12) },
    values: [
      new ParquetInterval(1, 2, 3),
      new ParquetInterval(2 ** 32 - 1, 2 ** 32 - 1, 2 ** 32 - 1),
    ],
  },
  'GEOMETRY as WKB, with the crs that the format gives': {
    leaf: { type: 'BYTE_ARRAY', logical_type: { type: 'GEOMETRY' } },
    written: [point],
    type: { kind: 'geometry', physical: onBytes, crs: 'OGC:CRS84' },
    values: [wkb],
  },
  'GEOGRAPHY as WKB': {
    leaf: {
      type: 'BYTE_ARRAY',
      logical_type: {
        type: 'GEOGRAPHY',
        crs: 'EPSG:4326',
        algorithm: 'KARNEY',
      },
    },
    written: [point],
    type: {
      kind: 'geography',
      physical: onBytes,
      crs: 'EPSG:4326',
      algorithm: 'KARNEY',
    },
    values: [wkb],
  },
  // FILE is the field 19 of the union LogicalType of the format.
  'an annotation that this package does not know': same(
    { type: 'BYTE_ARRAY', logical_type: { type: 'FILE' } },
    {
      kind: 'unknown',
      annotation: 19,
      type: { kind: 'bytes', physical: onBytes },
    },
    [Uint8Array.of(0xff)],
  ),
  'an annotation that the format does not allow on the type': same(
    { type: 'INT64', logical_type: { type: 'DATE' } },
    {
      kind: 'unknown',
      annotation: 'DATE',
      type: {
        kind: 'integer',
        physical: onInt64,
        bitWidth: 64,
        signed: true,
      },
    },
    int64,
  ),
};

// Breaks when the codec keeps a default of hyparquet that rounds, drops or
// refuses the type, or loses a fact of the footer that says what the value is.
void test.each(
  Object.entries(examples),
  ([name, { leaf, written, type, values, duckdb }]) =>
    test(`${name} is exact in a column that can be null and in one that cannot`, async () => {
      await using scratch = await new TemporaryFiles().directory(
        'codec-parquet-',
      );
      await using database = await new DuckDB().database();
      const path = join(scratch.path, 'example.parquet');
      await writeFile(
        path,
        new Uint8Array(
          parquetWriteBuffer({
            schema: [
              { name: 'root', num_children: 2 },
              { ...leaf, name: 'whole', repetition_type: 'REQUIRED' },
              { ...leaf, name: 'part', repetition_type: 'OPTIONAL' },
            ],
            columnData: [
              { name: 'whole', data: [...written, written[0]] },
              { name: 'part', data: [...written, null] },
            ],
          }),
        ),
      );

      const { columns, rows } = await readFile(path);

      assert.deepEqual(columns, [
        { name: 'whole', nullable: false, type },
        { name: 'part', nullable: true, type },
      ]);
      assert.deepEqual(rows, [
        ...values.map((value) => [value, value]),
        [values[0], null],
      ]);
      // The writer and the reader of this file are one project's, so another
      // reader says that the file is valid.
      const confirmation = database.connection.runAndReadAll(
        `SELECT whole IS NULL, part IS NULL FROM read_parquet('${path}')`,
      );
      if (duckdb === 'refuses')
        await assert.rejects(confirmation, /IO Error: /);
      else
        assert.deepEqual((await confirmation).getRows(), [
          ...values.map(() => [false, false]),
          [false, true],
        ]);
    }),
);

// Breaks when a caller cannot see that a column holds only nulls, or when a value
// under that annotation is lost.
test('a column of nulls with no type, as Arrow writes it, is of the kind null', async () => {
  await using scratch = await new TemporaryFiles().directory('codec-parquet-');
  await using database = await new DuckDB().database();
  const nulls = join(scratch.path, 'nulls.parquet');
  const holds = join(scratch.path, 'holds.parquet');
  const file = (data: readonly (number | null)[]) =>
    new Uint8Array(
      parquetWriteBuffer({
        schema: [
          { name: 'root', num_children: 1 },
          {
            name: 'nothing',
            type: 'INT32',
            // The name that the writer has for the UNKNOWN of the format.
            logical_type: { type: 'NULL' },
            repetition_type: 'OPTIONAL',
          },
        ],
        columnData: [{ name: 'nothing', data: [...data] }],
      }),
    );
  await writeFile(nulls, file([null, null]));
  await writeFile(holds, file([null, 7]));

  const { columns, rows } = await readFile(nulls);

  assert.deepEqual(columns, [
    {
      name: 'nothing',
      nullable: true,
      type: { kind: 'null', physical: onInt32 },
    },
  ]);
  assert.deepEqual(rows, [[null], [null]]);
  const confirmation = await database.connection.runAndReadAll(
    `SELECT typeof(nothing) FROM read_parquet('${nulls}')`,
  );
  assert.deepEqual(confirmation.getRows(), [['"NULL"'], ['"NULL"']]);
  await assert.rejects(readFile(holds), (error) => {
    assert.ok(error instanceof ParquetValueError);
    assert.equal(error.row, 1);
    return true;
  });
});

// Breaks when the two words of an INT96 are joined into one count: a negative
// nanoseconds word then moves the date by centuries (hyparquet issue #232).
test('INT96 gives its Julian day and its signed nanoseconds', async () => {
  await using scratch = await new TemporaryFiles().directory('codec-parquet-');
  await using database = await new DuckDB().database();
  const path = join(scratch.path, 'int96.parquet');
  const moments = [
    new ParquetInt96(2_440_588, 0n),
    new ParquetInt96(2_460_311, 86_399_999_999_000n),
    new ParquetInt96(2_460_311, -1000n),
  ];
  // Out of the range of a timestamp of DuckDB, so in a row group of its own.
  const far = new ParquetInt96(-105_862_232, -32_509_551_616_000n);
  const buffer = new ByteWriter();
  const writer = new ParquetWriter({
    writer: buffer,
    schema: [
      { name: 'root', num_children: 1 },
      {
        name: 'at',
        type: 'FIXED_LEN_BYTE_ARRAY',
        type_length: 12,
        repetition_type: 'OPTIONAL',
      },
    ],
    statistics: false,
  });
  const data = [...moments, null, far].map((moment) => {
    if (moment === null) return null;
    const words = new DataView(new ArrayBuffer(12));
    words.setBigInt64(0, moment.nanoseconds, true);
    words.setInt32(8, moment.julianDay, true);
    return new Uint8Array(words.buffer);
  });
  await writer.write({ columnData: [{ name: 'at', data }], rowGroupSize: 4 });
  // The writer has no INT96, whose 12 bytes are those of the fixed type.
  writer.schema = [
    { name: 'root', num_children: 1 },
    { name: 'at', type: 'INT96', repetition_type: 'OPTIONAL' },
  ];
  for (const { columns } of writer.row_groups)
    for (const { meta_data } of columns)
      if (meta_data !== undefined) meta_data.type = 'INT96';
  await writer.finish();
  await writeFile(path, buffer.getBytes());

  const { columns, rows } = await readFile(path);

  assert.deepEqual(columns, [
    {
      name: 'at',
      nullable: true,
      type: { kind: 'int96', physical: { name: 'INT96' } },
    },
  ]);
  assert.deepEqual(rows, [...moments.map((moment) => [moment]), [null], [far]]);
  const confirmation = await database.connection.runAndReadAll(
    `SELECT epoch_us("at")::VARCHAR FROM read_parquet('${path}') WHERE file_row_number < 4`,
  );
  assert.deepEqual(confirmation.getRows(), [
    ...moments.map(({ julianDay, nanoseconds }) => [
      String(BigInt(julianDay - 2_440_588) * day + nanoseconds / 1000n),
    ]),
    [null],
  ]);
});

// Breaks when a decimal loses its sign, a leading zero or a zero at its end.
void test.each(
  [
    [-5n, 2, '-0.05'],
    [5n, 0, '5'],
    [0n, 3, '0.000'],
    [-1_200n, 2, '-12.00'],
    [10n ** 38n - 1n, 10, '9999999999999999999999999999.9999999999'],
  ] as const,
  ([unscaled, scale, text]) =>
    test(`the decimal ${unscaled} of scale ${scale} prints as ${text}`, () => {
      assert.equal(String(new ParquetDecimal(unscaled, scale)), text);
    }),
);

// Breaks when JSON is parsed, which rounds the number and drops the spaces.
test('JSON is the text that the file holds', async () => {
  await using scratch = await new TemporaryFiles().directory('codec-parquet-');
  await using database = await new DuckDB().database();
  const path = join(scratch.path, 'json.parquet');
  const json = '{ "id": 12345678901234567890, "id": 1.10 }';
  await database.connection.run(
    `COPY (SELECT '${json}'::JSON AS body) TO '${path}' (FORMAT parquet)`,
  );

  const { columns, rows } = await readFile(path);

  assert.deepEqual(
    columns.map(({ type }) => type),
    [{ kind: 'json', physical: { name: 'BYTE_ARRAY' } }],
  );
  assert.deepEqual(rows, [[json]]);
});

// Breaks when a value is a view of its page: a caller that keeps one value then
// keeps the page.
test('the bytes of a value hold no more memory than the value', async () => {
  await using scratch = await new TemporaryFiles().directory('codec-parquet-');
  const path = join(scratch.path, 'bytes.parquet');
  await writeFile(
    path,
    new Uint8Array(
      parquetWriteBuffer({
        columnData: [
          {
            name: 'body',
            type: 'BYTE_ARRAY',
            data: Array.from({ length: 1000 }, (_, row) =>
              new Uint8Array(100).fill(row),
            ),
          },
        ],
      }),
    ),
  );

  const { rows } = await readFile(path);

  assert.equal(rows.length, 1000);
  assert.deepEqual(
    rows.map(([body]) =>
      body instanceof Uint8Array ? body.buffer.byteLength : null,
    ),
    rows.map(() => 100),
  );
});

// Breaks when text that is not UTF-8 reads as U+FFFD, or when the error names
// another row. The dictionary holds the text once for the rows 1500 and 2999.
test('a string that is not UTF-8 is an error that names its column and its row', async () => {
  await using scratch = await new TemporaryFiles().directory('codec-parquet-');
  const path = join(scratch.path, 'strings.parquet');
  const invalid = Uint8Array.of(0x61, 0xff);
  const valid = new TextEncoder().encode('ok');
  await writeFile(
    path,
    new Uint8Array(
      parquetWriteBuffer({
        schema: [
          { name: 'root', num_children: 1 },
          {
            name: 'note',
            type: 'BYTE_ARRAY',
            converted_type: 'UTF8',
            repetition_type: 'REQUIRED',
          },
        ],
        columnData: [
          {
            name: 'note',
            data: Array.from({ length: 3000 }, (_, row) =>
              row === 1500 || row === 2999 ? invalid : valid,
            ),
          },
        ],
        rowGroupSize: 1000,
      }),
    ),
  );
  await using file = await openParquet(path);
  const [first, second] = file.rowGroups;

  assert.equal((await first?.rows())?.length, 1000);
  await assert.rejects(
    async () => second?.rows(),
    (error) => {
      assert.ok(error instanceof ParquetValueError);
      assert.equal(error.path, path);
      assert.equal(error.name, 'ParquetValueError');
      assert.equal(error.column, 'note');
      assert.equal(error.row, 1500);
      assert.match(error.message, /not UTF-8/);
      return true;
    },
  );
});

// A file of one column chunk, whose pages hold 2 values, in a group of 3 rows.
async function writeShort(path: string, values: bigint): Promise<void> {
  const buffer = new ByteWriter();
  const writer = new ParquetWriter({
    writer: buffer,
    schema: [
      { name: 'root', num_children: 1 },
      { name: 'id', type: 'INT32', repetition_type: 'REQUIRED' },
    ],
  });
  await writer.write({ columnData: [{ name: 'id', data: [1, 2] }] });
  for (const group of writer.row_groups) {
    group.num_rows = 3n;
    for (const { meta_data } of group.columns)
      Object.assign(meta_data ?? {}, { num_values: values });
  }
  await writer.finish();
  await writeFile(path, buffer.getBytes());
}

// Breaks when a group opens with more rows than its column chunk has values.
test('a column chunk that ends before the last row of its group is an error', async () => {
  await using scratch = await new TemporaryFiles().directory('codec-parquet-');
  const path = join(scratch.path, 'short.parquet');
  await writeShort(path, 2n);

  await assert.rejects(openParquet(path), (error) => {
    assert.ok(error instanceof DamagedParquetError);
    assert.equal(error.path, path);
    assert.equal(error.rowGroup, 0);
    return true;
  });
});

// Breaks when a row that the pages do not hold reads as undefined.
test('pages that end before the last row that the footer counts are an error', async () => {
  await using scratch = await new TemporaryFiles().directory('codec-parquet-');
  const path = join(scratch.path, 'short.parquet');
  await writeShort(path, 3n);
  await using file = await openParquet(path);

  await assert.rejects(
    async () => file.rowGroups[0]?.rows(),
    (error) => {
      assert.ok(error instanceof ParquetValueError);
      assert.equal(error.row, 2);
      return true;
    },
  );
});

import assert from 'node:assert/strict';
import { join } from 'node:path';

import { TemporaryFiles } from '@zukhruf/fs';
import { test } from '@zukhruf/parameterized-test';
import { DuckDB } from '@zukhruf/testing/duckdb';

import {
  ParquetDecimal,
  type ParquetLeafType,
  type ParquetType,
  type ParquetValue,
  openParquet,
} from './index.ts';

type JsonSchema = Readonly<Record<string, unknown>>;

// What a caller does with the types, with no type assertion: the compiler
// refuses it when a kind is missing or a field is not on every variant of it.
function schemaIn(type: ParquetType): JsonSchema {
  switch (type.kind) {
    case 'boolean':
      return { type: 'boolean' };
    case 'integer':
      return type.bitWidth === 64
        ? { type: 'string', format: type.signed ? 'int64' : 'uint64' }
        : { type: 'integer' };
    case 'float':
      return { type: 'number' };
    case 'decimal':
      return { type: 'string', precision: type.precision, scale: type.scale };
    case 'time':
    case 'timestamp':
      return { type: 'string', unit: type.unit, utc: type.isAdjustedToUTC };
    case 'date':
    case 'int96':
    case 'interval':
    case 'string':
    case 'enum':
    case 'json':
    case 'uuid':
    case 'bson':
    case 'bytes':
      return { type: 'string', format: type.kind };
    case 'geometry':
    case 'geography':
      return { type: 'string', crs: type.crs };
    case 'null':
      return { type: 'null' };
    case 'list':
      return { type: 'array', items: schemaIn(type.element.type) };
    case 'map':
      return {
        type: 'array',
        items: [schemaIn(type.key.type), schemaIn(type.value.type)],
      };
    case 'group':
    case 'variant':
      return {
        type: 'object',
        properties: Object.fromEntries(
          type.fields.map((field) => [field.name, schemaIn(field.type)]),
        ),
      };
    case 'unknown':
      return schemaIn(type.type);
  }
}

function plain(type: ParquetType, value: ParquetValue): unknown {
  if (type.kind === 'unknown') return plain(type.type, value);
  if (value instanceof ParquetDecimal || typeof value === 'bigint')
    return value.toString();
  if (type.kind === 'list' && Array.isArray(value))
    return value.map((item) => plain(type.element.type, item));
  if (type.kind === 'map' && Array.isArray(value))
    return value.map((entry) => {
      if (entry === null || typeof entry !== 'object' || !('key' in entry))
        throw new TypeError('an entry of a map with no key');
      const { key, value: held = null } = entry;
      return [plain(type.key.type, key), plain(type.value.type, held)];
    });
  return value;
}

test('a caller maps every type and reads lists, maps and decimals with no type assertion', async () => {
  await using scratch = await new TemporaryFiles().directory('codec-parquet-');
  await using database = await new DuckDB().database();
  const path = join(scratch.path, 'types.parquet');
  await database.connection.run(
    `COPY (SELECT [1::BIGINT, NULL] AS ids, MAP {'a': 1.50::DECIMAL(9,2)} AS prices, {'on': TIME '00:00:01'} AS opened) TO '${path}' (FORMAT parquet)`,
  );
  await using file = await openParquet(path);
  const [row] = (await file.rowGroups[0]?.rows()) ?? [];

  assert.deepEqual(
    file.columns.map(({ type }) => schemaIn(type)),
    [
      { type: 'array', items: { type: 'string', format: 'int64' } },
      {
        type: 'array',
        items: [
          { type: 'string', format: 'string' },
          { type: 'string', precision: 9, scale: 2 },
        ],
      },
      {
        type: 'object',
        properties: { on: { type: 'string', unit: 'micros', utc: false } },
      },
    ],
  );
  assert.deepEqual(
    file.columns.map(({ type }, column) => plain(type, row?.[column] ?? null)),
    [['1', null], [['a', '1.50']], { on: 1_000_000n }],
  );
});

const int32 = { name: 'INT32' } as const;
const int64 = { name: 'INT64' } as const;
const zoned = { isAdjustedToUTC: true } as const;

// Types that make no sense. The compiler refuses this file when one of them is
// allowed, since the comment above it then expects an error that is not there.
export const nonsense: readonly ParquetLeafType[] = [
  // @ts-expect-error: a date is an INT32
  { kind: 'date', physical: { name: 'BYTE_ARRAY' } },
  // @ts-expect-error: a time in milliseconds is a number, on an INT32
  { kind: 'time', unit: 'millis', physical: int64, ...zoned },
  // @ts-expect-error: a time in microseconds is a bigint, on an INT64
  { kind: 'time', unit: 'micros', physical: int32, ...zoned },
  // @ts-expect-error: a timestamp is an INT64
  { kind: 'timestamp', unit: 'millis', physical: int32, ...zoned },
  // @ts-expect-error: an integer of 64 bits is a bigint, on an INT64
  { kind: 'integer', bitWidth: 64, signed: true, physical: int32 },
  // @ts-expect-error: an integer of 8 bits is a number, on an INT32
  { kind: 'integer', bitWidth: 8, signed: true, physical: int64 },
  // @ts-expect-error: a float of 16 bits is on 2 bytes
  { kind: 'float', bitWidth: 16, physical: { name: 'FLOAT' } },
  // @ts-expect-error: a UUID is on 16 bytes
  { kind: 'uuid', physical: { name: 'FIXED_LEN_BYTE_ARRAY', length: 3 } },
];

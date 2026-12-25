import assert from 'node:assert/strict';
import { hash } from 'node:crypto';
import { writeFile } from 'node:fs/promises';
import { join } from 'node:path';

import { SemaphoreSlim } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { test } from '@zukhruf/parameterized-test';
import { open } from '@zukhruf/sqlite-open';
import { DuckDB } from '@zukhruf/testing/duckdb';
import {
  ByteWriter,
  ParquetWriter,
  type SchemaElement,
  parquetWriteBuffer,
} from 'hyparquet-writer';

import { ParquetValueError } from '@eltjs/codec-parquet';
import {
  Connection,
  Copy,
  IterableSource,
  Pipeline,
  type Properties,
} from '@eltjs/elt';
import { ParquetDestination, ParquetSyncHistory } from '@eltjs/elt-parquet';
import {
  SQLiteDestination,
  SQLiteSyncHistory,
  warehouse,
} from '@eltjs/elt-sqlite';

import {
  ParquetFilesSource,
  UnstorableParquetValueError,
} from './parquet-files-source.ts';

type Write = (path: string) => Promise<void>;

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

// A file with one column `v`, of the values as the file stores them: it can break
// a rule that DuckDB keeps.
const stored =
  (element: Omit<SchemaElement, 'name'>, data: unknown[]): Write =>
  (path) =>
    writeFile(
      path,
      new Uint8Array(
        parquetWriteBuffer({
          columnData: [{ name: 'v', data }],
          schema: [
            { name: 'root', num_children: 1 },
            { name: 'v', repetition_type: 'REQUIRED', ...element },
          ],
        }),
      ),
    );

const json = (...texts: string[]) =>
  stored(
    { type: 'BYTE_ARRAY', logical_type: { type: 'JSON' } },
    texts.map((text) => new TextEncoder().encode(text)),
  );

// A JSON object that nests so many levels, with itself.
const nested = (levels: number) =>
  `{"a":${'['.repeat(levels - 1)}${']'.repeat(levels - 1)}}`;

const directory = () => new TemporaryFiles().directory('source-parquet-files-');

// Loads the files that the globs take into a table of SQLite beside them.
function pipeline(root: string, globs: readonly [string, ...string[]]) {
  const destination = new SQLiteDestination({ path: join(root, 'out.sqlite') });
  using database = open(destination.path);
  warehouse.apply(database, { rows: 'keep' });
  return new Pipeline({
    history: new SQLiteSyncHistory(),
    clock: globalThis,
    admission: new SemaphoreSlim(1),
    connections: [
      new Connection({
        name: 'files',
        source: new ParquetFilesSource({
          name: 'files',
          root,
          streams: { rows: { globs } },
        }),
        destination,
        steps: [
          new Copy({ name: 'rows' }, destination.table('rows'), {
            id: 'rows',
            syncMode: 'incremental',
            destinationSyncMode: 'append_dedup',
          }),
        ],
      }),
    ],
  });
}

// What the select reads of the table that the files load into.
async function loaded(
  root: string,
  globs: readonly [string, ...string[]],
  select: string,
): Promise<Record<string, unknown>[]> {
  await pipeline(root, globs).run();
  using database = open(join(root, 'out.sqlite'), { readOnly: true });
  return database
    .prepare(select)
    .all()
    .map((row) => ({ ...row }));
}

// The failure that the first pass of a watch names. A run waits minutes for the
// retries of a transient failure.
async function refusal(write: Write, signal: AbortSignal) {
  await using folder = await directory();
  await write(join(folder.path, 'a.parquet'));
  const stop = new AbortController();
  const passes = pipeline(folder.path, ['*.parquet']).watch({
    signal: AbortSignal.any([stop.signal, signal]),
  });
  try {
    const pass = await passes.next();
    assert.ok(!pass.done);
    assert.strictEqual(pass.value.kind, 'pass');
    const [outcome] = pass.value.outcomes;
    assert.equal(outcome?.count, 0);
    const [failure] = outcome.failures;
    assert.ok(failure);
    return failure;
  } finally {
    stop.abort();
    await passes.return(undefined);
  }
}

// Breaks when a value goes through a number or a Date that rounds it. The last
// column is how DuckDB spells the value as elt does.
void test.each(
  [
    ['an int64', '9223372036854775807::BIGINT', 'v::VARCHAR'],
    ['a uint64', '18446744073709551615::UBIGINT', 'v::VARCHAR'],
    [
      'a DECIMAL(38,10)',
      '-1234567890123456789012345678.0123456789::DECIMAL(38,10)',
      'v::VARCHAR',
    ],
    [
      'a time in nanoseconds',
      `TIMESTAMP_NS '2026-01-01 00:00:00.123456789'`,
      `replace(v::VARCHAR, ' ', 'T')`,
    ],
    [
      'an instant',
      `TIMESTAMPTZ '2026-01-01 02:00:00.123456+02'`,
      `strftime(make_timestamp(epoch_us(v)), '%Y-%m-%dT%H:%M:%S.%fZ')`,
    ],
    [
      'a time before 1970',
      `TIMESTAMP_MS '1969-12-31 23:59:59.999'`,
      `strftime(v::TIMESTAMP, '%Y-%m-%dT%H:%M:%S.%g')`,
    ],
    ['the first day', `DATE '0001-01-01'`, `strftime(v, '%Y-%m-%d')`],
    ['a time of day', `TIME '23:59:59.999999'`, 'v::VARCHAR'],
    ['a UUID', `'6ba7b810-9dad-11d1-80b4-00c04fd430c8'::UUID`, 'v::VARCHAR'],
  ] as const,
  ([name, expression, spelled]) =>
    test(`${name} loads as DuckDB reads it`, async () => {
      await using folder = await directory();
      const path = join(folder.path, 'a.parquet');
      await value(expression)(path);

      const rows = await loaded(
        folder.path,
        ['*.parquet'],
        'SELECT CAST("v" AS TEXT) AS "v" FROM "rows"',
      );

      await using database = await new DuckDB().database();
      const answer = await database.connection.runAndReadAll(
        `SELECT ${spelled} FROM read_parquet('${path}')`,
      );
      assert.deepEqual(
        rows.map(({ v }) => [v]),
        answer.getRows(),
      );
    }),
);

// Breaks when bytes load as text, or when a FLOAT loads as its short spelling
// and not as its value.
test('bytes that are no text and a FLOAT load as DuckDB reads them', async () => {
  await using folder = await directory();
  const path = join(folder.path, 'a.parquet');
  await query(String.raw`SELECT '\xFF\x00a'::BLOB AS b, 0.1::FLOAT AS f`)(path);

  const rows = await loaded(
    folder.path,
    ['*.parquet'],
    'SELECT hex("b") AS "b", "f" FROM "rows"',
  );

  await using database = await new DuckDB().database();
  const answer = await database.connection.runAndReadAll(
    `SELECT hex(b), f::DOUBLE FROM read_parquet('${path}')`,
  );
  assert.deepEqual(
    rows.map(({ b, f }) => [b, f]),
    answer.getRows(),
  );
});

// Breaks when the two words of an INT96 are joined into one count, or when the
// nanoseconds are cut.
test('an INT96 loads with its nanoseconds and no zone', async () => {
  await using folder = await directory();
  const words = new DataView(new ArrayBuffer(12));
  // One nanosecond before the day 2024-01-01.
  words.setBigInt64(0, -1n, true);
  words.setInt32(8, 2_460_311, true);
  const buffer = new ByteWriter();
  const writer = new ParquetWriter({
    writer: buffer,
    schema: [
      { name: 'root', num_children: 1 },
      {
        name: 'v',
        type: 'FIXED_LEN_BYTE_ARRAY',
        type_length: 12,
        repetition_type: 'REQUIRED',
      },
    ],
    statistics: false,
  });
  await writer.write({
    columnData: [{ name: 'v', data: [new Uint8Array(words.buffer)] }],
  });
  // The writer has no INT96, whose 12 bytes are those of the fixed type.
  writer.schema = [
    { name: 'root', num_children: 1 },
    { name: 'v', type: 'INT96', repetition_type: 'REQUIRED' },
  ];
  for (const { columns } of writer.row_groups)
    for (const { meta_data } of columns)
      if (meta_data !== undefined) meta_data.type = 'INT96';
  await writer.finish();
  await writeFile(join(folder.path, 'a.parquet'), buffer.getBytes());

  const rows = await loaded(
    folder.path,
    ['*.parquet'],
    'SELECT "v" FROM "rows"',
  );

  assert.deepEqual(rows, [{ v: '2023-12-31T23:59:59.999999999' }]);
});

// Breaks when a value that elt has no form for loads as null, as a near number
// or as one of two values, or when its error does not say where it is.
void test.each(
  [
    ['NaN', `'nan'::DOUBLE`, /NaN/],
    ['an infinity in a list', `['inf'::DOUBLE]`, /Infinity/],
    ['a negative zero', `'-0.0'::DOUBLE`, /-0/],
    ['an infinite time', `'infinity'::TIMESTAMP`, /years/],
    ['a day before the year 0', `DATE '0044-03-15 (BC)'`, /years/],
    ['the end of a day as a time', `TIME '24:00:00'`, /24:00/],
    ['a JSON list', `'[1]'::JSON`, /not an object/],
    ['a JSON null', `'null'::JSON`, /not an object/],
    [
      'a JSON number of 20 digits',
      `'{"a":12345678901234567890}'::JSON`,
      /12345678901234567890/,
    ],
    ['a JSON name that repeats', `'{"a":1,"a":2}'::JSON`, /two values/],
  ] as const,
  ([name, expression, reason]) =>
    test(`${name} is refused by its file, its row and its column`, async (t) => {
      const { error, failureType } = await refusal(
        query(
          `SELECT v FROM (VALUES (1, NULL), (2, ${expression})) t(place, v) ORDER BY place`,
        ),
        t.signal,
      );

      assert.ok(error instanceof UnstorableParquetValueError);
      assert.deepEqual(
        [error.file, error.row, error.column],
        ['a.parquet', 1, 'v'],
      );
      assert.match(error.message, reason);
      assert.equal(failureType, 'config');
    }),
);

// Breaks when a value that DuckDB does not write fails with no file and no row.
// The last one is so deep that a walk with no limit overflows the stack.
void test.each(
  [
    [
      'a decimal of more digits than its column declares',
      stored(
        { type: 'INT32', converted_type: 'DECIMAL', precision: 2, scale: 0 },
        [12n, 123n],
      ),
      /123 has more than the 2 digits/,
    ],
    [
      'a JSON text with a lone surrogate',
      json('{}', String.raw`{"a":"\ud83d"}`),
      /lone surrogate/,
    ],
    [
      'a JSON name with a lone surrogate',
      json('{}', String.raw`{"\ud83d":1}`),
      /lone surrogate/,
    ],
    ['a negative zero in a JSON object', json('{}', '{"a":-0}'), /-0/],
    [
      'a JSON name that repeats beside colons and quotes in strings',
      json('{"a:":"\\"b\\":"}', '{"a:":"\\\\","b":1,"b":2}'),
      /two values/,
    ],
    ['a JSON object of 1,001 levels', json('{}', nested(1001)), /1000 levels/],
    [
      'a JSON object of 50,000 levels',
      json('{}', nested(50_000)),
      /1000 levels/,
    ],
  ] as const,
  ([name, write, reason]) =>
    test(`${name} is refused by its file, its row and its column`, async (t) => {
      const { error, failureType } = await refusal(write, t.signal);

      assert.ok(error instanceof UnstorableParquetValueError);
      assert.deepEqual(
        [error.file, error.row, error.column],
        ['a.parquet', 1, 'v'],
      );
      assert.match(error.message, reason);
      assert.equal(failureType, 'config');
    }),
);

// Breaks when a check of a JSON object refuses more than elt does, such as a
// colon in a string that it takes for the end of a name, or when it overflows the
// stack for a string of many escapes.
void test.each(
  [
    ['of 1,000 levels', nested(1000)],
    ['with a quote and a colon in a string', String.raw`{"a":"\":"}`],
    ['with a backslash that ends a string', String.raw`{"a":"\\","b":1}`],
    ['with a string of 15 MB', `{"a":"${String.raw`\"x`.repeat(5_000_000)}"}`],
  ] as const,
  ([name, text]) =>
    test(`a JSON object ${name} loads whole`, async () => {
      await using folder = await directory();
      await json(text)(join(folder.path, 'a.parquet'));

      const rows = await loaded(
        folder.path,
        ['*.parquet'],
        'SELECT "v" FROM "rows"',
      );

      // A failure that shows two texts of 15 MB is of no use.
      assert.deepEqual(
        rows.map(({ v }) => hash('sha256', String(v))),
        [hash('sha256', text)],
      );
    }),
);

// Breaks when a column that no file gives a type stops its stream, or when a
// time of day in UTC loads as it reads in its zone.
void test.each(
  [
    ['a column with no type', 'NULL', null],
    ['a time of day in UTC', `TIMETZ '10:00:00+02'`, '08:00:00.000000'],
  ] as const,
  ([name, expression, expected]) =>
    test(`${name} loads as ${String(expected)}`, async () => {
      await using folder = await directory();
      await value(expression)(join(folder.path, 'a.parquet'));

      const rows = await loaded(
        folder.path,
        ['*.parquet'],
        'SELECT "v" FROM "rows"',
      );

      assert.deepEqual(rows, [{ v: expected }]);
    }),
);

// Breaks when bytes that are not UTF-8 load with U+FFFD in place of them.
test('a text whose bytes are not UTF-8 is refused by name', async (t) => {
  const { error, failureType } = await refusal(
    stored({ type: 'BYTE_ARRAY', converted_type: 'UTF8' }, [
      new Uint8Array([0xff]),
    ]),
    t.signal,
  );

  assert.ok(error instanceof ParquetValueError);
  assert.equal(error.column, 'v');
  assert.equal(failureType, 'config');
});

// Breaks when a nested value loads as text, loses a null, an empty list or a
// digit, or when a map loses a key that is no text.
void test.each(
  [
    [
      'a list',
      '[1, NULL, 3]',
      `SELECT "key", "value" FROM "rows", json_each("rows"."v")`,
      [
        { key: 0, value: 1 },
        { key: 1, value: null },
        { key: 2, value: 3 },
      ],
    ],
    [
      'a list of lists',
      '[[1], []]',
      `SELECT "v"->>'$[0][0]' AS "first", json_array_length("v", '$[1]') AS "empty" FROM "rows"`,
      [{ first: 1, empty: 0 }],
    ],
    [
      'a group that holds a list of groups',
      `{'name': 'x', 'lines': [{'price': 12345678901234567890.0123456789::DECIMAL(38,10), 'sku': 9007199254740993::BIGINT}]}`,
      `SELECT "v"->>'$.name' AS "name", "v"->>'$.lines[0].price' AS "price", "v"->>'$.lines[0].sku' AS "sku" FROM "rows"`,
      [
        {
          name: 'x',
          price: '12345678901234567890.0123456789',
          sku: '9007199254740993',
        },
      ],
    ],
    [
      'a map with a key that is no text',
      `MAP {2: 'b', 1: NULL}`,
      `SELECT "value"->>'$.key' AS "key", "value"->>'$.value' AS "value" FROM "rows", json_each("rows"."v")`,
      [
        { key: 2, value: 'b' },
        { key: 1, value: null },
      ],
    ],
    [
      'a JSON object',
      `'{"a":1.50,"b":{"c":["x:\\"y",1e2]}}'::JSON`,
      `SELECT "v"->>'$.a' AS "a", "v"->>'$.b.c[0]' AS "text", "v"->>'$.b.c[1]' AS "number" FROM "rows"`,
      [{ a: 1.5, text: 'x:"y', number: 100 }],
    ],
    [
      'an interval',
      `INTERVAL '1 month 2 days 3 seconds'`,
      `SELECT "v"->>'$.months' AS "months", "v"->>'$.days' AS "days", "v"->>'$.milliseconds' AS "milliseconds" FROM "rows"`,
      [{ months: 1, days: 2, milliseconds: 3000 }],
    ],
    [
      'a shredded VARIANT',
      '42::VARIANT',
      `SELECT "v"->>'$.metadata' AS "metadata", "v"->>'$.value' AS "value", "v"->>'$.typed_value' AS "typed" FROM "rows"`,
      [{ metadata: 'AQAA', value: null, typed: 42 }],
    ],
  ] as const,
  ([name, expression, select, expected]) =>
    test(`${name} loads as what it is, part by part`, async () => {
      await using folder = await directory();
      await value(expression)(join(folder.path, 'a.parquet'));

      const rows = await loaded(folder.path, ['*.parquet'], select);

      assert.deepEqual(rows, expected);
    }),
);

// Breaks when a description says how a record spells a value, such as bytes as
// base64: a destination stores the bytes, and a reader of the catalog would
// decode them.
void test.each(
  [
    ['bytes', `'a'::BLOB`, 'bytes'],
    ['an int64', '1::BIGINT', 'an integer of 64 bits'],
    ['a uint64', '1::UBIGINT', 'an unsigned integer of 64 bits'],
    [
      'a decimal',
      '1::DECIMAL(9,4)',
      'a decimal of 9 digits, 4 of them after the point',
    ],
  ] as const,
  ([name, expression, meaning]) =>
    test(`the description of ${name} says what the value is`, async (t) => {
      await using folder = await directory();
      await value(expression)(join(folder.path, 'a.parquet'));
      const source = new ParquetFilesSource({
        name: 'files',
        root: folder.path,
        streams: { rows: { globs: ['*.parquet'] } },
      });

      const catalog = await source.discover({ signal: t.signal });

      assert.equal(
        catalog.get('rows').jsonSchema.properties?.v?.description,
        `The column v of the files: ${meaning}.`,
      );
    }),
);

// Breaks when the values of a file are read as the united type, and not as its
// own: a count of milliseconds then loads as one of nanoseconds.
test('files with narrower types load into the united ones with no loss', async () => {
  await using folder = await directory();
  await query(
    `SELECT 1::INTEGER AS n, 1::UINTEGER AS u, TIMESTAMP_MS '2026-01-01 00:00:00.5' AS at, {'a': 1} AS g`,
  )(join(folder.path, 'a.parquet'));
  await query(
    `SELECT 9007199254740993::BIGINT AS n, (-1)::BIGINT AS u, TIMESTAMP_NS '2026-01-01 00:00:00.000000001' AS at, {'a': 2, 'b': 'x'} AS g`,
  )(join(folder.path, 'b.parquet'));

  const rows = await loaded(
    folder.path,
    ['*.parquet'],
    `SELECT CAST("n" AS TEXT) AS "n", CAST("u" AS TEXT) AS "u", "at", "g"->>'$.a' AS "a", "g"->>'$.b' AS "b" FROM "rows" ORDER BY "file"`,
  );

  assert.deepEqual(rows, [
    { n: '1', u: '1', at: '2026-01-01T00:00:00.500000000', a: 1, b: null },
    {
      n: '9007199254740993',
      u: '-1',
      at: '2026-01-01T00:00:00.000000001',
      a: 2,
      b: 'x',
    },
  ]);
});

// Writes the record with elt-parquet, loads its file, and gives what the select
// reads.
async function roundTrip(
  properties: Properties,
  record: Record<string, unknown>,
  select: string,
): Promise<Record<string, unknown>[]> {
  await using folder = await directory();
  const source = new IterableSource({
    identity: 'records',
    streams: {
      records: {
        description: 'The record of the test.',
        jsonSchema: {
          type: 'object',
          properties,
          required: Object.keys(properties),
        },
        primaryKey: ['id'],
        snapshot: () => [record],
      },
    },
  });
  const destination = new ParquetDestination({
    url: join(folder.path, 'lake'),
  });
  await new Pipeline({
    history: new ParquetSyncHistory(),
    clock: globalThis,
    admission: new SemaphoreSlim(1),
    connections: [
      new Connection({
        name: 'records',
        source,
        destination,
        steps: [
          new Copy(source.streams.records, destination.table('records'), {
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite',
          }),
        ],
      }),
    ],
  }).run();
  return await loaded(folder.path, ['lake/records/*.parquet'], select);
}

// Breaks when a type that elt-parquet writes comes back as another value.
test('the rows that elt-parquet wrote come back equal', async () => {
  const record = {
    id: 'a',
    text: 'é\n',
    flag: true,
    real: 0.1,
    int64: '-9223372036854775808',
    decimal: '-9999999999999999999999999999.9999999999',
    instant: '0001-01-01T00:00:00.123456Z',
    local: '2026-01-01T00:00:00.123456789',
    time: '23:59:59.999999',
    day: '9999-12-31',
    bytes: '/wA=',
    nothing: null,
  };

  const rows = await roundTrip(
    {
      id: { type: 'string' },
      text: { type: 'string' },
      flag: { type: 'boolean' },
      real: { type: 'number' },
      int64: { type: 'string', format: 'int64' },
      decimal: { type: 'string', format: 'decimal', precision: 38, scale: 10 },
      instant: { type: 'string', format: 'date-time', precision: 6 },
      local: { type: 'string', format: 'date-time-local', precision: 9 },
      time: { type: 'string', format: 'time-local', precision: 6 },
      day: { type: 'string', format: 'date' },
      bytes: { type: 'string', contentEncoding: 'base64' },
      nothing: { type: ['string', 'null'] },
    },
    record,
    `SELECT "id", "text", "flag", "real", CAST("int64" AS TEXT) AS "int64", "decimal", "instant", "local", "time", "day", hex("bytes") AS "bytes", "nothing" FROM "rows"`,
  );

  assert.deepEqual(rows, [{ ...record, flag: 1, bytes: 'FF00' }]);
});

// Breaks when a nested value that elt-parquet wrote comes back with another
// name, another order or a part less.
test('the nested values that elt-parquet wrote come back equal', async () => {
  const order = {
    lines: [{ sku: '9007199254740993', tags: ['a', null] }],
    notes: [[], ['x']],
  };

  const [row] = await roundTrip(
    {
      id: { type: 'string' },
      order: {
        type: 'object',
        properties: {
          lines: {
            type: 'array',
            items: {
              type: 'object',
              properties: {
                sku: { type: 'string', format: 'int64' },
                tags: { type: 'array', items: { type: ['string', 'null'] } },
              },
              required: ['sku', 'tags'],
            },
          },
          notes: {
            type: 'array',
            items: { type: 'array', items: { type: 'string' } },
          },
        },
        required: ['lines', 'notes'],
      },
    },
    { id: 'a', order },
    'SELECT "order" FROM "rows"',
  );

  assert.deepEqual(JSON.parse(String(row?.order)), order);
});

import assert from 'node:assert/strict';
import { chmod, glob, rm } from 'node:fs/promises';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';

import { SemaphoreSlim } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { test } from '@zukhruf/parameterized-test';
import { Command } from '@zukhruf/process';
import { DuckDB } from '@zukhruf/testing/duckdb';

import {
  Catalog,
  Connection,
  Copy,
  type CopyModes,
  type FailureType,
  type FieldSchema,
  Pipeline,
  PipelineError,
  type Properties,
  Source,
  type SourceMessage,
  Stream,
  SyncHistory,
  TargetOwnedError,
} from '@eltjs/elt';

import { ParquetDestination, type ParquetTable } from './index.ts';

// Reads its records in order, then waits for end, which can throw.
class Products extends Source {
  readonly identity = 'products';
  readonly stream: Stream;
  protected readonly catalog: Catalog;
  readonly #records: readonly unknown[];
  readonly #end: () => Promise<void>;
  reads = 0;

  constructor(
    properties: Properties,
    records: readonly unknown[],
    end: () => Promise<void> = async () => {},
    {
      required = Object.keys(properties),
      partitionKey,
    }: { required?: string[]; partitionKey?: string[] } = {},
  ) {
    super();
    this.stream = new Stream({
      name: 'products',
      jsonSchema: { type: 'object', properties, required },
      primaryKey: ['id'],
      partitionKey,
      supportedSyncModes: ['full_refresh', 'incremental'],
      sourceDefinedCursor: true,
      emitsDeletes: true,
    });
    this.catalog = new Catalog([this.stream]);
    this.#records = records;
    this.#end = end;
  }

  override coverage() {
    return { description: 'test', selection: {} };
  }

  override async currentAsOf() {
    return null;
  }

  // No test watches: each runs the pipeline itself.
  override changeSignals() {
    return [];
  }

  protected override async open() {
    return new AsyncDisposableStack();
  }

  protected override async *extract(
    ..._read: Parameters<Source['extract']>
  ): AsyncGenerator<SourceMessage> {
    this.reads += 1;
    for (const data of this.#records) yield { stream: 'products', data };
    await this.#end();
  }
}

class Unrecorded extends SyncHistory<ParquetTable> {
  protected override async recordChecks(): Promise<void> {}

  override async install(): Promise<void> {}

  override failureType(): FailureType {
    return 'config';
  }

  override async begin() {
    return {
      finish: async () => {},
      fail: async () => {},
      [Symbol.asyncDispose]: async () => {},
    };
  }
}

// A lake folder that one copy of each call loads and DuckDB reads.
class Lake {
  readonly #url: string;

  constructor(url: string) {
    this.#url = url;
  }

  // The pipeline of one copy, named by id, of source into a table.
  pipeline(
    source: Products,
    {
      id = 'products',
      table = 'products',
      modes = { syncMode: 'full_refresh', destinationSyncMode: 'overwrite' },
    }: { id?: string; table?: string; modes?: CopyModes } = {},
  ) {
    const destination = new ParquetDestination({ url: this.#url });
    return new Pipeline({
      clock: globalThis,
      history: new Unrecorded(),
      connections: [
        new Connection({
          name: id,
          source,
          destination,
          steps: [
            new Copy(source.stream, destination.table(table), { id, ...modes }),
          ],
        }),
      ],
      admission: new SemaphoreSlim(1),
    });
  }

  // What DuckDB gives for a query over products, the files of the table.
  async query(sql: string, files = 'products/*.parquet') {
    await using database = await new DuckDB().database();
    await database.connection.run(`SET TimeZone = 'UTC'`);
    await database.connection.run(
      `CREATE VIEW products AS SELECT * FROM read_parquet('${this.#url}/${files}')`,
    );
    const result = await database.connection.runAndReadAll(sql);
    return result.getRowObjectsJson();
  }
}

// The errors of the copies of a run that must fail.
const rejection = async (running: Promise<unknown>) => {
  const error = await running.then(
    () => assert.fail('the run succeeded'),
    (error: unknown) => error,
  );
  assert.ok(error instanceof PipelineError, String(error));
  return error.results.flatMap(({ failures }) =>
    failures.map((failure) => failure.error),
  );
};

const id: Properties = { id: { type: 'integer' } };

test('an overwrite replaces the rows of the last run with the rows of this one', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(join(scratch.path, 'lake'));

  await lake.pipeline(new Products(id, [{ id: 1 }, { id: 2 }])).run();
  await lake.pipeline(new Products(id, [{ id: 3 }])).run();

  assert.deepEqual(await lake.query('SELECT id FROM products'), [{ id: '3' }]);
});

test('a run that fails halfway through an overwrite leaves the old rows, and no draft', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  await lake.pipeline(new Products(id, [{ id: 1 }, { id: 2 }])).run();
  const closing = new Products(id, [{ id: 3 }], async () => {
    throw new Error('the shop closed');
  });

  const errors = await rejection(lake.pipeline(closing).run());

  assert.match(String(errors), /the shop closed/);
  assert.deepEqual(await lake.query('SELECT id FROM products ORDER BY id'), [
    { id: '1' },
    { id: '2' },
  ]);
  assert.deepEqual(
    await Array.fromAsync(glob('**/*.tmp', { cwd: scratch.path })),
    [],
  );
});

test('a partition that the source reports as failed, after another one loaded, leaves the old rows, and no draft', async () => {
  // Reads the partition of id 3, and fails the one of id 4 after its row.
  class Shops extends Products {
    protected override partitions() {
      return [{ id: 3 }, { id: 4 }];
    }

    protected override async *extract(
      ...[, , partition]: Parameters<Source['extract']>
    ): AsyncGenerator<SourceMessage> {
      yield { stream: 'products', data: { ...partition } };
      if (partition?.id === 4) throw new Error('shop 4 closed');
    }
  }
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  await lake.pipeline(new Products(id, [{ id: 1 }, { id: 2 }])).run();
  const shops = new Shops(id, [], undefined, { partitionKey: ['id'] });

  const errors = await rejection(lake.pipeline(shops).run());

  assert.match(String(errors), /shop 4 closed/);
  assert.deepEqual(await lake.query('SELECT id FROM products ORDER BY id'), [
    { id: '1' },
    { id: '2' },
  ]);
  assert.deepEqual(
    await Array.fromAsync(glob('**/*.tmp', { cwd: scratch.path })),
    [],
  );
});

test('a reader in another process always finds the file and counts every row of one run, and no other, while overwrites replace the table', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  const replace = (version: number) =>
    lake
      .pipeline(
        new Products(
          { ...id, version: { type: 'integer' } },
          Array.from({ length: 4000 }, (_, id) => ({ id, version })),
        ),
      )
      .run();
  await replace(0);
  // Counts until its stdin ends, then tells what it saw. A thread of its own
  // looks for the file without a pause, since a gap in a replace is shorter
  // than a query.
  const counting = `
    import { once } from 'node:events';
    import { Worker } from 'node:worker_threads';
    import { DuckDBInstance } from '@duckdb/node-api';
    const ended = new Int32Array(new SharedArrayBuffer(4));
    const looking = new Worker(\`
      import { existsSync } from 'node:fs';
      import { parentPort, workerData } from 'node:worker_threads';
      const { ended, file } = workerData;
      let found = 0;
      let missing = 0;
      parentPort.postMessage('looking');
      while (Atomics.load(ended, 0) === 0)
        if (existsSync(file)) found += 1;
        else missing += 1;
      parentPort.postMessage({ found, missing });
    \`, { eval: true, workerData: { ended, file: process.env.LAKE + '/products/data.parquet' } });
    await once(looking, 'message');
    const connection = await (await DuckDBInstance.create(':memory:')).connect();
    let stopped = false;
    process.stdin.on('end', () => { stopped = true; }).resume();
    const query = "SELECT count(*)::INTEGER, count(DISTINCT version)::INTEGER, min(version)::INTEGER FROM read_parquet('" + process.env.LAKE + "/products/*.parquet')";
    let right = 0;
    const wrong = [];
    const versions = new Set();
    while (!stopped) {
      try {
        const [[rows, distinct, version]] = (await connection.runAndReadAll(query)).getRows();
        if (rows === 4000 && distinct === 1) right += 1;
        else wrong.push([rows, distinct]);
        versions.add(version);
      } catch (error) { wrong.push(String(error)); }
      if (right === 1) console.log('reading');
      await new Promise((resolve) => setImmediate(resolve));
    }
    const looked = once(looking, 'message');
    Atomics.store(ended, 0, 1);
    const [{ found, missing }] = await looked;
    console.log(JSON.stringify({ right, wrong: wrong.slice(0, 20), versions: versions.size, found, missing }));
  `;
  await using reader = await new Command(
    process.execPath,
    ['--input-type=module', '-e', counting],
    {
      cwd: import.meta.dirname,
      env: { ...process.env, LAKE: scratch.path },
      clock: globalThis,
    },
  ).start({ stdin: 'pipe', stderr: 'inherit', ready: { line: 'reading' } });

  for (let version = 1; version <= 100; version += 1) await replace(version);
  reader.stdin.end();
  const lines = await Array.fromAsync(reader.lines());
  const told: unknown = JSON.parse(lines.at(-1) ?? '');
  assert.ok(told instanceof Object);
  const { right, wrong, versions, found, missing } =
    Object.fromEntries<unknown>(Object.entries(told));

  assert.equal(
    missing,
    0,
    `missing ${Number(missing)} times, found ${Number(found)} times`,
  );
  assert.ok(Number(found) >= 10_000, `found ${Number(found)} times`);
  assert.deepEqual(wrong, []);
  assert.ok(Number(right) >= 20, `${Number(right)} right reads`);
  assert.ok(Number(versions) >= 5, `reads of ${Number(versions)} versions`);
});

test('an overwrite takes a column that changed its type, a new one and the loss of one', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  const before = {
    price: { type: 'number' },
    old: { type: 'string' },
  } as const;
  const after = {
    price: { type: 'string' },
    sold: { type: 'boolean' },
  } as const;
  await lake
    .pipeline(
      new Products({ ...id, ...before }, [{ id: 1, price: 2, old: '' }]),
    )
    .run();

  await lake
    .pipeline(
      new Products({ ...id, ...after }, [{ id: 1, price: 'two', sold: true }]),
    )
    .run();

  assert.deepEqual(await lake.query('SELECT * FROM products'), [
    { id: '1', price: 'two', sold: true },
  ]);
});

void test.each(
  [
    { syncMode: 'incremental', destinationSyncMode: 'append_dedup' },
    { syncMode: 'full_refresh', destinationSyncMode: 'overwrite_dedup' },
  ] as const,
  (modes) =>
    test(`a copy that asks for ${modes.destinationSyncMode} is refused before its source is read`, async () => {
      await using scratch = await new TemporaryFiles().directory(
        'elt-parquet-',
      );
      const source = new Products(id, [{ id: 1 }]);

      await assert.rejects(
        async () => new Lake(scratch.path).pipeline(source, { modes }).run(),
        {
          name: 'TypeError',
          message: `Destination does not support ${modes.destinationSyncMode}`,
        },
      );
      assert.equal(source.reads, 0);
    }),
);

void test.each(['products', 'Products'], (table) =>
  test(`a second copy into the table of another copy, by the name ${table}, fails in a later run and reads nothing, until the first copy is cleared`, async () => {
    await using scratch = await new TemporaryFiles().directory('elt-parquet-');
    const lake = new Lake(scratch.path);
    const first = new Products(id, [{ id: 1 }]);
    const second = new Products(id, [{ id: 2 }]);
    const stored = () =>
      lake.query('SELECT id FROM products', '[pP]roducts/*.parquet');
    await lake.pipeline(first).run();

    const [refused] = await rejection(
      lake.pipeline(second, { id: 'second', table }).run(),
    );
    const kept = await stored();
    const read = second.reads;
    await lake.pipeline(first).clear();
    await lake.pipeline(second, { id: 'second', table }).run();

    assert.ok(refused instanceof TargetOwnedError, String(refused));
    assert.equal(read, 0);
    assert.deepEqual(kept, [{ id: '1' }]);
    assert.deepEqual(await stored(), [{ id: '2' }]);
  }),
);

void test.each(['products', 'Products'], (table) =>
  test(`a clear of the table of another copy, by the name ${table}, is refused and leaves its rows`, async () => {
    await using scratch = await new TemporaryFiles().directory('elt-parquet-');
    const lake = new Lake(scratch.path);
    await lake.pipeline(new Products(id, [{ id: 1 }])).run();

    await assert.rejects(
      lake.pipeline(new Products(id, []), { id: 'second', table }).clear(),
      TargetOwnedError,
    );

    assert.deepEqual(await lake.query('SELECT id FROM products'), [
      { id: '1' },
    ]);
  }),
);

test('a copy that now spells the name of its table in another case clears the file that it wrote', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  const source = new Products(id, [{ id: 1 }]);
  await lake.pipeline(source).run();

  await lake.pipeline(source, { table: 'Products' }).clear();

  assert.deepEqual(
    await Array.fromAsync(glob('**/*.parquet', { cwd: scratch.path })),
    [],
  );
});

test('of two copies that load one table at once, the second to commit fails and leaves the rows of the first', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  const secondRead = Promise.withResolvers<void>();
  const firstCommitted = Promise.withResolvers<void>();
  const second = rejection(
    lake
      .pipeline(
        new Products(id, [{ id: 2 }], async () => {
          secondRead.resolve();
          await firstCommitted.promise;
        }),
        { id: 'second' },
      )
      .run(),
  );
  await Promise.race([secondRead.promise, second]);
  await lake.pipeline(new Products(id, [{ id: 1 }])).run();
  firstCommitted.resolve();

  const [refused] = await second;

  assert.ok(refused instanceof TargetOwnedError, String(refused));
  assert.deepEqual(await lake.query('SELECT id FROM products'), [{ id: '1' }]);
});

test('a table whose folder a person removed is free for another copy', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  await lake.pipeline(new Products(id, [{ id: 1 }])).run();
  await rm(join(scratch.path, 'products'), { recursive: true });

  await lake.pipeline(new Products(id, [{ id: 2 }]), { id: 'second' }).run();

  assert.deepEqual(await lake.query('SELECT id FROM products'), [{ id: '2' }]);
});

// Every value of a type, with a null after them, as DuckDB names the type
// and spells the values.
void test.each(
  [
    [{ type: 'string' }, ['', 'é 𝄞\n"'], 'VARCHAR', ['', 'é 𝄞\n"']],
    [
      { type: 'integer' },
      [Number.MAX_SAFE_INTEGER, Number.MIN_SAFE_INTEGER, 0],
      'BIGINT',
      ['9007199254740991', '-9007199254740991', '0'],
    ],
    [
      { type: 'string', format: 'int64' },
      ['9223372036854775807', '-9223372036854775808'],
      'BIGINT',
      ['9223372036854775807', '-9223372036854775808'],
    ],
    [
      { type: 'number' },
      [0.1, -1.5e300, 5e-324, 3],
      'DOUBLE',
      ['0.1', '-1.5e+300', '5e-324', '3.0'],
    ],
    [{ type: 'boolean' }, [true, false], 'BOOLEAN', ['true', 'false']],
    [
      { type: 'string', format: 'date' },
      ['0001-01-01', '1969-12-31', '9999-12-31'],
      'DATE',
      ['0001-01-01', '1969-12-31', '9999-12-31'],
    ],
    [
      { type: 'string', format: 'date-time' },
      ['1969-12-31T23:59:59.999Z', '9999-12-31T00:00:00.000Z'],
      'TIMESTAMP WITH TIME ZONE',
      ['1969-12-31 23:59:59.999+00', '9999-12-31 00:00:00+00'],
    ],
    [
      { type: 'string', format: 'date-time', precision: 0 },
      ['0001-01-01T00:00:01Z'],
      'TIMESTAMP WITH TIME ZONE',
      ['0001-01-01 00:00:01+00'],
    ],
    [
      { type: 'string', format: 'date-time', precision: 6 },
      ['2026-12-22T10:11:12.123456Z'],
      'TIMESTAMP WITH TIME ZONE',
      ['2026-12-22 10:11:12.123456+00'],
    ],
    [
      { type: 'string', format: 'date-time', precision: 9 },
      // DuckDB reads the last instant of 64 bits, a nanosecond later, as
      // infinity.
      [
        '2026-12-22T10:11:12.123456789Z',
        '1969-12-31T23:59:59.999999999Z',
        '1677-09-21T00:12:43.145224192Z',
        '2262-04-11T23:47:16.854775806Z',
      ],
      'TIMESTAMPTZ_NS',
      [
        '2026-12-22 10:11:12.123456789+00',
        '1969-12-31 23:59:59.999999999+00',
        '1677-09-21 00:12:43.145224192+00',
        '2262-04-11 23:47:16.854775806+00',
      ],
    ],
    [
      { type: 'string', format: 'date-time-local', precision: 6 },
      ['2026-12-22T10:11:12.123456'],
      'TIMESTAMP',
      ['2026-12-22 10:11:12.123456'],
    ],
    [
      { type: 'string', format: 'date-time-local', precision: 7 },
      ['2026-12-22T10:11:12.1234567'],
      'TIMESTAMP_NS',
      ['2026-12-22 10:11:12.1234567'],
    ],
    [
      { type: 'string', format: 'time-local', precision: 6 },
      ['00:00:00.000000', '23:59:59.999999'],
      'TIME',
      ['00:00:00', '23:59:59.999999'],
    ],
    [
      { type: 'string', format: 'time-local', precision: 9 },
      ['23:59:59.123456789'],
      'TIME_NS',
      ['23:59:59.123456789'],
    ],
    [
      { type: 'string', format: 'decimal', precision: 9, scale: 2 },
      ['1234567.89', '-0.01', '0.00'],
      'DECIMAL(9,2)',
      ['1234567.89', '-0.01', '0.00'],
    ],
    [
      { type: 'string', format: 'decimal', precision: 18, scale: 0 },
      ['999999999999999999', '-999999999999999999'],
      'DECIMAL(18,0)',
      ['999999999999999999', '-999999999999999999'],
    ],
    [
      { type: 'string', format: 'decimal', precision: 38, scale: 10 },
      [
        '1234567890123456789012345678.0123456789',
        '-9999999999999999999999999999.9999999999',
      ],
      'DECIMAL(38,10)',
      [
        '1234567890123456789012345678.0123456789',
        '-9999999999999999999999999999.9999999999',
      ],
    ],
    [
      { type: 'string', format: 'decimal', precision: 39, scale: 1 },
      ['12345678901234567890123456789012345678.1'],
      'VARCHAR',
      ['12345678901234567890123456789012345678.1'],
    ],
    [
      { type: 'string', format: 'decimal', precision: 5 },
      ['1.25'],
      'VARCHAR',
      ['1.25'],
    ],
    [
      { type: 'string', format: 'decimal' },
      ['0.1234567890123456789012345678901234567890123'],
      'VARCHAR',
      ['0.1234567890123456789012345678901234567890123'],
    ],
    [
      { type: 'string', contentEncoding: 'base64' },
      ['', 'AP9h'],
      'BLOB',
      ['', String.raw`\x00\xFFa`],
    ],
    [
      { type: 'array', items: { type: 'string' } },
      [['a', 'b'], [], ['c']],
      'VARCHAR[]',
      ['[a, b]', '[]', '[c]'],
    ],
    [
      {
        type: 'array',
        items: { type: 'string', format: 'decimal', precision: 20, scale: 1 },
      },
      [['1234567890123456789.5'], []],
      'DECIMAL(20,1)[]',
      ['[1234567890123456789.5]', '[]'],
    ],
    [
      {
        type: 'array',
        items: { type: 'string', format: 'date-time' },
      },
      [['2026-12-22T10:11:12.500Z']],
      'TIMESTAMP WITH TIME ZONE[]',
      [`['2026-12-22 10:11:12.5+00']`],
    ],
    [
      {
        type: 'array',
        items: {
          type: 'object',
          properties: {
            sku: { type: 'string', format: 'int64' },
            'Unit price': { type: ['number', 'null'] },
          },
          required: ['sku', 'Unit price'],
        },
      },
      [
        [
          { sku: '9223372036854775807', 'Unit price': 2.5 },
          { sku: '1', 'Unit price': null },
        ],
        [],
      ],
      'STRUCT(sku BIGINT, Unit_price DOUBLE)[]',
      [
        `[{'sku': 9223372036854775807, 'Unit_price': 2.5}, {'sku': 1, 'Unit_price': NULL}]`,
        '[]',
      ],
    ],
  ] as const satisfies readonly (readonly [
    FieldSchema,
    readonly unknown[],
    string,
    readonly string[],
  ])[],
  ([field, values, type, spelled]) =>
    test(`${JSON.stringify(field)} reads back in DuckDB as ${type} with every value exact`, async () => {
      await using scratch = await new TemporaryFiles().directory(
        'elt-parquet-',
      );
      const lake = new Lake(scratch.path);

      await lake
        .pipeline(
          new Products(
            {
              ...id,
              whole: field,
              part: { ...field, type: [field.type, 'null'] },
            },
            [...values, null].map((value, id) => ({
              id,
              whole: value ?? values[0],
              part: value,
            })),
          ),
        )
        .run();

      assert.deepEqual(
        await lake.query(
          'SELECT typeof(part) AS type, whole::VARCHAR AS whole, part::VARCHAR AS part FROM products ORDER BY id',
        ),
        [...spelled, null].map((value) => ({
          type,
          whole: value ?? spelled[0],
          part: value,
        })),
      );
    }),
);

test('each column takes the name of its field under the naming rule of elt', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);

  await lake
    .pipeline(
      new Products(
        {
          ...id,
          'Unit price': { type: 'integer' },
          name: { type: 'string' },
          Name: { type: 'string' },
        },
        [{ id: 1, 'Unit price': 2, name: 'a', Name: 'b' }],
      ),
    )
    .run();

  assert.deepEqual(await lake.query('SELECT * FROM products'), [
    { id: '1', Unit_price: '2', name: 'a', Name_1: 'b' },
  ]);
});

void test.each(
  ['1677-09-21T00:12:43.145224191Z', '2262-04-11T23:47:16.854775808Z'],
  (at) =>
    test(`${at}, a time that nanoseconds in 64 bits cannot reach, fails the copy and changes no file`, async () => {
      await using scratch = await new TemporaryFiles().directory(
        'elt-parquet-',
      );
      const lake = new Lake(scratch.path);
      const properties: Properties = {
        ...id,
        at: { type: 'string', format: 'date-time', precision: 9 },
      };
      const now = '2026-12-22T00:00:00.000000001Z';
      await lake.pipeline(new Products(properties, [{ id: 1, at: now }])).run();

      const errors = await rejection(
        lake
          .pipeline(
            new Products(properties, [
              { id: 2, at: now },
              { id: 3, at },
            ]),
          )
          .run(),
      );

      assert.match(String(errors), /"at".*1677.*2262/);
      assert.deepEqual(await lake.query('SELECT id FROM products'), [
        { id: '1' },
      ]);
    }),
);

test('an optional field that a record leaves out reads as null, in the record and in an object of an array', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  const properties: Properties = {
    ...id,
    note: { type: 'string' },
    lines: {
      type: 'array',
      items: {
        type: 'object',
        properties: { sku: { type: 'string' }, price: { type: 'number' } },
        required: ['sku'],
      },
    },
  };

  await lake
    .pipeline(
      new Products(properties, [{ id: 1, lines: [{ sku: 'a' }] }], undefined, {
        required: ['id', 'lines'],
      }),
    )
    .run();

  assert.deepEqual(
    await lake.query('SELECT id, note, lines::VARCHAR AS lines FROM products'),
    [{ id: '1', note: null, lines: `[{'sku': a, 'price': NULL}]` }],
  );
});

const lines: FieldSchema = {
  type: 'array',
  items: {
    type: 'object',
    properties: { sku: { type: 'string', format: 'int64' } },
    required: ['sku'],
  },
};

void test.each(
  [
    ['name', { name: { type: 'string' } }, {}],
    ['sku', { lines }, { lines: [{}] }],
  ] as const satisfies readonly (readonly [string, Properties, object])[],
  ([field, properties, record]) =>
    test(`a record that leaves out the required field ${field} fails the copy and keeps the old table`, async () => {
      await using scratch = await new TemporaryFiles().directory(
        'elt-parquet-',
      );
      const lake = new Lake(scratch.path);
      await lake.pipeline(new Products(id, [{ id: 1 }])).run();

      const errors = await rejection(
        lake
          .pipeline(
            new Products({ ...id, ...properties }, [{ id: 2, ...record }]),
          )
          .run(),
      );

      assert.match(
        String(errors),
        new RegExp(`Record is missing field "${field}"`),
      );
      assert.deepEqual(await lake.query('SELECT * FROM products'), [
        { id: '1' },
      ]);
    }),
);

// A value that each kind of field refuses, and the field that the error names.
void test.each(
  [
    [{ type: 'string' }, 5, 'value'],
    [{ type: 'integer' }, 1.5, 'value'],
    [{ type: 'string', format: 'int64' }, '9223372036854775808', 'value'],
    [{ type: 'number' }, '1.5', 'value'],
    [{ type: 'boolean' }, 'true', 'value'],
    [{ type: 'string', format: 'date' }, '2026-02-30', 'value'],
    [{ type: 'string', format: 'date-time' }, '2026-12-22', 'value'],
    [
      { type: 'string', format: 'time-local', precision: 6 },
      '24:00:00.000000',
      'value',
    ],
    [
      { type: 'string', format: 'decimal', precision: 5, scale: 2 },
      '1.5',
      'value',
    ],
    [{ type: 'string', format: 'decimal' }, '01.5', 'value'],
    [{ type: 'string', contentEncoding: 'base64' }, 'AP9', 'value'],
    [{ type: 'array', items: { type: 'string' } }, 'a', 'value'],
    [{ type: 'array', items: { type: 'string' } }, ['a', 5], 'value'],
    [lines, [{ sku: '1' }, 5], 'value'],
    [lines, [{ sku: '1' }, { sku: 'two' }], 'sku'],
  ] as const satisfies readonly (readonly [FieldSchema, unknown, string])[],
  ([field, value, named]) =>
    test(`${JSON.stringify(value)} in a field of ${JSON.stringify(field)} fails the copy, names ${named} and keeps the old table`, async () => {
      await using scratch = await new TemporaryFiles().directory(
        'elt-parquet-',
      );
      const lake = new Lake(scratch.path);
      await lake.pipeline(new Products(id, [{ id: 1 }])).run();

      const errors = await rejection(
        lake
          .pipeline(new Products({ ...id, value: field }, [{ id: 2, value }]))
          .run(),
      );

      assert.match(String(errors), new RegExp(`Field "${named}" requires`));
      assert.deepEqual(await lake.query('SELECT * FROM products'), [
        { id: '1' },
      ]);
    }),
);

test('a field that is an object outside an array is refused before the source is read', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  // A schema that a host reads as JSON can hold an object here, which the type
  // refuses.
  const size: Properties = {
    // @ts-expect-error The type of a field has no object.
    size: { type: 'object', properties: { width: { type: 'number' } } },
  };
  const source = new Products({ ...id, ...size }, [
    { id: 1, size: { width: 2 } },
  ]);

  await assert.rejects(
    async () => new Lake(scratch.path).pipeline(source).run(),
    {
      name: 'TypeError',
      message:
        'Parquet holds an object only as an item of an array, not as field size',
    },
  );
  assert.equal(source.reads, 0);
});

test('a table folder that this process may not write fails the copy as a fault of the setup, and keeps the old table', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  const folder = join(scratch.path, 'products');
  await lake.pipeline(new Products(id, [{ id: 1 }])).run();
  await chmod(folder, 0o555);

  try {
    await assert.rejects(
      lake.pipeline(new Products(id, [{ id: 2 }])).run(),
      (error) => {
        assert.ok(error instanceof PipelineError, String(error));
        assert.deepEqual(
          error.results.flatMap(({ failures }) =>
            failures.map(({ failureType }) => failureType),
          ),
          ['config'],
        );
        return true;
      },
    );
    assert.deepEqual(await lake.query('SELECT id FROM products'), [
      { id: '1' },
    ]);
  } finally {
    await chmod(folder, 0o755);
  }
});

test('an overwrite with no rows leaves an empty table with its columns', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  const properties: Properties = {
    ...id,
    tags: { type: 'array', items: { type: 'string' } },
  };
  await lake.pipeline(new Products(properties, [{ id: 1, tags: ['a'] }])).run();

  await lake.pipeline(new Products(properties, [])).run();

  assert.deepEqual(await lake.query('SELECT * FROM products'), []);
  assert.deepEqual(
    await lake.query(
      'SELECT column_name, column_type FROM (DESCRIBE products)',
    ),
    [
      { column_name: 'id', column_type: 'BIGINT' },
      { column_name: 'tags', column_type: 'VARCHAR[]' },
    ],
  );
});

test('a file: URL names the same folder as its path', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const path = join(scratch.path, 'my lake');

  await new Lake(pathToFileURL(path).href)
    .pipeline(new Products(id, [{ id: 1 }]))
    .run();

  assert.deepEqual(await new Lake(path).query('SELECT id FROM products'), [
    { id: '1' },
  ]);
});

void test.each(['s3://lake/shop', 'gs://lake', 'az://lake'], (url) =>
  test(`${url} is refused as text and as a URL, since it is no local folder`, () => {
    assert.throws(() => new ParquetDestination({ url }), TypeError);
    assert.throws(
      () => new ParquetDestination({ url: new URL(url) }),
      TypeError,
    );
  }),
);

test('a url that names a file is refused', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-', {
    files: { lake: 'a file' },
  });

  assert.throws(
    () => new ParquetDestination({ url: join(scratch.path, 'lake') }),
    TypeError,
  );
});

test('a state file that is no database fails the copy as a fault of the setup, and changes no table', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-', {
    files: { '_elt/state.sqlite': 'no database'.repeat(100) },
  });

  await assert.rejects(
    new Lake(scratch.path).pipeline(new Products(id, [{ id: 1 }])).run(),
    (error) => {
      assert.ok(error instanceof PipelineError, String(error));
      assert.deepEqual(
        error.results.flatMap(({ failures }) =>
          failures.map(({ failureType }) => failureType),
        ),
        ['config'],
      );
      return true;
    },
  );
  assert.deepEqual(
    await Array.fromAsync(glob('**/*.parquet', { cwd: scratch.path })),
    [],
  );
});

void test.each(['_elt', '_ELT'], (name) =>
  test(`a table named ${name} is refused, since that folder holds the state`, () => {
    const destination = new ParquetDestination({ url: 'lake' });

    assert.throws(() => destination.table(name), TypeError);
  }),
);

test('an overwrite of five times the rows takes about the same peak memory', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  // Loads ROWS rows of about 4 KB, of which 100,000 fill a row group by count
  // and about 8,000 by size, then tells the most memory that it saw itself
  // take, in bytes: on Linux, maxRSS starts at the peak of the parent.
  const loading = `
    import { SemaphoreSlim } from '@zukhruf/async';
    import { Catalog, Connection, Copy, Pipeline, Source, Stream, SyncHistory } from '@eltjs/elt';
    const { ParquetDestination } = await import(process.env.DESTINATION);
    let most = 0;
    const measure = () => { most = Math.max(most, process.memoryUsage.rss()); };
    class Texts extends Source {
      identity = 'texts';
      texts = new Stream({
        name: 'texts',
        jsonSchema: { type: 'object', properties: { id: { type: 'integer' }, text: { type: 'string' } } },
        supportedSyncModes: ['full_refresh'],
      });
      catalog = new Catalog([this.texts]);
      coverage() { return { description: 'test', selection: {} }; }
      async currentAsOf() { return null; }
      async open() { return new AsyncDisposableStack(); }
      changeSignals() { return []; }
      async *extract() {
        for (let id = 0; id < Number(process.env.ROWS); id += 1) {
          if (id % 250 === 0) measure();
          yield { stream: 'texts', data: { id, text: String(id).padStart(4000, 'text ') } };
        }
      }
    }
    class Unrecorded extends SyncHistory {
      async recordChecks() {}
      async install() {}
      failureType() { return 'config'; }
      async begin() { return { finish: async () => {}, fail: async () => {}, [Symbol.asyncDispose]: async () => {} }; }
    }
    const source = new Texts();
    const destination = new ParquetDestination({ url: process.env.LAKE });
    await new Pipeline({
      clock: globalThis,
      history: new Unrecorded(),
      admission: new SemaphoreSlim(1),
      connections: [new Connection({ name: 'texts', source, destination, steps: [
        new Copy(source.texts, destination.table('products'), { syncMode: 'full_refresh', destinationSyncMode: 'overwrite' }),
      ] })],
    }).run();
    measure();
    process.stdout.write(String(most));
  `;
  const peak = async (rows: number) => {
    const url = join(scratch.path, String(rows));
    const run = await new Command(
      process.execPath,
      ['--input-type=module', '-e', loading],
      {
        cwd: import.meta.dirname,
        env: {
          ...process.env,
          DESTINATION: pathToFileURL(join(import.meta.dirname, 'index.ts'))
            .href,
          LAKE: url,
          ROWS: String(rows),
        },
        clock: globalThis,
      },
    ).run();
    assert.equal(run.exitCode, 0, run.stderr);
    assert.deepEqual(
      await new Lake(url).query('SELECT count(*) AS rows FROM products'),
      [{ rows: String(rows) }],
    );
    return Number(run.stdout);
  };

  const once = await peak(30_000);
  const fiveTimes = await peak(150_000);

  assert.ok(
    fiveTimes < once * 1.4,
    `${once} bytes for 30,000 rows, ${fiveTimes} for 150,000, ${fiveTimes / once} times`,
  );
});

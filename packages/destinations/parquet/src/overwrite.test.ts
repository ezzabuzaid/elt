import assert from 'node:assert/strict';
import { chmod, glob, readFile, rm } from 'node:fs/promises';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { inspect } from 'node:util';

import { Latch, SemaphoreSlim } from '@zukhruf/async';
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
  type Upstream,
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

test('a lake says that it cannot tell its retired copies, in place of an empty list', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(join(scratch.path, 'lake'));
  const pipeline = lake.pipeline(new Products(id, [{ id: 1 }]));
  const [connection] = pipeline.connections;
  assert.ok(connection);

  await assert.rejects(
    pipeline.retired(connection.name, connection.destination),
    /ParquetDestination does not record which connection loaded a target/,
  );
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
  const secondRead = new Latch();
  const firstCommitted = new Latch();
  const second = rejection(
    lake
      .pipeline(
        new Products(id, [{ id: 2 }], async () => {
          secondRead.open();
          await firstCommitted.wait();
        }),
        { id: 'second' },
      )
      .run(),
  );
  await Promise.race([secondRead.wait(), second]);
  await lake.pipeline(new Products(id, [{ id: 1 }])).run();
  firstCommitted.open();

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
      [Number.MAX_SAFE_INTEGER, Number.MIN_SAFE_INTEGER, 0, 2n ** 63n - 1n],
      'BIGINT',
      ['9007199254740991', '-9007199254740991', '0', '9223372036854775807'],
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
    [
      { type: 'array', items: { type: 'number' } },
      [[2.5e-20, 5e-324, 1.7976931348623157e308], [-1.7976931348623157e308]],
      'DOUBLE[]',
      [
        '[2.5e-20, 5e-324, 1.7976931348623157e+308]',
        '[-1.7976931348623157e+308]',
      ],
    ],
    [
      { type: 'array', items: { type: ['string', 'null'] } },
      [['a', null], [null], []],
      'VARCHAR[]',
      ['[a, NULL]', '[NULL]', '[]'],
    ],
    [
      {
        type: 'array',
        items: {
          type: ['array', 'null'],
          items: { type: ['integer', 'null'] },
        },
      },
      [[[1, null], [], null, [2]], [[]], [null], []],
      'BIGINT[][]',
      ['[[1, NULL], [], NULL, [2]]', '[[]]', '[NULL]', '[]'],
    ],
    [
      { type: 'array', items: { type: 'string', contentEncoding: 'base64' } },
      [['AP9h', ''], []],
      'BLOB[]',
      [String.raw`['\\x00\\xFFa', '']`, '[]'],
    ],
    [
      {
        type: 'object',
        properties: { city: { type: ['string', 'null'] } },
        required: ['city'],
      },
      [{ city: 'Amman' }, { city: null }],
      'STRUCT(city VARCHAR)',
      [`{'city': Amman}`, `{'city': NULL}`],
    ],
    [
      {
        type: 'object',
        properties: {
          geo: {
            type: ['object', 'null'],
            properties: {
              at: { type: 'array', items: { type: 'number' } },
              code: { type: 'integer' },
            },
            required: ['at', 'code'],
          },
        },
        required: ['geo'],
      },
      [{ geo: { at: [31.9, 35.9], code: 1 } }, { geo: null }],
      'STRUCT(geo STRUCT("at" DOUBLE[], code BIGINT))',
      [`{'geo': {'at': [31.9, 35.9], 'code': 1}}`, `{'geo': NULL}`],
    ],
    [
      {
        type: 'array',
        items: {
          type: ['object', 'null'],
          properties: {
            gtin: { type: 'string' },
            images: { type: ['array', 'null'], items: { type: 'string' } },
          },
          required: ['gtin', 'images'],
        },
      },
      [
        [{ gtin: 'a', images: ['b', 'c'] }, null, { gtin: 'd', images: [] }],
        [{ gtin: 'e', images: null }],
      ],
      'STRUCT(gtin VARCHAR, images VARCHAR[])[]',
      [
        `[{'gtin': a, 'images': [b, c]}, NULL, {'gtin': d, 'images': []}]`,
        `[{'gtin': e, 'images': NULL}]`,
      ],
    ],
    [
      {
        type: 'array',
        items: {
          type: 'object',
          properties: {
            key: { type: 'string' },
            value: { type: ['integer', 'null'] },
          },
          required: ['key', 'value'],
        },
      },
      [
        [
          { key: 'width', value: 2 },
          { key: 'width', value: null },
        ],
        [],
      ],
      'STRUCT("key" VARCHAR, "value" BIGINT)[]',
      [`[{'key': width, 'value': 2}, {'key': width, 'value': NULL}]`, '[]'],
    ],
    [
      {
        type: 'object',
        properties: {
          count: { type: 'string', format: 'int64' },
          price: {
            type: 'string',
            format: 'decimal',
            precision: 38,
            scale: 10,
          },
          sold: { type: 'string', format: 'date-time', precision: 9 },
          day: { type: 'string', format: 'date' },
          opens: { type: 'string', format: 'time-local', precision: 6 },
        },
        required: ['count', 'price', 'sold', 'day', 'opens'],
      },
      [
        {
          count: '9007199254740993',
          price: '1234567890123456789012345678.0123456789',
          sold: '2026-12-22T10:11:12.123456789Z',
          day: '0001-01-01',
          opens: '23:59:59.999999',
        },
      ],
      'STRUCT(count BIGINT, price DECIMAL(38,10), sold TIMESTAMPTZ_NS, "day" DATE, opens TIME)',
      [
        `{'count': 9007199254740993, 'price': 1234567890123456789012345678.0123456789, 'sold': '2026-12-22 10:11:12.123456789+00', 'day': 0001-01-01, 'opens': '23:59:59.999999'}`,
      ],
    ],
    [
      { type: 'object' },
      [{ b: [1, { c: null }], a: 'é"' }, {}],
      'JSON',
      [String.raw`{"a":"é\"","b":[1,{"c":null}]}`, '{}'],
    ],
    [
      { type: 'array', items: { type: ['object', 'null'] } },
      [[{ a: 1 }, null], []],
      'JSON[]',
      ['[{"a":1}, NULL]', '[]'],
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
              part:
                field.type === 'array'
                  ? { ...field, type: ['array', 'null'] }
                  : field.type === 'object'
                    ? { ...field, type: ['object', 'null'] }
                    : { ...field, type: [field.type, 'null'] },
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

const nanoseconds = {
  type: 'string',
  format: 'date-time',
  precision: 9,
} as const;

// The type of a field, a value, and one with a time that is out of reach.
void test.each(
  [
    [
      nanoseconds,
      '2026-12-22T00:00:00.000000001Z',
      '1677-09-21T00:12:43.145224191Z',
    ],
    [
      nanoseconds,
      '2026-12-22T00:00:00.000000001Z',
      '2262-04-11T23:47:16.854775808Z',
    ],
    [
      { type: 'array', items: nanoseconds },
      ['2026-12-22T00:00:00.000000001Z'],
      ['2026-12-22T00:00:00.000000001Z', '2262-04-11T23:47:16.854775808Z'],
    ],
    [
      { type: 'object', properties: { at: nanoseconds }, required: ['at'] },
      { at: '2026-12-22T00:00:00.000000001Z' },
      { at: '2262-04-11T23:47:16.854775808Z' },
    ],
  ] as const satisfies readonly (readonly [FieldSchema, unknown, unknown])[],
  ([field, now, at]) =>
    test(`${JSON.stringify(at)}, whose time nanoseconds in 64 bits cannot reach, fails the copy and changes no file`, async () => {
      await using scratch = await new TemporaryFiles().directory(
        'elt-parquet-',
      );
      const lake = new Lake(scratch.path);
      const properties: Properties = { ...id, at: field };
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

test('an optional field that a record leaves out reads as null', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  const properties: Properties = { ...id, note: { type: 'string' } };

  await lake
    .pipeline(
      new Products(properties, [{ id: 1 }], undefined, { required: ['id'] }),
    )
    .run();

  assert.deepEqual(await lake.query('SELECT id, note FROM products'), [
    { id: '1', note: null },
  ]);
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
    [
      'name',
      { name: { type: 'string' } },
      {},
      'Record is missing field "name"',
    ],
    [
      'sku',
      { lines },
      { lines: [{}] },
      'Field "lines" requires struct(sku int64)[] (not null)',
    ],
    [
      'city',
      {
        address: {
          type: 'object',
          properties: { city: { type: ['string', 'null'] } },
          required: ['city'],
        },
      },
      { address: {} },
      'Field "address" requires struct(city text?) (not null)',
    ],
  ] as const satisfies readonly (readonly [
    string,
    Properties,
    object,
    string,
  ])[],
  ([field, properties, record, refusal]) =>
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

      assert.ok(String(errors).includes(refusal), String(errors));
      assert.deepEqual(await lake.query('SELECT * FROM products'), [
        { id: '1' },
      ]);
    }),
);

const address: FieldSchema = {
  type: 'object',
  properties: {
    geo: {
      type: ['object', 'null'],
      properties: { at: { type: 'array', items: { type: 'number' } } },
      required: ['at'],
    },
  },
  required: ['geo'],
};

// A value that each kind of field refuses, and what the error says that the
// field requires.
void test.each(
  [
    [{ type: 'string' }, 5, 'text'],
    [{ type: 'integer' }, 1.5, 'an integer of 64 bits'],
    [
      { type: 'string', format: 'int64' },
      '9223372036854775808',
      'a canonical int64',
    ],
    [{ type: 'number' }, '1.5', 'a finite number'],
    [{ type: 'boolean' }, 'true', 'a boolean'],
    [{ type: 'string', format: 'date' }, '2026-02-30', 'a canonical date'],
    [
      { type: 'string', format: 'date-time' },
      '2026-12-22',
      'a canonical date-time',
    ],
    [
      { type: 'string', format: 'time-local', precision: 6 },
      '24:00:00.000000',
      'a canonical time-local',
    ],
    [
      { type: 'string', format: 'decimal', precision: 5, scale: 2 },
      '1.5',
      'a canonical decimal(5,2)',
    ],
    [{ type: 'string', format: 'decimal' }, '01.5', 'a canonical decimal'],
    [{ type: 'string', contentEncoding: 'base64' }, 'AP9', 'canonical base64'],
    [{ type: 'array', items: { type: 'string' } }, 'a', 'text[]'],
    [{ type: 'array', items: { type: 'string' } }, ['a', 5], 'text[]'],
    [{ type: 'array', items: { type: 'integer' } }, [5n], 'integer[]'],
    [lines, [{ sku: '1' }, 5], 'struct(sku int64)[]'],
    [lines, [{ sku: '1' }, { sku: 'two' }], 'struct(sku int64)[]'],
    [lines, [{ sku: '1' }, null], 'struct(sku int64)[]'],
    [lines, [{ sku: '1' }, { sku: '2', price: 5 }], 'struct(sku int64)[]'],
    [address, 'Amman', 'struct(geo struct(at real[])?)'],
    [address, { geo: null, zip: '11118' }, 'struct(geo struct(at real[])?)'],
    [address, { geo: { at: [1], alt: 2 } }, 'struct(geo struct(at real[])?)'],
    [address, { geo: { at: [1, null] } }, 'struct(geo struct(at real[])?)'],
    [address, { geo: { at: [-0] } }, 'struct(geo struct(at real[])?)'],
    [{ type: 'object' }, ['a'], 'json'],
    [{ type: 'object' }, { at: new Date(0) }, 'json'],
    [{ type: 'object' }, { a: { b: undefined } }, 'json'],
  ] as const satisfies readonly (readonly [FieldSchema, unknown, string])[],
  ([field, value, required]) =>
    test(`${inspect(value, { breakLength: Infinity })} in a field of ${JSON.stringify(field)} fails the copy, which says that the field requires ${required}, and keeps the old table`, async () => {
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

      assert.ok(
        String(errors).includes(
          `Field "value" requires ${required} (not null)`,
        ),
        String(errors),
      );
      assert.deepEqual(await lake.query('SELECT * FROM products'), [
        { id: '1' },
      ]);
    }),
);

test('one copy loads every nested field, and a reader takes each part of them with plain SQL', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  const properties: Properties = {
    ...id,
    address: {
      type: 'object',
      properties: {
        city: { type: 'string' },
        phones: { type: 'array', items: { type: 'string', format: 'int64' } },
        since: { type: 'string', format: 'date-time', precision: 9 },
      },
      required: ['city', 'phones', 'since'],
    },
    grid: {
      type: 'array',
      items: { type: 'array', items: { type: ['integer', 'null'] } },
    },
    variants: {
      type: 'array',
      items: {
        type: 'object',
        properties: {
          gtin: { type: 'string' },
          prices: {
            type: 'array',
            items: {
              type: 'string',
              format: 'decimal',
              precision: 38,
              scale: 2,
            },
          },
        },
        required: ['gtin', 'prices'],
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
    photos: {
      type: 'array',
      items: { type: 'string', contentEncoding: 'base64' },
    },
  };

  await lake
    .pipeline(
      new Products(properties, [
        {
          id: 1,
          address: {
            city: 'Amman',
            phones: ['9223372036854775807'],
            since: '2026-12-22T10:11:12.123456789Z',
          },
          grid: [[1, null], []],
          variants: [
            { gtin: 'a', prices: [] },
            {
              gtin: 'b',
              prices: ['1.50', '123456789012345678901234567890123456.78'],
            },
          ],
          attributes: [
            { key: 'width', value: 2 },
            { key: 'height', value: 3 },
          ],
          extra: { owner: { name: 'Sara' } },
          photos: ['AP9h'],
        },
      ]),
    )
    .run();

  assert.deepEqual(
    await lake.query(`
      SELECT
        address.city AS city,
        address.phones[1] AS phone,
        grid[1] AS numbers,
        len(grid[2]) AS none,
        [variant.gtin FOR variant IN variants] AS gtins,
        variants[2].prices[2] AS price,
        map_from_entries(attributes)['height'] AS height,
        extra ->> '$.owner.name' AS owner,
        address.since::VARCHAR AS since,
        to_base64(photos[1]) AS photo
      FROM products`),
    [
      {
        city: 'Amman',
        phone: '9223372036854775807',
        numbers: ['1', null],
        none: '0',
        gtins: ['a', 'b'],
        price: '123456789012345678901234567890123456.78',
        height: '3',
        owner: 'Sara',
        since: '2026-12-22 10:11:12.123456789+00',
        photo: 'AP9h',
      },
    ],
  );
  assert.deepEqual(
    await lake.query(
      'SELECT attribute.key, attribute.value FROM (SELECT unnest(attributes) AS attribute FROM products)',
    ),
    [
      { key: 'width', value: '2' },
      { key: 'height', value: '3' },
    ],
  );
});

test('an open object keeps every key at every depth, also __proto__, and two that differ only in the order of their keys are the same text', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  const texts = [
    '{"b":[{"__proto__":{"z":1,"__proto__":2}}],"__proto__":3,"10":4,"9":5}',
    '{"9":5,"10":4,"__proto__":3,"b":[{"__proto__":{"__proto__":2,"z":1}}]}',
  ];

  await lake
    .pipeline(
      new Products(
        { ...id, extra: { type: 'object' } },
        texts.map((text, id) => {
          const extra: unknown = JSON.parse(text);
          return { id, extra };
        }),
      ),
    )
    .run();

  assert.deepEqual(
    await lake.query(
      'SELECT id, extra::VARCHAR AS extra FROM products ORDER BY id',
    ),
    ['0', '1'].map((id) => ({
      id,
      extra:
        '{"9":5,"10":4,"__proto__":3,"b":[{"__proto__":{"__proto__":2,"z":1}}]}',
    })),
  );
});

test('an open object of 1,000 levels reads back', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  const text = `${'{"a":'.repeat(999)}{}${'}'.repeat(999)}`;
  const extra: unknown = JSON.parse(text);

  await lake
    .pipeline(
      new Products({ ...id, extra: { type: 'object' } }, [{ id: 1, extra }]),
    )
    .run();

  assert.deepEqual(
    await lake.query('SELECT extra::VARCHAR AS extra FROM products'),
    [{ extra: text }],
  );
});

// The type of a field, the value of it that holds an object, and that object in
// SQL.
void test.each(
  [
    [{ type: 'object' }, (extra: object) => extra, 'extra'],
    [
      { type: 'array', items: { type: 'object' } },
      (extra: object) => [extra],
      'extra[1]',
    ],
  ] as const satisfies readonly (readonly [
    FieldSchema,
    (extra: object) => unknown,
    string,
  ])[],
  ([field, holding, held]) =>
    test(`a large open object in a field of ${JSON.stringify(field)} stays out of the footer, which every reader loads first`, async () => {
      await using scratch = await new TemporaryFiles().directory(
        'elt-parquet-',
      );
      const lake = new Lake(scratch.path);
      const note = 'x'.repeat(100_000);

      await lake
        .pipeline(
          new Products({ ...id, extra: field }, [
            { id: 1, extra: holding({ note }) },
          ]),
        )
        .run();

      // The file ends with the size of the footer in 4 bytes, and PAR1.
      const file = await readFile(
        join(scratch.path, 'products', 'data.parquet'),
      );
      const footer = file.readUInt32LE(file.length - 8);
      assert.ok(footer < 10_000, `the footer is ${footer} bytes`);
      assert.deepEqual(
        await lake.query(`SELECT ${held} ->> '$.note' AS note FROM products`),
        [{ note }],
      );
    }),
);

test('the keys of open objects count towards the size that ends a row group, so they do not fill the memory', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-parquet-');
  const lake = new Lake(scratch.path);
  const key = 'k'.repeat(1024 * 1024);

  await lake
    .pipeline(
      new Products(
        { ...id, extra: { type: 'object' } },
        Array.from({ length: 40 }, (_, id) => ({ id, extra: { [key]: id } })),
      ),
    )
    .run();

  assert.deepEqual(
    await lake.query(
      `SELECT num_rows, num_row_groups FROM parquet_file_metadata('${scratch.path}/products/*.parquet')`,
    ),
    [{ num_rows: '40', num_row_groups: '2' }],
  );
});

// How deep DuckDB reads lists and objects around a value of a type.
void test.each(
  [
    [
      'lists',
      249,
      { type: 'string' },
      'a',
      (items: FieldSchema): FieldSchema => ({ type: 'array', items }),
      (item: unknown) => [item],
    ],
    // One element of the file more than the case before, and the last that
    // DuckDB reads.
    [
      'lists around an object',
      249,
      {
        type: 'object',
        properties: { a: { type: 'string' } },
        required: ['a'],
      },
      { a: 'a' },
      (items: FieldSchema): FieldSchema => ({ type: 'array', items }),
      (item: unknown) => [item],
    ],
    [
      'lists that may be null',
      127,
      { type: ['string', 'null'] },
      'a',
      (items: FieldSchema): FieldSchema => ({ type: ['array', 'null'], items }),
      (item: unknown) => [item],
    ],
    [
      'objects that may be null',
      254,
      { type: ['string', 'null'] },
      'a',
      (a: FieldSchema): FieldSchema => ({
        type: ['object', 'null'],
        properties: { a },
        required: ['a'],
      }),
      (a: unknown) => ({ a }),
    ],
  ] as const satisfies readonly (readonly [
    string,
    number,
    FieldSchema,
    unknown,
    (field: FieldSchema) => FieldSchema,
    (value: unknown) => unknown,
  ])[],
  ([nested, deepest, innermost, part, field, value]) =>
    test(`${deepest} levels of ${nested} read back in DuckDB, and one more is refused by the name of the field before the source is read`, async () => {
      await using scratch = await new TemporaryFiles().directory(
        'elt-parquet-',
      );
      const lake = new Lake(scratch.path);
      let deep: FieldSchema = innermost;
      let whole: unknown = part;
      for (let level = 0; level < deepest; level += 1) {
        deep = field(deep);
        whole = value(whole);
      }
      const deeper = new Products({ ...id, deep: field(deep) }, []);

      await lake
        .pipeline(new Products({ ...id, deep }, [{ id: 1, deep: whole }]))
        .run();

      assert.deepEqual(await lake.query('SELECT deep FROM products'), [
        { deep: whole },
      ]);
      await assert.rejects(async () => lake.pipeline(deeper).run(), {
        name: 'TypeError',
        message:
          'Field "deep" nests lists and objects deeper than DuckDB reads',
      });
      assert.equal(deeper.reads, 0);
    }),
);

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
      async upstream() { return { kind: 'live' }; }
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

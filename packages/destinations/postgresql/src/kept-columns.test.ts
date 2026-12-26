import assert from 'node:assert/strict';

import { SemaphoreSlim } from '@zukhruf/async';
import { test } from '@zukhruf/parameterized-test';
import { Postgres } from '@zukhruf/testing/postgres';
import postgres from 'postgres';

import {
  Catalog,
  Connection,
  Copy,
  type CopyConfiguration,
  Pipeline,
  PipelineError,
  type Properties,
  Source,
  StoredRowsRefusedError,
  Stream,
  type Upstream,
} from '@eltjs/elt';

import {
  PostgresDestination,
  PostgresSyncHistory,
  type PostgresTable,
} from './index.ts';
import { warehouseDatabases } from './testing/warehouse-databases.ts';

const databases = warehouseDatabases(
  new Postgres({ environment: process.env }),
);

const client = (url: string, clients: AsyncDisposableStack) =>
  clients.adopt(postgres(url, { max: 1, onnotice: () => {} }), (sql) =>
    sql.end(),
  );

// One run of the copy.
type Run = {
  // The number of the run, which its checkpoint holds.
  readonly run?: number;
  // Gets the state that the run reads from: null for a read from the start.
  readonly states?: unknown[];
  // When the source fails, if it does.
  readonly fails?: 'before its records' | 'after its checkpoint';
  // Whether the source starts the stream over before its records.
  readonly resets?: boolean;
  readonly destinationSyncMode?: 'append_dedup' | 'append' | 'overwrite';
  // The table that the host declares, if it declares its columns.
  readonly table?: (destination: PostgresDestination) => PostgresTable;
};

// Gives its records as they are, then a checkpoint of its own run when the
// copy reads incrementally.
class Records extends Source {
  readonly identity = 'items';
  protected readonly catalog: Catalog;
  readonly #records: readonly object[];
  readonly #run: Run;

  constructor(stream: Stream, records: readonly object[], run: Run) {
    super();
    this.catalog = new Catalog([stream]);
    this.#records = records;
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
    { stream: { name: stream }, syncMode }: CopyConfiguration,
    state: unknown,
  ) {
    const { run = 1, states, fails, resets = false } = this.#run;
    states?.push(state);
    if (fails === 'before its records')
      throw new Error('the upstream went away');
    if (resets) yield { type: 'RESET' as const, stream };
    for (const data of this.#records) yield { stream, data };
    if (syncMode === 'incremental')
      yield { type: 'STATE' as const, stream, state: { run } };
    if (fails === 'after its checkpoint')
      throw new Error('the upstream went away');
  }
}

// Items keyed by id, with the fields that a run declares, which a listed run
// declares lists every row. No cursor guards a stored row, so only the row
// hash tells whether a record changes it.
const items = (properties: Properties, listed = false) =>
  new Stream({
    name: 'items',
    jsonSchema: {
      type: 'object',
      description: 'An item.',
      properties: {
        id: { type: 'string', description: 'Item id.' },
        ...properties,
      },
      required: ['id'],
    },
    primaryKey: ['id'],
    supportedSyncModes: ['full_refresh', 'incremental'],
    sourceDefinedCursor: true,
    emitsDeletes: true,
    ...(listed && { listsEveryRow: true }),
  });

const note = { type: 'string', description: 'A note.' } as const;
const list = (type: 'integer' | 'string') =>
  ({ type: 'array', description: 'A list.', items: { type } }) as const;
const count = { type: 'integer', description: 'A count.' } as const;
const size = { type: 'integer', description: 'Its size.' } as const;

// The pipeline of one copy of the items into url.
function pipeline(
  url: string,
  stream: Stream,
  records: readonly object[],
  run: Run = {},
) {
  const destination = new PostgresDestination({ url });
  const { destinationSyncMode = 'append_dedup', table } = run;
  return new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url }),
    connections: [
      new Connection({
        name: 'items',
        source: new Records(stream, records, run),
        destination,
        steps: [
          new Copy(stream, table?.(destination) ?? destination.table('items'), {
            id: 'items',
            syncMode:
              destinationSyncMode === 'append_dedup'
                ? 'incremental'
                : 'full_refresh',
            destinationSyncMode,
          }),
        ],
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
}

// The first error of a run that must fail.
async function failure(running: Promise<unknown>): Promise<unknown> {
  const error = await running.then(
    () => assert.fail('the run succeeded'),
    (error: unknown) => error,
  );
  assert.ok(error instanceof PipelineError, String(error));
  return error.errors[0];
}

// What the columns hold in each row of the reader view, or of the raw table.
const shown = async (sql: postgres.Sql, columns: string) => [
  ...(await sql.unsafe(`SELECT ${columns} FROM marts.items ORDER BY id`)),
];
const stored = async (sql: postgres.Sql, columns: string) => [
  ...(await sql.unsafe(
    `SELECT ${columns} FROM _warehouse.raw_items ORDER BY id`,
  )),
];

// The columns of a relation, in its order.
const relationColumns = async (sql: postgres.Sql, relation: string) =>
  (
    await sql<{ name: string }[]>`
      SELECT attname AS name FROM pg_attribute
      WHERE attrelid = to_regclass(${relation}) AND attnum > 0 AND NOT attisdropped
      ORDER BY attnum`
  ).map(({ name }) => name);

// The type of a column of the raw table.
const storedType = async (sql: postgres.Sql, column: string) =>
  (
    await sql<{ type: string }[]>`
      SELECT format_type(atttypid, atttypmod) AS type FROM pg_attribute
      WHERE attrelid = '_warehouse.raw_items'::regclass AND attname = ${column}`
  )[0]?.type;

// The database as of a position that the test can read, or as of the newest
// one.
async function readable(destination: PostgresDestination, position?: string) {
  const reading = await destination.reading(position);
  if ('expired' in reading) assert.fail(reading.expired);
  return reading;
}

async function newest(destination: PostgresDestination): Promise<string> {
  await using reading = await readable(destination);
  return reading.position;
}

// What the columns hold in each row of the reader view as of the position.
async function shownAt(
  destination: PostgresDestination,
  position: string,
  columns: string,
) {
  await using reading = await readable(destination, position);
  return [
    ...(await reading.sql.unsafe(
      `SELECT ${columns} FROM marts.items ORDER BY id`,
    )),
  ];
}

test('Postgres: a column that leaves the primary key takes a null once its NOT NULL is lifted, and the lift is no error on a column that is nullable already', async (t) => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = client(database.connectionString, clients);
  await sql`CREATE TABLE public.p (id bigint PRIMARY KEY, a text)`;
  const required = async () =>
    (
      await sql<{ required: boolean }[]>`
        SELECT attnotnull AS required FROM pg_attribute
        WHERE attrelid = 'public.p'::regclass AND attname = 'id'`
    )[0]?.required;
  await sql`ALTER TABLE public.p DROP CONSTRAINT p_pkey`;
  const [{ version } = { version: '' }] = await sql<
    { version: string }[]
  >`SELECT current_setting('server_version') AS version`;
  t.diagnostic(
    `Postgres ${version}: attnotnull after the key is dropped is ${String(await required())}`,
  );

  await sql`ALTER TABLE public.p ALTER COLUMN id DROP NOT NULL`;
  await sql`ALTER TABLE public.p ALTER COLUMN id DROP NOT NULL`;
  await sql`INSERT INTO public.p (a) VALUES ('x')`;

  assert.equal(await required(), false);
  assert.deepEqual(
    [...(await sql`SELECT id, a FROM public.p`)],
    [{ id: null, a: 'x' }],
  );
});

test('Postgres: an upsert that sets a column it does not insert to null clears the stored value, so a later upsert of the same hash leaves the null', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = client(database.connectionString, clients);
  await sql`CREATE TABLE public.p (id bigint PRIMARY KEY, a text, note text, h text)`;
  await sql`INSERT INTO public.p VALUES (1, 'x', 'old', 'h1')`;

  await sql`
    INSERT INTO public.p AS t (id, a, h) VALUES (1, 'y', 'h2')
    ON CONFLICT (id) DO UPDATE SET a = excluded.a, h = excluded.h, note = NULL
    WHERE excluded.h IS DISTINCT FROM t.h`;
  await sql`
    INSERT INTO public.p AS t (id, a, note, h) VALUES (1, 'y', NULL, 'h2')
    ON CONFLICT (id) DO UPDATE SET a = excluded.a, note = excluded.note, h = excluded.h
    WHERE excluded.h IS DISTINCT FROM t.h`;

  assert.deepEqual(
    [...(await sql`SELECT a, note, h FROM public.p`)],
    [{ a: 'y', note: null, h: 'h2' }],
  );
});

test('Postgres: a view is not replaced by one with fewer columns', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = client(database.connectionString, clients);
  await sql`CREATE TABLE public.p (id bigint, note text)`;
  await sql`CREATE VIEW public.v AS SELECT id, note FROM public.p`;

  await assert.rejects(
    async () => sql`CREATE OR REPLACE VIEW public.v AS SELECT id FROM public.p`,
    /cannot drop columns from view/,
  );
});

test('a position taken while a column is away reads, once the column is back, the stored value of a row that no run sent meanwhile, and NULL for one that a run sent', async () => {
  await using database = await databases.database();
  const url = database.connectionString;
  const destination = new PostgresDestination({ url });
  await pipeline(url, items({ note }), [
    { id: 'a', note: 'x' },
    { id: 'b', note: 'y' },
  ]).run();
  await pipeline(url, items({}), [{ id: 'a' }], { run: 2 }).run();
  const away = await newest(destination);

  await pipeline(
    url,
    items({ note }),
    [
      { id: 'a', note: 'new' },
      { id: 'b', note: 'new' },
    ],
    { run: 3 },
  ).run();

  assert.deepEqual(await shownAt(destination, away, 'id, note'), [
    { id: 'a', note: null },
    { id: 'b', note: 'y' },
  ]);
});

test('a column that a stream loses for one run, which fails before it reads, is back with its values in the next run, which sends no row again', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const states: unknown[] = [];
  await pipeline(url, items({ note }), [{ id: 'a', note: 'only here' }], {
    run: 1,
    states,
  }).run();
  const committed = await stored(sql, 'id, note, committed_in, _elt_row_hash');

  const failed = await failure(
    pipeline(url, items({}), [], {
      run: 2,
      states,
      fails: 'before its records',
    }).run(),
  );
  const away = await relationColumns(sql, 'marts.items');
  await pipeline(url, items({ note }), [], { run: 3, states }).run();

  assert.match(String(failed), /the upstream went away/);
  assert.deepEqual(away, ['id', 'loaded_at']);
  assert.deepEqual(await shown(sql, 'id, note'), [
    { id: 'a', note: 'only here' },
  ]);
  assert.deepEqual(
    await stored(sql, 'id, note, committed_in, _elt_row_hash'),
    committed,
    'a column that leaves and comes back makes no new version of a row',
  );
  assert.deepEqual(states, [null, { run: 1 }, { run: 1 }]);
});

test('a run without a column leaves it in the raw table alone, NULL in each row that the run sends again and in the history as it was, and the source sends its values when it is back', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const destination = new PostgresDestination({ url });
  await pipeline(url, items({ note }), [
    { id: 'a', note: 'x' },
    { id: 'b', note: 'y' },
  ]).run();
  const before = await newest(destination);

  await pipeline(url, items({}), [{ id: 'a' }], { run: 2 }).run();
  const away = await stored(sql, 'id, note');
  await pipeline(url, items({ note }), [{ id: 'a', note: 'z' }], {
    run: 3,
  }).run();

  assert.deepEqual(away, [
    { id: 'a', note: null },
    { id: 'b', note: 'y' },
  ]);
  assert.deepEqual(await shown(sql, 'id, note'), [
    { id: 'a', note: 'z' },
    { id: 'b', note: 'y' },
  ]);
  assert.deepEqual(await shownAt(destination, before, 'id, note'), [
    { id: 'a', note: 'x' },
    { id: 'b', note: 'y' },
  ]);
});

test('a column that comes back as null upstream is NULL in a row that changed while it was away', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  await pipeline(url, items({ size, note }), [
    { id: 'a', size: 1, note: 'old' },
  ]).run();
  await pipeline(url, items({ size }), [{ id: 'a', size: 2 }], {
    run: 2,
  }).run();

  await pipeline(url, items({ size, note }), [{ id: 'a', size: 2 }], {
    run: 3,
  }).run();

  assert.deepEqual(await shown(sql, 'id, size, note'), [
    { id: 'a', size: '2', note: null },
  ]);
});

test('an append copy whose stream loses a column and has it again keeps the values of the old rows, and the rows loaded meanwhile are NULL', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const append = { destinationSyncMode: 'append' } as const;
  await pipeline(url, items({ note }), [{ id: 'a', note: 'x' }], append).run();
  await pipeline(url, items({}), [{ id: 'b' }], append).run();

  await pipeline(url, items({ note }), [{ id: 'c', note: 'z' }], append).run();

  assert.deepEqual(await shown(sql, 'id, note'), [
    { id: 'a', note: 'x' },
    { id: 'b', note: null },
    { id: 'c', note: 'z' },
  ]);
});

test('a column that comes back as another type is empty in the stored rows, refuses none of them, and expires the position before it left', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const states: unknown[] = [];
  const destination = new PostgresDestination({ url });
  await pipeline(url, items({ note }), [{ id: 'a', note: 'no number' }], {
    run: 1,
    states,
  }).run();
  const before = await newest(destination);
  await pipeline(url, items({}), [], { run: 2, states }).run();

  await pipeline(url, items({ note: count }), [{ id: 'b', note: 2 }], {
    run: 3,
    states,
  }).run();

  assert.equal(await storedType(sql, 'note'), 'bigint');
  assert.deepEqual(await shown(sql, 'id, note'), [
    { id: 'a', note: null },
    { id: 'b', note: '2' },
  ]);
  const old = await destination.reading(before);
  assert.ok('expired' in old, `${before} reads`);
  assert.match(old.expired, /changed the type of a column/);
  assert.deepEqual(states, [null, { run: 1 }, { run: 2 }]);
});

test('a column whose type changes while the table has no reader view keeps its values, as a column that never left', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  await pipeline(url, items({ note }), [{ id: 'a', note: '7' }]).run();
  await sql`DROP VIEW marts.items`;

  await pipeline(url, items({ note: count }), [], { run: 2 }).run();

  assert.deepEqual(await shown(sql, 'id, note'), [{ id: 'a', note: '7' }]);
  assert.equal(await storedType(sql, 'note'), 'bigint');
});

void test.each(
  [
    {
      again: 'as the same list has its values',
      to: list('integer'),
      parts: [1],
      shape: [{ shape: 'integer[]' }],
    },
    {
      again: 'as a list of other items is empty and takes the new shape',
      to: list('string'),
      parts: null,
      shape: [{ shape: 'text[]' }],
    },
    {
      again: 'as text is empty and has no shape',
      to: note,
      parts: null,
      shape: [],
    },
  ],
  ({ again, to, parts, shape }) =>
    test(`a list that a stream loses keeps its shape while it is away, and one that comes back ${again}`, async () => {
      await using database = await databases.database();
      await using clients = new AsyncDisposableStack();
      const url = database.connectionString;
      const sql = client(url, clients);
      const recorded = async () => [
        ...(await sql`
          SELECT "shape" FROM _warehouse._elt_shapes
          WHERE "table" = 'raw_items' AND "column" = 'parts'`),
      ];
      await pipeline(url, items({ parts: list('integer') }), [
        { id: 'a', parts: [1] },
      ]).run();
      await pipeline(url, items({}), [], { run: 2 }).run();
      const away = await recorded();

      await pipeline(url, items({ parts: to }), [], { run: 3 }).run();

      assert.deepEqual(away, [{ shape: 'integer[]' }]);
      assert.deepEqual(await shown(sql, 'id, parts'), [{ id: 'a', parts }]);
      assert.deepEqual(await recorded(), shape);
    }),
);

test('a column that never left refuses a changed list over its stored values, in the run in which another column comes back', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  await pipeline(url, items({ parts: list('integer'), note }), [
    { id: 'a', parts: [1], note: 'x' },
  ]).run();
  await pipeline(url, items({ parts: list('integer') }), [], { run: 2 }).run();

  const refused = await failure(
    pipeline(url, items({ parts: list('string'), note }), [], {
      run: 3,
    }).run(),
  );

  assert.ok(refused instanceof StoredRowsRefusedError, String(refused));
  assert.match(refused.message, /column parts is integer\[\]/);
  assert.deepEqual(await stored(sql, 'id, parts, note'), [
    { id: 'a', parts: [1], note: 'x' },
  ]);
});

test('a primary key column that a host stops declaring takes a new row without a value, and the stored rows keep theirs', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const stream = items({
    code: { type: 'string', description: 'Code of the item.' },
  });
  await pipeline(url, stream, [{ id: 'a', code: 'k1' }], {
    table: (destination) =>
      destination.table('items', (c) => [
        c.text('id'),
        c.text('code').primaryKey(),
      ]),
  }).run();

  await pipeline(url, stream, [{ id: 'b', code: 'k2' }], {
    run: 2,
    table: (destination) => destination.table('items', (c) => [c.text('id')]),
  }).run();

  assert.deepEqual(await stored(sql, 'id, code'), [
    { id: 'a', code: 'k1' },
    { id: 'b', code: null },
  ]);
  assert.deepEqual(await relationColumns(sql, 'marts.items'), [
    'id',
    'loaded_at',
  ]);
});

test('a column that a stream lost stays with its values when another column changes its type later', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const measured = { type: 'number', description: 'Its size.' } as const;
  await pipeline(url, items({ size, note }), [
    { id: 'a', size: 1, note: 'x' },
  ]).run();
  await pipeline(url, items({ size }), [], { run: 2 }).run();

  await pipeline(url, items({ size: measured }), [], { run: 3 }).run();
  const away = await stored(sql, 'id, size, note');
  await pipeline(url, items({ size: measured, note }), [], { run: 4 }).run();

  assert.equal(await storedType(sql, 'size'), 'double precision');
  assert.deepEqual(away, [{ id: 'a', size: 1, note: 'x' }]);
  assert.deepEqual(await shown(sql, 'id, size, note'), away);
});

test('while a stream does not have a column, the reader view, the catalog and a read as of a position list exactly the columns of the stream', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const destination = new PostgresDestination({ url });
  await pipeline(url, items({ note }), [{ id: 'a', note: 'x' }]).run();
  await sql`CREATE VIEW marts.ids AS SELECT id FROM marts.items`;

  await pipeline(url, items({}), [{ id: 'b' }], { run: 2 }).run();

  const [row] = await shownAt(destination, await newest(destination), '*');
  assert.deepEqual(Object.keys(row ?? {}), ['id', 'loaded_at']);
  assert.deepEqual(await relationColumns(sql, 'marts.items'), [
    'id',
    'loaded_at',
  ]);
  assert.deepEqual(
    [
      ...(await sql`
        SELECT name FROM marts.catalog
        WHERE kind = 'column' AND name LIKE 'items.%' ORDER BY name`),
    ],
    [{ name: 'items.id' }, { name: 'items.loaded_at' }],
  );
  assert.deepEqual(
    [...(await sql`SELECT id FROM marts.ids ORDER BY id`)],
    [{ id: 'a' }, { id: 'b' }],
  );
});

test('an overwrite whose stream lost a column leaves the old table whole when it fails, and sheds the column when it succeeds', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const overwrite = { destinationSyncMode: 'overwrite' } as const;
  await pipeline(
    url,
    items({ note }),
    [{ id: 'a', note: 'x' }],
    overwrite,
  ).run();

  await failure(
    pipeline(url, items({}), [{ id: 'b' }], {
      ...overwrite,
      fails: 'after its checkpoint',
    }).run(),
  );
  const whole = await shown(sql, 'id, note');
  await pipeline(url, items({}), [{ id: 'b' }], overwrite).run();

  assert.deepEqual(whole, [{ id: 'a', note: 'x' }]);
  assert.deepEqual(await relationColumns(sql, '_warehouse.raw_items'), [
    'id',
    'loaded_at',
    'committed_in',
    '_elt_row_hash',
  ]);
  assert.deepEqual(await shown(sql, 'id'), [{ id: 'b' }]);
});

test('a row that the first commit of a run replaces while a column is away reads with its old value at the position before, once the column is back', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const destination = new PostgresDestination({ url });
  await pipeline(url, items({ size, note }), [
    { id: 'a', size: 1, note: 'x' },
  ]).run();
  await pipeline(url, items({ size }), [], { run: 2 }).run();
  const before = await newest(destination);

  // This pass finds a table that fits, so it changes no shape.
  await pipeline(url, items({ size }), [{ id: 'a', size: 2 }], {
    run: 3,
  }).run();
  await pipeline(url, items({ size, note }), [], { run: 4 }).run();

  assert.deepEqual(await shownAt(destination, before, 'id, size, note'), [
    { id: 'a', size: '1', note: 'x' },
  ]);
  assert.deepEqual(await shown(sql, 'id, size, note'), [
    { id: 'a', size: '2', note: null },
  ]);
});

test('a reload that a run left open starts over when the stream has lost a column since, and none of its rows remain', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const states: unknown[] = [];
  const named = { type: 'string', description: 'Its size.' } as const;
  await pipeline(
    url,
    items({ size: named }, true),
    [{ id: 'a', size: 'large' }],
    { run: 1, states },
  ).run();
  await failure(
    pipeline(
      url,
      items({ size, note }, true),
      [{ id: 'b', size: 2, note: 'x' }],
      { run: 2, states, fails: 'after its checkpoint' },
    ).run(),
  );

  await pipeline(url, items({ size }, true), [{ id: 'c', size: 3 }], {
    run: 3,
    states,
  }).run();

  assert.deepEqual(states, [null, null, null]);
  assert.deepEqual(await shown(sql, 'id, size'), [{ id: 'c', size: '3' }]);
  assert.deepEqual(await relationColumns(sql, '_warehouse.raw_items'), [
    'id',
    'size',
    'loaded_at',
    'committed_in',
    '_elt_row_hash',
  ]);
});

test('a stream that starts over while a column is away reloads its rows in place, and the history keeps their values of the column', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const destination = new PostgresDestination({ url });
  await pipeline(url, items({ note }), [
    { id: 'a', note: 'x' },
    { id: 'b', note: 'y' },
  ]).run();
  const before = await newest(destination);
  await pipeline(url, items({}), [], { run: 2 }).run();

  await pipeline(url, items({}), [{ id: 'a' }], {
    run: 3,
    resets: true,
  }).run();
  await pipeline(url, items({ note }), [], { run: 4 }).run();

  assert.deepEqual(await shown(sql, 'id, note'), [{ id: 'a', note: null }]);
  assert.deepEqual(await shownAt(destination, before, 'id, note'), [
    { id: 'a', note: 'x' },
    { id: 'b', note: 'y' },
  ]);
});

void test.each(
  [
    {
      relation: 'reads no table',
      view: () => 'SELECT 1 AS one',
      then: 'the stream keeps its columns',
      stream: items({ note }),
    },
    {
      relation: 'reads no table',
      view: () => 'SELECT 1 AS one',
      then: 'the stream loses a column',
      stream: items({}),
    },
    {
      relation: 'shows a column that the table does not have',
      view: (history: string) =>
        `SELECT id, 1 AS one FROM _warehouse.raw_items UNION ALL SELECT id, 1 FROM _warehouse.${history}`,
      then: 'the stream keeps its columns',
      stream: items({ note }),
    },
    {
      relation: 'reads another table too',
      view: (history: string) =>
        `SELECT id, note FROM _warehouse.raw_items UNION ALL SELECT id, note FROM _warehouse.${history} WHERE EXISTS (SELECT 1 FROM _warehouse._elt_commits)`,
      then: 'the stream keeps its columns',
      stream: items({ note }),
    },
  ],
  ({ relation, view, then, stream }) =>
    test(`an overwrite refuses a view of the name of its reader view that ${relation}, since no load made it, when ${then}, and leaves it as it was`, async () => {
      await using database = await databases.database();
      await using clients = new AsyncDisposableStack();
      const url = database.connectionString;
      const sql = client(url, clients);
      const overwrite = { destinationSyncMode: 'overwrite' } as const;
      await pipeline(
        url,
        items({ note }),
        [{ id: 'a', note: 'x' }],
        overwrite,
      ).run();
      const [{ history } = { history: '' }] = await sql<{ history: string }[]>`
        SELECT tablename AS history FROM pg_tables
        WHERE schemaname = '_warehouse' AND starts_with(tablename, '_elt_history_')`;
      await sql.unsafe(
        `DROP VIEW marts.items; CREATE VIEW marts.items AS ${view(history)}`,
      );
      const definition = async () => [
        ...(await sql`SELECT pg_get_viewdef('marts.items'::regclass) AS text`),
      ];
      const made = await definition();

      const refused = await failure(
        pipeline(url, stream, [{ id: 'b' }], overwrite).run(),
      );

      assert.match(
        String(refused),
        /"marts"\."items" is not a view of exactly "_warehouse"\."raw_items"/,
      );
      assert.deepEqual(await definition(), made);
    }),
);

test("a view of the reader view's name that a host made over the raw table is refused, and nothing is emptied", async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  await pipeline(url, items({ size, note }), [
    { id: 'a', size: 1, note: 'x' },
  ]).run();
  await sql`DROP VIEW marts.items`;
  await sql`CREATE VIEW marts.items AS SELECT id, size FROM _warehouse.raw_items`;

  // The view shows no note, whose type the run changes.
  const refused = await failure(
    pipeline(url, items({ size, note: count }), [], { run: 2 }).run(),
  );

  assert.match(
    String(refused),
    /"marts"\."items" is not a view of exactly "_warehouse"\."raw_items"/,
  );
  assert.deepEqual(await stored(sql, 'id, size, note'), [
    { id: 'a', size: '1', note: 'x' },
  ]);
  assert.deepEqual(await relationColumns(sql, 'marts.items'), ['id', 'size']);
});

test('a column that a host adds to the raw table stays, and a row that a load rewrites holds NULL there', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  await pipeline(url, items({ note }), [
    { id: 'a', note: 'x' },
    { id: 'b', note: 'y' },
  ]).run();
  await sql`ALTER TABLE _warehouse.raw_items ADD COLUMN mine text`;
  await sql`UPDATE _warehouse.raw_items SET mine = 'of ' || id`;

  await pipeline(url, items({ note }), [{ id: 'a', note: 'z' }], {
    run: 2,
  }).run();

  assert.deepEqual(await stored(sql, 'id, note, mine'), [
    { id: 'a', note: 'z', mine: null },
    { id: 'b', note: 'y', mine: 'of b' },
  ]);
  assert.deepEqual(await relationColumns(sql, 'marts.items'), [
    'id',
    'note',
    'loaded_at',
  ]);
});

test('a column of the raw table whose value the engine computes is not a kept column, and no load writes to it', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  await pipeline(url, items({ size, note }), [
    { id: 'a', size: 1, note: 'x' },
  ]).run();
  await sql`
    ALTER TABLE _warehouse.raw_items
      ADD COLUMN up text GENERATED ALWAYS AS (upper(note)) STORED,
      ADD COLUMN line bigint GENERATED ALWAYS AS IDENTITY`;

  // The run loses size, so it changes the table before it loads the rows.
  await pipeline(
    url,
    items({ note }),
    [
      { id: 'a', note: 'z' },
      { id: 'b', note: 'y' },
    ],
    { run: 2 },
  ).run();

  assert.deepEqual(
    await stored(sql, 'id, size, note, up, line = 1 AS "first"'),
    [
      { id: 'a', size: null, note: 'z', up: 'Z', first: true },
      { id: 'b', size: null, note: 'y', up: 'Y', first: false },
    ],
  );
});

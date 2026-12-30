import assert from 'node:assert/strict';
import { test } from 'node:test';
import { setImmediate } from 'node:timers/promises';

import { SemaphoreSlim, untilAborted } from '@zukhruf/async';
import { waitFor } from '@zukhruf/testing/async';
import { Postgres } from '@zukhruf/testing/postgres';
import postgres from 'postgres';

import {
  Catalog,
  Connection,
  Copy,
  type CopyConfiguration,
  type DerivedDataset,
  DerivedDatasetError,
  Pipeline,
  PipelineError,
  Source,
  Stream,
  type Upstream,
} from '@eltjs/elt';

import {
  PostgresDestination,
  PostgresSyncHistory,
  type PostgresTable,
  View,
} from './index.ts';
import { warehouseDatabases } from './testing/warehouse-databases.ts';

const databases = warehouseDatabases(
  new Postgres({ environment: process.env }),
);

// Records with ids, loaded into _warehouse.raw_records and read through
// marts.records; it fails every read while failing is set.
class Records extends Source {
  readonly identity: string = 'records';
  failing = false;
  ids: readonly string[];
  readonly records = new Stream({
    name: 'records',
    jsonSchema: {
      type: 'object',
      description: 'A record.',
      properties: { id: { type: 'string', description: 'Record id.' } },
      required: ['id'],
    },
    primaryKey: ['id'],
    supportedSyncModes: ['full_refresh'],
  });
  protected readonly catalog = new Catalog([this.records]);

  constructor(ids: readonly string[]) {
    super();
    this.ids = ids;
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

  protected override async *extract(configuration: CopyConfiguration) {
    if (this.failing) throw new Error('the store is gone');
    for (const id of this.ids)
      yield { stream: configuration.stream.name, data: { id } };
  }
}

// The pipeline of one copy of the records, and the derived datasets that
// derive gives over its destination.
function recordsPipeline(
  url: string,
  source: Records,
  derive: (marts: PostgresDestination) => DerivedDataset<PostgresTable>[],
) {
  const destination = new PostgresDestination({ url });
  return new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url }),
    connections: [
      new Connection({
        name: 'records',
        source,
        destination,
        steps: [new Copy(source.records, destination.table('records'))],
      }),
    ],
    derived: derive(destination),
    admission: new SemaphoreSlim(1),
  });
}

const count = (into: PostgresDestination, sql: string) =>
  new View({
    into,
    name: 'record_count',
    description: 'How many records loaded.',
    columns: { n: 'Number of records.' },
    sql,
  });

const client = (url: string, clients: AsyncDisposableStack) =>
  clients.adopt(postgres(url, { max: 1, onnotice: () => {} }), (sql) =>
    sql.end(),
  );

const views = async (sql: postgres.Sql) =>
  (
    await sql<{ name: string }[]>`
      SELECT table_name AS name FROM information_schema.views
      WHERE table_schema = 'marts' ORDER BY table_name`
  ).map(({ name }) => name);

test('a view a pipeline declares appears once the tables it reads have loaded, with its columns in the catalog, and a run that changes nothing leaves it as it was', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const pipeline = recordsPipeline(url, new Records(['r1', 'r2']), (marts) => [
    count(marts, 'SELECT count(*)::int AS n FROM records'),
  ]);

  await pipeline.run();
  const [made] = await sql`SELECT 'marts.record_count'::regclass::oid AS oid`;
  await pipeline.run();

  assert.deepEqual(
    {
      rows: [...(await sql`SELECT n FROM marts.record_count`)],
      catalog: [
        ...(await sql`
          SELECT kind, name, description FROM marts.catalog
          WHERE name LIKE 'record_count%' ORDER BY name`),
      ],
      same: [...(await sql`SELECT 'marts.record_count'::regclass::oid AS oid`)],
    },
    {
      rows: [{ n: 2 }],
      catalog: [
        {
          kind: 'view',
          name: 'record_count',
          description: 'How many records loaded.',
        },
        {
          kind: 'column',
          name: 'record_count.n',
          description: 'Number of records.',
        },
      ],
      same: [made],
    },
  );
});

test('a view that reads a table no copy of the pipeline makes fails the run with the error of Postgres, after the copies loaded', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const pipeline = recordsPipeline(url, new Records(['r1']), (marts) => [
    count(marts, 'SELECT count(*)::int AS n FROM recordz'),
  ]);

  const error = await pipeline.run().then(
    () => assert.fail('the run reported nothing'),
    (error: unknown) => error,
  );

  assert.ok(!(error instanceof PipelineError), String(error));
  assert.ok(Error.isError(error));
  assert.match(error.message, /relation "recordz" does not exist/);
  assert.deepEqual(
    {
      loaded: [...(await sql`SELECT id FROM marts.records`)],
      views: (await views(sql)).includes('record_count'),
    },
    { loaded: [{ id: 'r1' }], views: false },
  );
});

test('a view whose input has not loaded yet stays absent, and appears with the run that loads it', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const source = new Records(['r1']);
  const pipeline = recordsPipeline(url, source, (marts) => [
    count(marts, 'SELECT count(*)::int AS n FROM _warehouse.raw_records'),
  ]);
  source.failing = true;

  const failed = await pipeline.run().then(
    () => assert.fail('the copy reported no failure'),
    (error: unknown) => error,
  );
  const before = await views(sql);
  source.failing = false;
  await pipeline.run();

  assert.ok(failed instanceof PipelineError, String(failed));
  assert.deepEqual(
    {
      before: before.includes('record_count'),
      rows: [...(await sql`SELECT n FROM marts.record_count`)],
    },
    { before: false, rows: [{ n: 1 }] },
  );
});

test('marts.derived_status says that a view waits while its input has not loaded, that it is current once it appears, and that it failed, with the error of Postgres, when its SQL does not compile', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const source = new Records(['r1']);
  const status = async () => [
    ...(await sql`
      SELECT dataset, kind, state, error IS NOT NULL AS failing
      FROM marts.derived_status ORDER BY dataset`),
  ];
  const counting = (query: string) =>
    recordsPipeline(url, source, (marts) => [count(marts, query)]);
  source.failing = true;
  await assert.rejects(
    counting('SELECT count(*)::int AS n FROM _warehouse.raw_records').run(),
    PipelineError,
  );
  const waiting = await status();
  source.failing = false;
  await counting('SELECT count(*)::int AS n FROM _warehouse.raw_records').run();
  const current = await status();

  await assert.rejects(
    counting('SELECT count(*)::int AS n FROM recordz').run(),
    DerivedDatasetError,
  );

  assert.deepEqual(
    { waiting, current, failed: await status() },
    {
      waiting: [
        {
          dataset: 'marts.record_count',
          kind: 'view',
          state: 'waiting',
          failing: false,
        },
      ],
      current: [
        {
          dataset: 'marts.record_count',
          kind: 'view',
          state: 'current',
          failing: false,
        },
      ],
      failed: [
        {
          dataset: 'marts.record_count',
          kind: 'view',
          state: 'failed',
          failing: true,
        },
      ],
    },
  );
});

test('a run rejects with the error of a view whose SQL names a column that is not there, not of the status, when marts.derived_status cannot record it, and a warning says why it could not', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  await sql.unsafe(`
    CREATE FUNCTION public.refuse() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'the status is refused'; END $$;
    CREATE TRIGGER refuse BEFORE INSERT ON _warehouse.derived_status FOR EACH ROW WHEN (NEW.state = 'failed') EXECUTE FUNCTION public.refuse()`);
  const pipeline = recordsPipeline(url, new Records(['r1']), (marts) => [
    count(marts, 'SELECT typo AS n FROM records'),
  ]);

  const refused = new Set<string | undefined>();
  const warned = (warning: Error & { code?: string; detail?: string }) => {
    if (warning.code === 'ELT_UNRECORDED_REFRESH') refused.add(warning.detail);
  };
  process.on('warning', warned);

  try {
    await assert.rejects(pipeline.run(), {
      name: DerivedDatasetError.name,
      message:
        'Derived dataset record_count failed: column "typo" does not exist',
    });
    // Node emits a warning on the tick after it.
    await setImmediate();
  } finally {
    process.off('warning', warned);
  }

  assert.deepEqual([...refused], ['the status is refused']);
});

test('a view that reads a view still waiting for its copy waits too, and both appear with the run that loads the copy', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const source = new Records(['r1', 'r2']);
  const pipeline = recordsPipeline(url, source, (marts) => [
    count(marts, 'SELECT count(*)::int AS n FROM records'),
    new View({
      into: marts,
      name: 'record_load',
      description: 'Whether more than one record loaded.',
      columns: { many: 'Whether more than one record loaded.' },
      sql: 'SELECT n > 1 AS many FROM record_count',
    }),
  ]);
  source.failing = true;

  const failed = await pipeline.run().then(
    () => assert.fail('the copy reported no failure'),
    (error: unknown) => error,
  );
  const before = await views(sql);
  source.failing = false;
  await pipeline.run();

  assert.ok(failed instanceof PipelineError, String(failed));
  assert.deepEqual(
    {
      before: before.filter((name) => name.startsWith('record_')),
      rows: [...(await sql`SELECT many FROM marts.record_load`)],
    },
    { before: [], rows: [{ many: true }] },
  );
});

// The records of a second store, which a second connection loads.
class Inputs extends Records {
  override readonly identity = 'inputs';
}

// A pipeline whose connection records loads _warehouse.raw_records, read through
// marts.records, whose connection inputs loads _warehouse.raw_dataset_inputs, read
// through marts.dataset_inputs, and whose views in marts are candidates and
// judgment_inputs, which reads candidates.
function judgedPipeline(
  url: string,
  sources: { records: Records; inputs: Inputs },
  candidates: { sql: string; columns: Readonly<Record<string, string>> },
  judged: { sql: string; columns: Readonly<Record<string, string>> },
) {
  const marts = new PostgresDestination({ url });
  return new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url }),
    connections: [
      new Connection({
        name: 'records',
        source: sources.records,
        destination: marts,
        steps: [new Copy(sources.records.records, marts.table('records'))],
      }),
      new Connection({
        name: 'inputs',
        source: sources.inputs,
        destination: marts,
        steps: [
          new Copy(sources.inputs.records, marts.table('dataset_inputs')),
        ],
      }),
    ],
    derived: [
      new View({
        into: marts,
        name: 'candidates',
        description: 'The records to judge.',
        ...candidates,
      }),
      new View({
        into: marts,
        name: 'judgment_inputs',
        description: 'What each judgment reads.',
        ...judged,
      }),
    ],
    admission: new SemaphoreSlim(2),
  });
}

test('a view redeclared over a table its copy has not loaded yet leaves no view of its earlier declaration, so a view that reads it waits too, not fails', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const sources = { records: new Records(['r1']), inputs: new Inputs(['r1']) };
  sources.inputs.failing = true;
  await assert.rejects(
    judgedPipeline(
      url,
      sources,
      { sql: 'SELECT id FROM records', columns: { id: 'Record id.' } },
      { sql: 'SELECT id FROM candidates', columns: { id: 'Record id.' } },
    ).run(),
    PipelineError,
  );
  const ownViews = (names: readonly string[]) =>
    names.filter((name) => name === 'candidates' || name === 'judgment_inputs');
  const before = ownViews(await views(sql));

  const error = await judgedPipeline(
    url,
    sources,
    {
      sql: 'SELECT r.id, d.id AS input FROM records r JOIN dataset_inputs d USING (id)',
      columns: { id: 'Record id.', input: 'Its input.' },
    },
    { sql: 'SELECT input FROM candidates', columns: { input: 'Its input.' } },
  )
    .run()
    .then(
      () => assert.fail('the run reported no failure'),
      (error: unknown) => error,
    );

  assert.ok(error instanceof PipelineError, String(error));
  assert.deepEqual(
    {
      before,
      error: error.errors.map(({ message }: Error) => message),
      after: ownViews(await views(sql)),
      status: [
        ...(await sql`
          SELECT dataset, state FROM marts.derived_status ORDER BY dataset`),
      ],
    },
    {
      before: ['candidates', 'judgment_inputs'],
      error: ['the store is gone'],
      after: [],
      status: [
        { dataset: 'marts.candidates', state: 'waiting' },
        { dataset: 'marts.judgment_inputs', state: 'waiting' },
      ],
    },
  );
});

test('a view that reads a view declared after it is published by the refresh after the passes, once the later view is there', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const pipeline = recordsPipeline(url, new Records(['r1', 'r2']), (marts) => [
    new View({
      into: marts,
      name: 'record_load',
      description: 'Whether more than one record loaded.',
      columns: { many: 'Whether more than one record loaded.' },
      sql: 'SELECT n > 1 AS many FROM record_count',
    }),
    count(marts, 'SELECT count(*)::int AS n FROM records'),
  ]);

  // The refresh that the commit of the copy asks for fails record_load,
  // since record_count is not there yet; the refresh after the pass tries it
  // again once record_count is there.
  await pipeline.run();

  assert.deepEqual(
    [...(await sql`SELECT many FROM marts.record_load`)],
    [{ many: true }],
  );
});

test('a changed declaration replaces the view, and a view that someone made over it reads the new one and keeps its comment', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const source = new Records(['r1', 'r2']);
  await recordsPipeline(url, source, (marts) => [
    count(marts, 'SELECT count(*)::int AS n FROM records'),
  ]).run();
  await sql.unsafe(`
    CREATE SCHEMA reports;
    CREATE VIEW reports.loaded AS SELECT n FROM marts.record_count;
    COMMENT ON VIEW reports.loaded IS 'What loaded.';
  `);

  await recordsPipeline(url, source, (marts) => [
    new View({
      into: marts,
      name: 'record_count',
      description: 'How many records loaded, and the first.',
      columns: { n: 'Number of records.', first: 'The first record id.' },
      sql: 'SELECT count(*)::int AS n, min(id) AS first FROM records',
    }),
  ]).run();

  assert.deepEqual(
    {
      view: [...(await sql`SELECT n, first FROM marts.record_count`)],
      reports: [...(await sql`SELECT n FROM reports.loaded`)],
      comment: [
        ...(await sql`SELECT obj_description('reports.loaded'::regclass, 'pg_class') AS d`),
      ],
    },
    {
      view: [{ n: 2, first: 'r1' }],
      reports: [{ n: 2 }],
      comment: [{ d: 'What loaded.' }],
    },
  );
});

test('a refresh stopped while its statement waits for a lock on a table its view reads settles while the lock is still held: the run ends as its passes did, the view and marts.derived_status stay as the refresh before it left them, and no session of the refresh stays in a transaction', async (t) => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  // A table that no copy writes, so a lock on it holds up the refresh of
  // the view alone, not the pass.
  await sql`CREATE TABLE public.factor (k int NOT NULL)`;
  await sql`INSERT INTO public.factor VALUES (3)`;
  const source = new Records(['r1', 'r2']);
  const pipeline = recordsPipeline(url, source, (marts) => [
    count(
      marts,
      'SELECT (count(*) * min(k))::int AS n FROM records CROSS JOIN public.factor',
    ),
  ]);
  await pipeline.run();
  const view = async () => [
    ...(await sql`
      SELECT 'marts.record_count'::regclass::oid AS oid,
        pg_get_viewdef('marts.record_count'::regclass) AS definition`),
  ];
  const status = async () => [
    ...(await sql`
      SELECT state, as_of, refreshed_at, refreshing_since, error
      FROM marts.derived_status WHERE dataset = 'marts.record_count'`),
  ];
  const before = { view: await view(), status: await status() };
  source.ids = ['r1', 'r2', 'r3'];
  // Another session holds the table, so the refresh after the pass waits
  // for it when it compiles the view's query.
  const locker = await client(url, clients).reserve();
  clients.defer(() => locker.release());
  await locker`BEGIN`;
  await locker`LOCK TABLE public.factor IN ACCESS EXCLUSIVE MODE`;
  const controller = new AbortController();
  const running = pipeline.run({ signal: controller.signal });
  let settled: Awaited<typeof running> | undefined;
  try {
    await waitFor(
      async () => {
        const [row] = await sql<{ waiting: number }[]>`
          SELECT count(*)::int AS waiting FROM pg_stat_activity
          WHERE datname = current_database()
            AND application_name = 'elt-derived' AND wait_event_type = 'Lock'`;
        assert.equal(row?.waiting, 1);
      },
      { signal: t.signal },
    );

    controller.abort(new Error('the Mac is about to sleep'));
    // Only a stop of the refresh's statement settles the run before the
    // lock goes; else the test's limit ends the wait.
    settled = await untilAborted(running, t.signal);
  } finally {
    await locker`ROLLBACK`;
    await running;
  }

  assert.deepEqual(
    {
      run: settled.map(({ count }) => count),
      view: await view(),
      status: await status(),
      transactions: [
        ...(await sql`
          SELECT count(*)::int AS n FROM pg_stat_activity
          WHERE datname = current_database()
            AND application_name = 'elt-derived'
            AND state LIKE 'idle in transaction%'`),
      ],
    },
    { run: [3], ...before, transactions: [{ n: 0 }] },
  );
});

test('a refresh stopped while it waits for the DDL lock of marts settles while the lock is still held, and leaves the view and marts.derived_status as the refresh before it left them', async (t) => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const source = new Records(['r1', 'r2']);
  const pipeline = recordsPipeline(url, source, (marts) => [
    count(marts, 'SELECT count(*)::int AS n FROM records'),
  ]);
  await pipeline.run();
  const view = async () => [
    ...(await sql`
      SELECT 'marts.record_count'::regclass::oid AS oid,
        pg_get_viewdef('marts.record_count'::regclass) AS definition`),
  ];
  const status = async () => [
    ...(await sql`
      SELECT state, as_of, refreshed_at, refreshing_since, error
      FROM marts.derived_status WHERE dataset = 'marts.record_count'`),
  ];
  const before = { view: await view(), status: await status() };
  source.ids = ['r1', 'r2', 'r3'];
  // Another session holds the advisory lock that the DDL of marts takes, so
  // the refresh after the pass waits for it before it publishes the view.
  const locker = await client(url, clients).reserve();
  clients.defer(() => locker.release());
  await locker`BEGIN`;
  await locker`SELECT pg_advisory_xact_lock(hashtextextended('elt:marts', 0))`;
  const controller = new AbortController();
  const running = pipeline.run({ signal: controller.signal });
  let settled: Awaited<typeof running> | undefined;
  try {
    await waitFor(
      async () => {
        const [row] = await sql<{ waiting: number }[]>`
          SELECT count(*)::int AS waiting FROM pg_stat_activity
          WHERE datname = current_database()
            AND application_name = 'elt-derived' AND wait_event = 'advisory'`;
        assert.equal(row?.waiting, 1);
      },
      { signal: t.signal },
    );

    controller.abort(new Error('the Mac is about to sleep'));
    // Only a stop of the wait for the lock settles the run before the lock
    // goes; else the test's limit ends the wait.
    settled = await untilAborted(running, t.signal);
  } finally {
    await locker`ROLLBACK`;
    await running;
  }

  assert.deepEqual(
    {
      run: settled.map(({ count }) => count),
      view: await view(),
      status: await status(),
      transactions: [
        ...(await sql`
          SELECT count(*)::int AS n FROM pg_stat_activity
          WHERE datname = current_database()
            AND application_name = 'elt-derived'
            AND state LIKE 'idle in transaction%'`),
      ],
    },
    { run: [3], ...before, transactions: [{ n: 0 }] },
  );
});

test('a view keeps the columns that it was declared with, and gives them to a reader of the declaration', () => {
  const columns: Record<string, string> = { n: 'Number of records.' };
  const view = new View({
    into: new PostgresDestination({ url: 'postgres://localhost/data' }),
    name: 'record_count',
    description: 'How many records loaded.',
    columns,
    sql: 'SELECT count(*) AS n FROM records',
  });

  columns.late = 'Added after the declaration.';

  assert.deepEqual(view.columns, { n: 'Number of records.' });
  assert.throws(() => Object.assign(view.columns, { n: 'Other.' }), TypeError);
});

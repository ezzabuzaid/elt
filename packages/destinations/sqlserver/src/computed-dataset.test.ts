import assert from 'node:assert/strict';
import { hash } from 'node:crypto';

import { test } from '@testrig/parameterized';
import { SqlServer } from '@testrig/sqlserver';
import { SemaphoreSlim } from '@zukhruf/async';
import type { SqlServerQueryable } from '@zukhruf/sql/sqlserver';
import { Vector } from '@zukhruf/vectors';
import { fromSql } from '@zukhruf/vectors/sqlserver';

import {
  Catalog,
  type ChangeSignal,
  Connection,
  Copy,
  type CopyConfiguration,
  IterableSource,
  type LoadedRow,
  Pipeline,
  PipelineError,
  Rule,
  type RuleColumns,
  type RuleResult,
  type RuleValues,
  Source,
  Stream,
  UniformRule,
  type Upstream,
} from '@eltjs/elt';
import { SqlServerDatabase } from '@eltjs/sdk-microsoft-sql-server';

import {
  ComputedDataset,
  SqlServerDestination,
  type SqlServerIndex,
  type SqlServerLogin,
  SqlServerSyncHistory,
  type SqlServerTableIndex,
  TableIndexes,
  View,
  diskAnn,
  warehouse,
} from './index.ts';
import { passwordLogin } from './testing/password-login.ts';

const sqlServer = new SqlServer({
  environment: process.env,
});

const emulation = await SqlServer.emulation({ environment: process.env });

// The login of a destination that no test connects.
const unreached: SqlServerLogin = {
  server: 'none',
  database: 'none',
  signIn: { kind: 'password', user: 'none', password: 'none' },
};

// A database of its own for one test, which keeps row versions for readers.
async function scratch() {
  const database = await sqlServer.database();
  const login = passwordLogin(database.config);
  const admin = new SqlServerDatabase(login).dataSource();
  await admin.query(
    `ALTER DATABASE [${database.database}] SET ALLOW_SNAPSHOT_ISOLATION ON; ALTER DATABASE [${database.database}] SET READ_COMMITTED_SNAPSHOT ON WITH ROLLBACK IMMEDIATE`,
    {},
  );
  // The warehouse, which a host applies before the first load.
  {
    await using host = new SqlServerDatabase(login).dataSource();
    await warehouse.apply(host, { rows: 'keep' });
  }
  return {
    login,
    admin,
    async [Symbol.asyncDispose]() {
      await admin[Symbol.asyncDispose]();
      await database[Symbol.asyncDispose]();
    },
  };
}

// Records with an id and a title, loaded into _warehouse.raw_records and read
// through marts.records; it fails every read while failing is set.
class Records extends Source {
  readonly identity: string = 'records';
  failing = false;
  ids: readonly string[];
  readonly records = new Stream({
    name: 'records',
    jsonSchema: {
      type: 'object',
      description: 'A record.',
      properties: {
        id: { type: 'string', description: 'Record id.' },
        title: { type: 'string', description: 'Record title.' },
      },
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
  override changeSignals(_streams: readonly Stream[]): ChangeSignal[] {
    return [];
  }

  protected override async open() {
    return new AsyncDisposableStack();
  }

  protected override async *extract(configuration: CopyConfiguration) {
    if (this.failing) throw new Error('the store is gone');
    for (const id of this.ids)
      yield {
        stream: configuration.stream.name,
        data: { id, title: `title of ${id}` },
      };
  }
}

// A size, a label and a vector of the dimensions the test asks for, for each
// record, as a model that measures records gives them; the test sets the
// answer for each id and the identity of the model.
const measured = (dimensions: number) =>
  ({
    size: { type: 'integer', description: 'The size of the record.' },
    label: { type: 'text', description: 'The label of the record.' },
    vector: {
      type: 'vector',
      dimensions,
      description: 'The record as a vector.',
    },
  }) as const;

type Measured = ReturnType<typeof measured>;

// A rule that gives the answer set for each input, keyed by the id of each
// record; each kind of measure names the columns it reads and its input.
abstract class Measuring<Reads extends readonly string[]> extends UniformRule<
  string,
  Measured,
  Reads
> {
  override readonly key = { name: 'id', description: 'The record.' };
  override readonly output: Measured;
  override readonly batch = 10;
  override readonly concurrency = 1;
  readonly answers = new Map<string, RuleValues<Measured>>();
  model = 'measure-1';

  constructor(dimensions = 3) {
    super();
    this.output = measured(dimensions);
  }

  override async madeBy() {
    return this.model;
  }

  override async compute(
    ids: readonly string[],
  ): Promise<readonly RuleResult<RuleValues<Measured>>[]> {
    return ids.map((id) => ({ value: this.answers.get(id) ?? {} }));
  }
}

// A measure of each record, whose input is its id.
class Measure extends Measuring<readonly ['id']> {
  override readonly reads = ['id'] as const;

  override read(row: LoadedRow<'id'>) {
    return typeof row.id === 'string' ? { key: row.id, input: row.id } : null;
  }
}

// The pipeline of one copy of the records, with the dataset marts.measures
// over it and the views that view gives over the dataset.
function measuresPipeline(
  login: SqlServerLogin,
  source: Records,
  measure: Measuring<readonly string[]>,
  views: (marts: SqlServerDestination) => View[] = () => [],
  indexes: readonly SqlServerIndex[] = [],
) {
  const destination = new SqlServerDestination({ login });
  const target = destination.table('records');
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SqlServerSyncHistory({ login }),
    connections: [
      new Connection({
        name: 'records',
        source,
        destination,
        steps: [new Copy(source.records, target)],
      }),
    ],
    derived: [
      new ComputedDataset({
        into: destination,
        name: 'measures',
        description: 'The size, label and vector of each record.',
        from: [target],
        compute: measure,
        indexes,
      }),
      ...views(destination),
    ],
    admission: new SemaphoreSlim(1),
  });
  return { pipeline, destination };
}

const plain = (rows: readonly Record<string, unknown>[]) =>
  rows.map((row) => ({ ...row }));

const rejection = (run: Promise<unknown>) =>
  run.then(
    () => assert.fail('the run reported no failure'),
    (error: unknown) => error,
  );

const measures =
  'SELECT [id], [status], [size], [label], CAST([vector] AS nvarchar(max)) AS [vector], [error] FROM marts.measures ORDER BY [id]';

test(
  'a rule with text, integer and vector columns stores them as NVARCHAR(MAX), BIGINT and VECTOR(n), the vector reads back with fromSql and measures with VECTOR_DISTANCE, and marts.derived_status counts the rows',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const measure = new Measure();
    const { pipeline } = measuresPipeline(
      database.login,
      new Records(['r1', 'r2']),
      measure,
    );
    measure.answers.set('r1', {
      size: Number.MAX_SAFE_INTEGER,
      label: 'größe 🌍',
      vector: Vector.from([0.5, -1, 2]),
    });

    await pipeline.run();

    const rows = plain(await database.admin.query(measures, {}));
    assert.deepEqual(
      {
        rows: rows.map(({ vector, ...row }) => ({
          ...row,
          vector:
            typeof vector === 'string'
              ? [...fromSql(Vector, vector).values]
              : vector,
        })),
        distance: plain(
          await database.admin.query(
            "SELECT VECTOR_DISTANCE('euclidean', [vector], CAST(N'[0.5,-1,2]' AS VECTOR(3))) AS [distance] FROM marts.measures WHERE [id] = N'r1'",
            {},
          ),
        ),
        declared: plain(
          await database.admin.query(
            "SELECT c.[name], TYPE_NAME(c.[user_type_id]) AS [type], c.[vector_dimensions] AS [dimensions] FROM sys.columns AS c WHERE c.[object_id] = OBJECT_ID(N'_warehouse.raw_measures') AND c.[name] IN (N'id', N'size', N'label', N'vector') ORDER BY c.[name]",
            {},
          ),
        ),
        status: plain(
          await database.admin.query(
            'SELECT [dataset], [kind], [state], CAST([inputs] AS int) AS [inputs], CAST([computed] AS int) AS [computed], CAST([failed] AS int) AS [failed], CAST([pending] AS int) AS [pending] FROM marts.derived_status',
            {},
          ),
        ),
      },
      {
        rows: [
          {
            id: 'r1',
            status: 'computed',
            size: String(Number.MAX_SAFE_INTEGER),
            label: 'größe 🌍',
            vector: [0.5, -1, 2],
            error: null,
          },
          {
            id: 'r2',
            status: 'computed',
            size: null,
            label: null,
            vector: null,
            error: null,
          },
        ],
        distance: [{ distance: 0 }],
        declared: [
          { name: 'id', type: 'nvarchar', dimensions: null },
          { name: 'label', type: 'nvarchar', dimensions: null },
          { name: 'size', type: 'bigint', dimensions: null },
          { name: 'vector', type: 'vector', dimensions: 3 },
        ],
        status: [
          {
            dataset: 'marts.measures',
            kind: 'computed',
            state: 'current',
            inputs: 2,
            computed: 2,
            failed: 0,
            pending: 0,
          },
        ],
      },
    );
  },
);

test(
  'a vector of other dimensions than its column fails its row with both counts, the run and the other rows succeed, and the next run that fails the row the same way keeps its commit',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const measure = new Measure();
    const { pipeline } = measuresPipeline(
      database.login,
      new Records(['r1', 'r2']),
      measure,
    );
    measure.answers.set('r1', { vector: Vector.from([1, 2]) });
    measure.answers.set('r2', { vector: Vector.from([1, 2, 3]) });
    const rows = async () =>
      plain(
        await database.admin.query(
          'SELECT [id], [status], [error], IIF([vector] IS NULL, 0, 1) AS [stored], [committed_in] FROM _warehouse.raw_measures ORDER BY [id]',
          {},
        ),
      );

    await pipeline.run();
    const first = await rows();
    // The refresh after the passes asks the rule again for a failed row, and
    // the row it makes has the values of the stored row.
    await pipeline.run();

    assert.deepEqual(await rows(), first);
    assert.deepEqual(
      first.map(({ committed_in: _, ...row }) => row),
      [
        {
          id: 'r1',
          status: 'failed',
          error:
            'The column vector takes a vector of 3 dimensions, and the rule gave one of 2.',
          stored: 0,
        },
        { id: 'r2', status: 'computed', error: null, stored: 1 },
      ],
    );
  },
);

test(
  'a refresh whose outputs did not change keeps their commits, a changed rule writes each row in a new commit that a reading of the earlier position does not see, and a gone input removes its row',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const source = new Records(['r1', 'r2']);
    const measure = new Measure();
    const { pipeline, destination } = measuresPipeline(
      database.login,
      source,
      measure,
    );
    const commits = async () =>
      plain(
        await database.admin.query(
          'SELECT [id], [committed_in] FROM _warehouse.raw_measures ORDER BY [id]',
          {},
        ),
      );
    measure.answers.set('r1', { label: 'first' });
    await pipeline.run();
    const first = await commits();
    const positions = await destination.positions();
    if ('expired' in positions) assert.fail(positions.expired);
    const before = positions.at(-1);
    assert.notStrictEqual(before, undefined, 'the first run made no position');

    await pipeline.run();
    const unchanged = await commits();
    measure.model = 'measure-2';
    measure.answers.set('r1', { label: 'second' });
    source.ids = ['r1'];
    await pipeline.run();

    const then = await destination.reading(before);
    if ('expired' in then) assert.fail(then.expired);
    await using _then = then;
    assert.deepEqual(
      {
        unchanged,
        then: plain(
          await then.sql.query(
            'SELECT [id], [label] FROM marts.measures ORDER BY [id]',
            {},
          ),
        ),
        now: plain(
          await database.admin.query(
            'SELECT [id], [rule], [label] FROM marts.measures ORDER BY [id]',
            {},
          ),
        ),
      },
      {
        unchanged: first,
        then: [
          { id: 'r1', label: 'first' },
          { id: 'r2', label: null },
        ],
        now: [{ id: 'r1', rule: 'measure-2', label: 'second' }],
      },
    );
  },
);

test(
  'a vector column of other dimensions makes the raw table again with the new VECTOR(n), and each row again',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const source = new Records(['r1']);
    const three = new Measure(3);
    three.answers.set('r1', { vector: Vector.from([1, 2, 3]) });
    await measuresPipeline(database.login, source, three).pipeline.run();
    const four = new Measure(4);
    four.model = 'measure-4';
    four.answers.set('r1', { vector: Vector.from([1, 2, 3, 4]) });

    await measuresPipeline(database.login, source, four).pipeline.run();

    assert.deepEqual(
      {
        rows: plain(await database.admin.query(measures, {})).map(
          ({ id, status, vector }) => ({
            id,
            status,
            vector:
              typeof vector === 'string'
                ? [...fromSql(Vector, vector).values]
                : vector,
          }),
        ),
        dimensions: plain(
          await database.admin.query(
            "SELECT c.[vector_dimensions] AS [dimensions] FROM sys.columns AS c WHERE c.[object_id] = OBJECT_ID(N'_warehouse.raw_measures') AND c.[name] = N'vector'",
            {},
          ),
        ),
      },
      {
        rows: [{ id: 'r1', status: 'computed', vector: [1, 2, 3, 4] }],
        dimensions: [{ dimensions: 4 }],
      },
    );
  },
);

// The nonclustered and vector indexes of a table, each with its key columns
// in order, sorted by those columns and then by name.
test(
  'a dataset that takes the name of a copy that the host removed shows the type of its own column in the catalog, not the shape of the list that the copy had there',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const { login, admin } = database;
    const former = new IterableSource({
      identity: 'former',
      streams: {
        measures: {
          description: 'The former measures.',
          jsonSchema: {
            type: 'object',
            description: 'A former measure.',
            properties: {
              id: { type: 'string', description: 'Its id.' },
              label: {
                type: 'array',
                description: 'Its labels.',
                items: { type: 'string' },
              },
            },
            required: ['id', 'label'],
          },
          primaryKey: ['id'],
          snapshot: () => [{ id: 'r1', label: ['first'] }],
        },
      },
    });
    const destination = new SqlServerDestination({ login });
    const labelType = () =>
      admin.query(
        `SELECT data_type FROM marts.catalog WHERE kind = N'column' AND name = N'measures.label'`,
        {},
      );
    await new Pipeline({
      clock: globalThis,
      history: new SqlServerSyncHistory({ login }),
      connections: [
        new Connection({
          name: 'former',
          source: former,
          destination,
          steps: [
            new Copy(former.streams.measures, destination.table('measures')),
          ],
        }),
      ],
      admission: new SemaphoreSlim(1),
    }).run();
    const copied = await labelType();
    const measure = new Measure();
    measure.answers.set('r1', { label: 'first' });

    await measuresPipeline(login, new Records(['r1']), measure).pipeline.run();

    assert.deepEqual(
      {
        copied,
        computed: await labelType(),
        rows: await admin.query('SELECT id, label FROM marts.measures', {}),
      },
      {
        copied: [{ data_type: 'text[]' }],
        computed: [{ data_type: 'nvarchar(max)' }],
        rows: [{ id: 'r1', label: 'first' }],
      },
    );
  },
);

const indexesOf = async (admin: SqlServerQueryable, table: string) =>
  plain(
    await admin.query(
      `SELECT i.[name], i.[type_desc] AS [type], STRING_AGG(c.[name], N',') WITHIN GROUP (ORDER BY ic.[key_ordinal]) AS [columns]
       FROM sys.indexes AS i
       JOIN sys.index_columns AS ic ON ic.[object_id] = i.[object_id] AND ic.[index_id] = i.[index_id]
       JOIN sys.columns AS c ON c.[object_id] = ic.[object_id] AND c.[column_id] = ic.[column_id]
       WHERE i.[object_id] = OBJECT_ID(@table) AND i.[type_desc] IN (N'NONCLUSTERED', N'VECTOR')
       GROUP BY i.[name], i.[type_desc]`,
      { table },
    ),
  ).toSorted((a, b) => {
    const order = ({ columns, name }: Record<string, unknown>) =>
      `${String(columns)} ${String(name)}`;
    return order(a) === order(b) ? 0 : order(a) < order(b) ? -1 : 1;
  });

const rowsOf = async (admin: SqlServerQueryable) =>
  plain(
    await admin.query(
      'SELECT [id], [_elt_row], [committed_in] FROM _warehouse.raw_measures ORDER BY [id]',
      {},
    ),
  );

const managedName = /^ix_elt_[0-9a-f]{16}$/;

test(
  'a declared index is made on the raw table under a name the destination derives from it, and one declared later is made in place: each row keeps its _elt_row and its commit, and the index a person made stays',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const source = new Records(['r1', 'r2']);
    const measure = new Measure();
    measure.answers.set('r1', { size: 1 });
    await measuresPipeline(database.login, source, measure, () => [], [
      { type: 'nonclustered', columns: ['committed_in'] },
    ]).pipeline.run();
    await database.admin.query(
      'CREATE INDEX [by_hand] ON _warehouse.raw_measures ([committed_in])',
      {},
    );
    const first = await indexesOf(database.admin, '_warehouse.raw_measures');
    const rows = await rowsOf(database.admin);

    await measuresPipeline(database.login, source, measure, () => [], [
      { type: 'nonclustered', columns: ['committed_in'] },
      { type: 'nonclustered', columns: ['size', 'committed_in'] },
    ]).pipeline.run();

    const second = await indexesOf(database.admin, '_warehouse.raw_measures');
    const committedIn = first.find(({ name }) =>
      managedName.test(String(name)),
    );
    const bySize = second.find(
      ({ columns }) => columns === 'size,committed_in',
    );
    assert.ok(committedIn, JSON.stringify(second));
    assert.ok(bySize, JSON.stringify(second));
    assert.match(String(bySize.name), managedName);
    assert.deepEqual(
      { first, second, rows: await rowsOf(database.admin) },
      {
        first: [
          { name: 'key_hash', type: 'NONCLUSTERED', columns: '_elt_key_hash' },
          { name: 'by_hand', type: 'NONCLUSTERED', columns: 'committed_in' },
          {
            name: committedIn.name,
            type: 'NONCLUSTERED',
            columns: 'committed_in',
          },
        ],
        second: [
          { name: 'key_hash', type: 'NONCLUSTERED', columns: '_elt_key_hash' },
          { name: 'by_hand', type: 'NONCLUSTERED', columns: 'committed_in' },
          {
            name: committedIn.name,
            type: 'NONCLUSTERED',
            columns: 'committed_in',
          },
          {
            name: bySize.name,
            type: 'NONCLUSTERED',
            columns: 'size,committed_in',
          },
        ],
        rows,
      },
    );
  },
);

test(
  'an index that the declaration no longer names is dropped in place, each row keeps its _elt_row and its commit, and the index a person made stays',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const source = new Records(['r1', 'r2']);
    const measure = new Measure();
    await measuresPipeline(database.login, source, measure, () => [], [
      { type: 'nonclustered', columns: ['size'] },
      { type: 'nonclustered', columns: ['committed_in'] },
    ]).pipeline.run();
    await database.admin.query(
      'CREATE INDEX [ix_by_hand] ON _warehouse.raw_measures ([size])',
      {},
    );
    const rows = await rowsOf(database.admin);
    const declared = (
      await indexesOf(database.admin, '_warehouse.raw_measures')
    ).find(
      ({ columns, name }) =>
        columns === 'committed_in' && managedName.test(String(name)),
    );

    await measuresPipeline(database.login, source, measure, () => [], [
      { type: 'nonclustered', columns: ['committed_in'] },
    ]).pipeline.run();

    assert.deepEqual(
      {
        indexes: await indexesOf(database.admin, '_warehouse.raw_measures'),
        rows: await rowsOf(database.admin),
      },
      {
        indexes: [
          { name: 'key_hash', type: 'NONCLUSTERED', columns: '_elt_key_hash' },
          {
            name: declared?.name,
            type: 'NONCLUSTERED',
            columns: 'committed_in',
          },
          { name: 'ix_by_hand', type: 'NONCLUSTERED', columns: 'size' },
        ],
        rows,
      },
    );
  },
);

test(
  'a changed declaration that makes the raw table again makes the declared indexes on the new table',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const source = new Records(['r1']);
    const indexes = [{ type: 'nonclustered', columns: ['size'] }] as const;
    await measuresPipeline(
      database.login,
      source,
      new Measure(3),
      () => [],
      indexes,
    ).pipeline.run();
    const before = await indexesOf(database.admin, '_warehouse.raw_measures');
    const four = new Measure(4);
    four.model = 'measure-4';

    await measuresPipeline(
      database.login,
      source,
      four,
      () => [],
      indexes,
    ).pipeline.run();

    assert.deepEqual(
      {
        indexes: await indexesOf(database.admin, '_warehouse.raw_measures'),
        dimensions: plain(
          await database.admin.query(
            "SELECT c.[vector_dimensions] AS [dimensions] FROM sys.columns AS c WHERE c.[object_id] = OBJECT_ID(N'_warehouse.raw_measures') AND c.[name] = N'vector'",
            {},
          ),
        ),
      },
      { indexes: before, dimensions: [{ dimensions: 4 }] },
    );
    assert.equal(before.length, 2);
  },
);

// The passage vectors that a member of a vectorizer keeps in a base table of
// marts of its own, with the indexes that it declares through TableIndexes.
// SQL Server 2025 in Docker makes a DiskANN index only with PREVIEW_FEATURES
// on, only on a table whose clustered key is a single int (error 42217), and
// only over at least 100 vectors (error 42266); Azure SQL takes the nvarchar
// key that a member has.
async function passageVectors(admin: SqlServerQueryable) {
  await admin.query(
    'ALTER DATABASE SCOPED CONFIGURATION SET PREVIEW_FEATURES = ON',
    {},
  );
  await admin.query(
    `CREATE TABLE marts.passage_vectors ([id] int NOT NULL PRIMARY KEY CLUSTERED, [model] nvarchar(400) NOT NULL, [vector] vector(3) NOT NULL);
     INSERT INTO marts.passage_vectors ([id], [model], [vector])
       SELECT [value], N'model', CAST(JSON_ARRAY([value], 1, -1) AS vector(3)) FROM GENERATE_SERIES(1, 100);`,
    {},
  );
  return (indexes: readonly SqlServerTableIndex[]) =>
    new TableIndexes({
      owner: 'Vectorizer docs',
      table: 'marts.passage_vectors',
      columns: [
        { name: 'id', type: 'int' },
        { name: 'model', type: 'nvarchar(400)' },
        { name: 'vector', type: 'vector(3)' },
      ],
      indexes,
    });
}

test(
  'TableIndexes makes a declared DiskANN index with its metric on the table of its owner, makes another one for a changed metric, and drops it when a later declaration no longer has it, while the index a person made stays',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const declared = await passageVectors(database.admin);
    await database.admin.query(
      'CREATE INDEX [by_hand] ON marts.passage_vectors ([model])',
      {},
    );
    const vectorIndexes = async () =>
      plain(
        await database.admin.query(
          "SELECT i.[name], v.[vector_index_type] AS [type], v.[distance_metric] AS [metric] FROM sys.vector_indexes AS v JOIN sys.indexes AS i ON i.[object_id] = v.[object_id] AND i.[index_id] = v.[index_id] WHERE v.[object_id] = OBJECT_ID(N'marts.passage_vectors')",
          {},
        ),
      );
    const vector = (metric: 'cosine' | 'euclidean'): SqlServerTableIndex => ({
      type: 'vector',
      column: 'vector',
      metric,
      build: diskAnn(),
    });

    await declared([vector('cosine')]).reconcile(database.admin);
    const cosine = await vectorIndexes();
    await declared([vector('euclidean')]).reconcile(database.admin);
    const euclidean = await vectorIndexes();
    await declared([]).reconcile(database.admin);

    const [first] = cosine;
    const [second] = euclidean;
    assert.match(String(first?.name), managedName);
    assert.match(String(second?.name), managedName);
    assert.notEqual(first?.name, second?.name);
    assert.deepEqual(
      {
        cosine,
        euclidean,
        dropped: await indexesOf(database.admin, 'marts.passage_vectors'),
      },
      {
        cosine: [{ name: first?.name, type: 'DiskANN', metric: 'COSINE' }],
        euclidean: [
          { name: second?.name, type: 'DiskANN', metric: 'EUCLIDEAN' },
        ],
        dropped: [{ name: 'by_hand', type: 'NONCLUSTERED', columns: 'model' }],
      },
    );
  },
);

test('TableIndexes refuses a vector index on a column that is not a vector, naming its owner, before anything is made', () => {
  assert.throws(
    () =>
      new TableIndexes({
        owner: 'Vectorizer docs',
        table: 'marts.passage_vectors',
        columns: [
          { name: 'id', type: 'int' },
          { name: 'model', type: 'nvarchar(400)' },
        ],
        indexes: [
          {
            type: 'vector',
            column: 'model',
            metric: 'cosine',
            build: diskAnn(),
          },
        ],
      }),
    new TypeError(
      'Vectorizer docs declares a vector index on model, which is nvarchar(400), not a vector',
    ),
  );
});

void test.each(
  [
    [
      { type: 'nonclustered', columns: ['size', 'missing'] },
      'Computed dataset measures declares an index on missing, which [_warehouse].[raw_measures] does not have',
    ],
    [
      { type: 'nonclustered', columns: ['label'] },
      'Computed dataset measures cannot make label an index key: SQL Server refuses a column of type nvarchar(max) as one',
    ],
    [
      { type: 'nonclustered', columns: ['vector'] },
      'Computed dataset measures cannot make vector an index key: SQL Server refuses a column of type vector(3) as one',
    ],
  ] as const,
  ([index, error]) =>
    test(`an index ${JSON.stringify(index)} is refused when the dataset is constructed`, () => {
      assert.throws(
        () =>
          new ComputedDataset({
            into: new SqlServerDestination({
              login: unreached,
            }),
            name: 'measures',
            description: 'The measures of each record.',
            from: [],
            compute: new Measure(),
            indexes: [index],
          }),
        new TypeError(error),
      );
    }),
);

// A claim of the type checker.
test('a computed dataset declares no vector index on its tables, whose readers in marts could not search it', () => {
  const vector: SqlServerTableIndex = {
    type: 'vector',
    column: 'vector',
    metric: 'cosine',
    build: diskAnn(),
  };
  const dataset = new ComputedDataset({
    into: new SqlServerDestination({ login: unreached }),
    name: 'measures',
    description: 'The measures of each record.',
    from: [],
    compute: new Measure(),
    indexes: [
      // @ts-expect-error: a computed dataset declares nonclustered indexes only.
      vector,
    ],
  });
  assert.equal(dataset.name, 'measures');
});

// A claim of the type checker.
test('a computed dataset of a rule takes no indexes of a parts table, which only a table rule has', () => {
  const dataset =
    // @ts-expect-error: only a table rule has a parts table.
    new ComputedDataset({
      into: new SqlServerDestination({ login: unreached }),
      name: 'measures',
      description: 'The measures of each record.',
      from: [],
      compute: new Measure(),
      partIndexes: [{ type: 'nonclustered', columns: ['seq'] }],
    });
  assert.equal(dataset.name, 'measures');
});

test(
  'a view over the dataset waits while the dataset waits for its input, and appears with the run that loads it',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const source = new Records(['r1', 'r2']);
    const { pipeline } = measuresPipeline(
      database.login,
      source,
      new Measure(),
      (marts) => [
        new View({
          into: marts,
          name: 'measure_count',
          description: 'How many records were measured.',
          columns: { n: 'Number of measured records.' },
          sql: "SELECT count(*) AS n FROM measures WHERE status = N'computed'",
        }),
      ],
    );
    const status = async () =>
      plain(
        await database.admin.query(
          'SELECT [dataset], [state] FROM marts.derived_status ORDER BY [dataset]',
          {},
        ),
      );
    source.failing = true;

    const failed = await rejection(pipeline.run());
    const waiting = await status();
    source.failing = false;
    await pipeline.run();

    assert.ok(failed instanceof PipelineError, String(failed));
    assert.deepEqual(
      {
        errors: failed.errors.map(({ message }: Error) => message),
        waiting,
        current: await status(),
        rows: plain(
          await database.admin.query('SELECT n FROM marts.measure_count', {}),
        ),
      },
      {
        errors: ['the store is gone'],
        waiting: [
          { dataset: 'marts.measure_count', state: 'waiting' },
          { dataset: 'marts.measures', state: 'waiting' },
        ],
        current: [
          { dataset: 'marts.measure_count', state: 'current' },
          { dataset: 'marts.measures', state: 'current' },
        ],
        rows: [{ n: 2 }],
      },
    );
  },
);

test('a vector column of more than 1,998 dimensions is refused when the dataset is constructed', () => {
  const destination = new SqlServerDestination({
    login: unreached,
  });
  assert.throws(
    () =>
      new ComputedDataset({
        into: destination,
        name: 'measures',
        description: 'The vector of each record.',
        from: [],
        compute: new Measure(1999),
      }),
    new TypeError(
      'The vector column vector has 1999 dimensions; a float32 VECTOR of SQL Server holds at most 1998',
    ),
  );
});

// A rule that only names its columns: the dataset checks them when it is
// constructed, before any input reaches compute.
class NamedColumns extends Rule<string, RuleColumns, readonly []> {
  override readonly key = { name: 'ref', description: 'The input.' };
  override readonly output: RuleColumns;
  override readonly batch = 1;
  override readonly concurrency = 1;
  override readonly reads = [] as const;

  constructor(output: readonly string[]) {
    super();
    this.output = Object.fromEntries(
      output.map((name) => [name, { type: 'text', description: name }]),
    );
  }

  override read() {
    return null;
  }

  override async identity() {
    return null;
  }

  override async fingerprint() {
    return String(await this.identity());
  }

  override async compute() {
    return [];
  }
}

void test.each(
  [
    ['replaced_in', 'replaced_in', 'the column its history adds'],
    ['Committed_In', 'committed_in', 'in another case, as SQL Server compares'],
    ['status', 'status', 'an engine column'],
    ['ref', 'ref', 'the key column'],
    ['_elt_row', '_elt_row', 'the row number of the raw table'],
    ['_elt_row_hash', '_elt_row_hash', 'the row hash of the raw table'],
    ['_ELT_KEY_HASH', '_elt_key_hash', 'the key hash of the raw table'],
  ] as const,
  ([column, taken, owner]) =>
    test(`a rule output column named ${column}, ${owner}, is refused when the dataset is constructed`, () => {
      assert.throws(
        () =>
          new ComputedDataset({
            into: new SqlServerDestination({
              login: unreached,
            }),
            name: 'measures',
            description: 'The text of each record.',
            from: [],
            compute: new NamedColumns(['content', column]),
          }),
        new TypeError(
          `Computed dataset measures cannot have the column ${column}: the dataset already has the column ${taken}`,
        ),
      );
    }),
);

// Records whose titles the test sets, by id.
class TitledRecords extends Records {
  titles: ReadonlyMap<string, string>;

  constructor(titles: ReadonlyMap<string, string>) {
    super([...titles.keys()]);
    this.titles = titles;
  }

  protected override async *extract(configuration: CopyConfiguration) {
    for (const [id, title] of this.titles)
      yield { stream: configuration.stream.name, data: { id, title } };
  }
}

// Measure whose input is the title of each record, so records with one title
// share its size, label and vector; it records the titles of each call.
class MeasureByTitle extends Measuring<readonly ['id', 'title']> {
  override readonly reads = ['id', 'title'] as const;
  readonly calls: string[][] = [];

  override read(row: LoadedRow<'id' | 'title'>) {
    return typeof row.id === 'string' && typeof row.title === 'string'
      ? { key: row.id, input: row.title }
      : null;
  }

  override async compute(titles: readonly string[]) {
    this.calls.push([...titles]);
    return super.compute(titles);
  }
}

test(
  'a title that two records share is measured once, and a title that moves to a new id or to an id whose own title changes is not measured again: each id takes the stored size, label and vector, each value exact, as computed',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const measure = new MeasureByTitle();
    measure.answers.set('a', {
      size: Number.MAX_SAFE_INTEGER,
      label: 'größe 🌍',
      vector: Vector.from([1 / 3, -1, 2]),
    });
    measure.answers.set('b', { size: 7, vector: Vector.from([0.1, 0.2, 0.3]) });
    const records = new TitledRecords(
      new Map([
        ['r1', 'a'],
        ['r2', 'a'],
        ['r3', 'b'],
      ]),
    );
    const { pipeline } = measuresPipeline(database.login, records, measure);
    await pipeline.run();
    // r1 and r2 are gone and their title moves to r3, whose own title moves
    // to the new id r4.
    records.titles = new Map([
      ['r3', 'a'],
      ['r4', 'b'],
    ]);

    await pipeline.run();

    assert.deepEqual(
      {
        calls: measure.calls,
        rows: plain(await database.admin.query(measures, {})).map(
          ({ vector, ...row }) => ({
            ...row,
            vector:
              typeof vector === 'string'
                ? [...fromSql(Vector, vector).values]
                : vector,
          }),
        ),
      },
      {
        calls: [['a', 'b']],
        rows: [
          {
            id: 'r3',
            status: 'computed',
            size: String(Number.MAX_SAFE_INTEGER),
            label: 'größe 🌍',
            vector: [Math.fround(1 / 3), -1, 2],
            error: null,
          },
          {
            id: 'r4',
            status: 'computed',
            size: '7',
            label: null,
            vector: [0.1, 0.2, 0.3].map(Math.fround),
            error: null,
          },
        ],
      },
    );
  },
);

// A rule that fails every record while it handles them, and handles none
// once handles is false, as a parser that stops handling a format.
class Unhandled extends Rule<string, Measured, readonly ['id']> {
  override readonly key = { name: 'id', description: 'The record.' };
  override readonly output = measured(3);
  override readonly batch = 1;
  override readonly concurrency = 1;
  override readonly reads = ['id'] as const;
  handles = true;

  override read(row: LoadedRow<'id'>) {
    return typeof row.id === 'string' ? { key: row.id, input: row.id } : null;
  }

  override async identity() {
    return this.handles ? 'unhandled-1' : null;
  }

  override async fingerprint() {
    return String(await this.identity());
  }

  override async compute(
    ids: readonly string[],
  ): Promise<readonly RuleResult<RuleValues<Measured>>[]> {
    return ids.map((id) => ({ error: `${id} is refused` }));
  }
}

test(
  'the rows of the inputs that the rule stops handling commit in one commit, each stored empty as unsupported with its input hash as the write of one row stored it',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const ids = Array.from(
      { length: 30 },
      (_, index) => `r${String(index).padStart(2, '0')}`,
    );
    const rule = new Unhandled();
    const destination = new SqlServerDestination({ login: database.login });
    const source = new Records(ids);
    const target = destination.table('records');
    const pipeline = new Pipeline({
      clock: globalThis,
      history: new SqlServerSyncHistory({ login: database.login }),
      connections: [
        new Connection({
          name: 'records',
          source,
          destination,
          steps: [new Copy(source.records, target)],
        }),
      ],
      derived: [
        new ComputedDataset({
          into: destination,
          name: 'measures',
          description: 'The size, label and vector of each record.',
          from: [target],
          compute: rule,
        }),
      ],
      admission: new SemaphoreSlim(1),
    });
    await pipeline.run();
    rule.handles = false;

    await pipeline.run();

    const rows = plain(
      await database.admin.query(
        'SELECT [id], [input_hash], [rule], [status], [error], [size], [label], CAST([vector] AS nvarchar(max)) AS [vector], LOWER(CONVERT(char(64), [_elt_row_hash], 2)) AS [version], CAST([committed_in] AS int) AS [committed_in] FROM _warehouse.raw_measures ORDER BY [id]',
        {},
      ),
    );
    assert.deepEqual(
      {
        commits: new Set(rows.map(({ committed_in }) => committed_in)).size,
        rows: rows.map(({ committed_in: _, version: __, ...row }) => row),
        // The row hash that the write of one unsupported row stored for r00.
        version: rows[0]?.version,
      },
      {
        commits: 1,
        rows: ids.map((id) => ({
          id,
          input_hash: hash('sha256', JSON.stringify(id)),
          rule: 'unsupported',
          status: 'empty',
          error: null,
          size: null,
          label: null,
          vector: null,
        })),
        version:
          '88e5f9d59a6ecb2d32517c8c44773097daa56d167e59d3da01fde7505948e8bf',
      },
    );
  },
);

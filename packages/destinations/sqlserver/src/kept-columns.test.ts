import assert from 'node:assert/strict';

import { SemaphoreSlim } from '@zukhruf/async';
import { test } from '@zukhruf/parameterized-test';
import { SqlServer } from '@zukhruf/testing/sqlserver';

import {
  Catalog,
  Connection,
  Copy,
  type CopyConfiguration,
  Pipeline,
  PipelineError,
  type Properties,
  Source,
  type SourceMessage,
  StoredRowsRefusedError,
  Stream,
  type Upstream,
} from '@eltjs/elt';
import { SqlServerDatabase } from '@eltjs/sdk-microsoft-sql-server';

import {
  type SqlServerColumn,
  type SqlServerColumns,
  SqlServerDestination,
  type SqlServerLogin,
  SqlServerSyncHistory,
  warehouse,
} from './index.ts';

const sqlServer = new SqlServer({ environment: process.env });

const emulation = await SqlServer.emulation({ environment: process.env });

// What one run of the items copy reads, and how it loads it.
interface Run {
  // The fields that the stream has in this run beside its id.
  properties: Properties;
  messages?: readonly SourceMessage[];
  // Whether the source fails before it sends a message, or after its last one.
  fails?: 'before its messages' | 'after its messages';
  destinationSyncMode?: 'append_dedup' | 'append' | 'overwrite';
  // The columns that the host declares, in place of those of the stream.
  columns?: (columns: SqlServerColumns) => readonly SqlServerColumn[];
}

// Items keyed by id. It checks no record, and it keeps the state that each
// read starts from.
class Items extends Source {
  readonly identity = 'items';
  readonly items: Stream;
  protected readonly catalog: Catalog;
  readonly #run: Run;
  readonly #states: unknown[];

  constructor(run: Run, states: unknown[]) {
    super();
    this.items = new Stream({
      name: 'items',
      jsonSchema: {
        type: 'object',
        description: 'One item.',
        properties: {
          id: { type: 'string', description: 'Id of the item.' },
          ...run.properties,
        },
        required: ['id'],
      },
      primaryKey: ['id'],
      supportedSyncModes: ['full_refresh', 'incremental'],
      sourceDefinedCursor: true,
      emitsDeletes: true,
    });
    this.catalog = new Catalog([this.items]);
    this.#run = run;
    this.#states = states;
  }

  override coverage() {
    return { description: 'test', selection: {} };
  }

  override async upstream(): Promise<Upstream> {
    return { kind: 'live' };
  }

  protected override async open() {
    return new AsyncDisposableStack();
  }

  // No test watches: each runs the pipeline itself.
  override changeSignals() {
    return [];
  }

  protected override async *extract(
    _configuration: CopyConfiguration,
    state: unknown,
  ) {
    this.#states.push(state);
    if (this.#run.fails === 'before its messages')
      throw new Error('the upstream went away');
    yield* this.#run.messages ?? [];
    yield {
      type: 'STATE' as const,
      stream: 'items',
      state: { read: this.#states.length },
    };
    if (this.#run.fails === 'after its messages')
      throw new Error('the upstream went away');
  }
}

const item = (data: Record<string, unknown>): SourceMessage => ({
  stream: 'items',
  data,
});

// The items copy into one database. states holds the state that each run read
// from: null for a read from the start.
class ItemsCopy implements AsyncDisposable {
  readonly states: unknown[] = [];
  readonly #login: SqlServerLogin;
  readonly #admin: ReturnType<SqlServerDatabase['dataSource']>;
  readonly #made: AsyncDisposableStack;

  constructor(
    login: SqlServerLogin,
    admin: ReturnType<SqlServerDatabase['dataSource']>,
    made: AsyncDisposableStack,
  ) {
    this.#login = login;
    this.#admin = admin;
    this.#made = made;
  }

  run(run: Run) {
    const source = new Items(run, this.states);
    const destination = new SqlServerDestination({ login: this.#login });
    const { destinationSyncMode = 'append_dedup', columns } = run;
    return new Pipeline({
      clock: globalThis,
      history: new SqlServerSyncHistory({ login: this.#login }),
      connections: [
        new Connection({
          name: 'items',
          source,
          destination,
          steps: [
            new Copy(source.items, destination.table('items', columns), {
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
    }).run();
  }

  // A read of the database, or a change that a host makes to it between two
  // runs, as one batch.
  query(sql: string) {
    return this.#admin.query(sql, {});
  }

  // The columns that a table or a view shows, in order.
  async columns(name: string) {
    const columns = await this.query(
      `SELECT name FROM sys.columns WHERE object_id = OBJECT_ID(N'${name}') ORDER BY column_id`,
    );
    return columns.map(({ name }) => String(name));
  }

  // The newest position of the database.
  async newest(): Promise<string> {
    const positions = await new SqlServerDestination({
      login: this.#login,
    }).positions();
    if ('expired' in positions) assert.fail(positions.expired);
    const position = positions.at(-1);
    if (position === undefined) assert.fail('the database has no position');
    return position;
  }

  // The rows a query reads as of a position, or expired when nothing reads
  // there any more.
  async asOf(position: string, sql: string) {
    const reading = await new SqlServerDestination({
      login: this.#login,
    }).reading(position);
    if ('expired' in reading) return 'expired';
    await using _reading = reading;
    return await reading.sql.query(sql, {});
  }

  [Symbol.asyncDispose]() {
    return this.#made.disposeAsync();
  }
}

// A copy of its own for one test, whose database has the warehouse, which a
// host applies before the first load.
async function scratch(): Promise<ItemsCopy> {
  await using made = new AsyncDisposableStack();
  const database = made.use(await sqlServer.database());
  const login: SqlServerLogin = {
    ...database.config,
    trustServerCertificate: true,
  };
  const admin = made.use(new SqlServerDatabase(login).dataSource());
  await admin.query(
    `ALTER DATABASE [${database.database}] SET ALLOW_SNAPSHOT_ISOLATION ON; ALTER DATABASE [${database.database}] SET READ_COMMITTED_SNAPSHOT ON WITH ROLLBACK IMMEDIATE`,
    {},
  );
  {
    await using host = new SqlServerDatabase(login).dataSource();
    await warehouse.apply(host, { rows: 'keep' });
  }
  return new ItemsCopy(login, admin, made.move());
}

const textOrNull = (description: string) =>
  ({ type: ['string', 'null'], description }) as const;
const title = { title: textOrNull('Its title.') };
const note = { note: textOrNull('Its note.') };
const size = (type: 'integer' | 'number' | 'string') => ({
  size: { type, description: 'Its size.' },
});
const listOf = (type: 'integer' | 'string') =>
  ({
    type: ['array', 'null'],
    description: 'Its parts.',
    items: { type },
  }) as const;

const fails = (error: unknown) => {
  assert.ok(error instanceof PipelineError, String(error));
  assert.match(String(error.errors[0]), /the upstream went away/);
  return true;
};

// The first five tests are the probes of the statements that this behavior
// rests on, which SQL Server decides: the MERGE that empties a column and
// outputs its old value, ALTER COLUMN to NULL, CREATE OR ALTER VIEW with fewer
// columns, the CHECK of a nested column over NULL, and a read as of a position.

test(
  'a run without a column leaves it in the raw table alone, NULL in each row that the run sends again and in the history as it was, and the source sends its values when it is back',
  { skip: emulation },
  async () => {
    await using copy = await scratch();
    await copy.run({
      properties: { ...title, ...note },
      messages: [
        item({ id: 'a', title: 'A', note: 'x' }),
        item({ id: 'b', title: 'B', note: 'y' }),
      ],
    });
    const before = await copy.newest();

    await copy.run({
      properties: title,
      messages: [item({ id: 'a', title: 'A' })],
    });
    const shown = await copy.columns('marts.items');
    const raw = await copy.query(
      'SELECT id, title, note FROM _warehouse.raw_items ORDER BY id',
    );
    await copy.run({
      properties: { ...title, ...note },
      messages: [item({ id: 'a', title: 'A', note: 'new' })],
    });

    assert.deepEqual(shown, ['id', 'title', 'loaded_at']);
    assert.deepEqual(raw, [
      { id: 'a', title: 'A', note: null },
      { id: 'b', title: 'B', note: 'y' },
    ]);
    assert.deepEqual(
      await copy.asOf(
        before,
        'SELECT id, title, note FROM marts.items ORDER BY id',
      ),
      [
        { id: 'a', title: 'A', note: 'x' },
        { id: 'b', title: 'B', note: 'y' },
      ],
    );
    assert.deepEqual(
      await copy.query('SELECT id, title, note FROM marts.items ORDER BY id'),
      [
        { id: 'a', title: 'A', note: 'new' },
        { id: 'b', title: 'B', note: 'y' },
      ],
    );
  },
);

test(
  'a primary key column that a host stops declaring takes a new row without a value, and the stored rows keep theirs',
  { skip: emulation },
  async () => {
    await using copy = await scratch();
    const properties = {
      code: { type: 'integer', description: 'Its code.' },
    } as const;
    await copy.run({
      properties,
      messages: [item({ id: 'a', code: 7 })],
      columns: (c) => [c.text('id'), c.integer('code').primaryKey()],
    });

    await copy.run({
      properties,
      messages: [item({ id: 'b', code: 8 })],
      columns: (c) => [c.text('id')],
    });

    assert.deepEqual(
      await copy.query('SELECT id, code FROM _warehouse.raw_items ORDER BY id'),
      [
        { id: 'a', code: '7' },
        { id: 'b', code: null },
      ],
    );
  },
);

test(
  'a host view over the reader view that reads a column the stream loses fails the copy with an error that names it, and the reader view stays as it was',
  { skip: emulation },
  async () => {
    await using copy = await scratch();
    await copy.run({
      properties: { ...title, ...note },
      messages: [item({ id: 'a', title: 'A', note: 'x' })],
    });
    await copy.query('CREATE VIEW dbo.notes AS SELECT note FROM marts.items');

    await assert.rejects(copy.run({ properties: title }), (error) => {
      assert.ok(error instanceof PipelineError, String(error));
      assert.match(
        String(error.errors[0]),
        /\[dbo\]\.\[notes\] reads \[_warehouse\]\.\[raw_items\] and does not fit its change: Invalid column name 'note'/,
      );
      return true;
    });

    assert.deepEqual(await copy.query('SELECT note FROM dbo.notes'), [
      { note: 'x' },
    ]);
    assert.deepEqual(copy.states, [null]);
  },
);

test(
  'a row whose list column is away takes NULL there when a run sends the row again',
  { skip: emulation },
  async () => {
    await using copy = await scratch();
    await copy.run({
      properties: { ...title, parts: listOf('integer') },
      messages: [item({ id: 'a', title: 'A', parts: [1] })],
    });

    await copy.run({
      properties: title,
      messages: [item({ id: 'a', title: 'changed' })],
    });

    assert.deepEqual(
      await copy.query('SELECT id, title, parts FROM _warehouse.raw_items'),
      [{ id: 'a', title: 'changed', parts: null }],
    );
  },
);

test(
  'a position taken while a column is away reads, once the column is back, the stored value of a row that no run sent meanwhile, and NULL for one that a run sent',
  { skip: emulation },
  async () => {
    await using copy = await scratch();
    await copy.run({
      properties: { ...title, ...note },
      messages: [
        item({ id: 'a', title: 'A', note: 'x' }),
        item({ id: 'b', title: 'B', note: 'y' }),
      ],
    });
    await copy.run({
      properties: title,
      messages: [item({ id: 'a', title: 'changed' })],
    });
    const away = await copy.newest();

    await copy.run({
      properties: { ...title, ...note },
      messages: [
        item({ id: 'a', title: 'changed', note: 'new' }),
        item({ id: 'b', title: 'B', note: 'new' }),
      ],
    });

    assert.deepEqual(
      await copy.asOf(
        away,
        'SELECT id, title, note FROM marts.items ORDER BY id',
      ),
      [
        { id: 'a', title: 'changed', note: null },
        { id: 'b', title: 'B', note: 'y' },
      ],
    );
  },
);

test(
  'a column that a stream loses for one run, which fails before it reads, is back with its values in the next run, which sends no row again',
  { skip: emulation },
  async () => {
    await using copy = await scratch();
    await copy.run({
      properties: { ...title, ...note },
      messages: [item({ id: 'a', title: 'A', note: 'x' })],
    });

    await assert.rejects(
      copy.run({ properties: title, fails: 'before its messages' }),
      fails,
    );
    const away = await copy.columns('marts.items');
    await copy.run({ properties: { ...title, ...note } });

    assert.deepEqual(away, ['id', 'title', 'loaded_at']);
    assert.deepEqual(
      await copy.query('SELECT id, title, note FROM marts.items'),
      [{ id: 'a', title: 'A', note: 'x' }],
    );
    assert.deepEqual(copy.states, [null, { read: 1 }, { read: 1 }]);
  },
);

test(
  'a column that comes back as null upstream is NULL in a row that changed while it was away',
  { skip: emulation },
  async () => {
    await using copy = await scratch();
    await copy.run({
      properties: { ...title, ...note },
      messages: [item({ id: 'a', title: 'A', note: 'x' })],
    });
    await copy.run({
      properties: title,
      messages: [item({ id: 'a', title: 'changed' })],
    });

    await copy.run({
      properties: { ...title, ...note },
      messages: [item({ id: 'a', title: 'changed', note: null })],
    });

    assert.deepEqual(
      await copy.query('SELECT id, title, note FROM marts.items'),
      [{ id: 'a', title: 'changed', note: null }],
    );
  },
);

test(
  'an append copy whose stream loses a column and has it again keeps the values of the old rows, and the rows loaded meanwhile are NULL',
  { skip: emulation },
  async () => {
    await using copy = await scratch();
    const destinationSyncMode = 'append';
    await copy.run({
      properties: note,
      messages: [item({ id: 'a', note: 'x' })],
      destinationSyncMode,
    });
    await copy.run({
      properties: {},
      messages: [item({ id: 'b' })],
      destinationSyncMode,
    });

    await copy.run({
      properties: note,
      messages: [item({ id: 'c', note: 'z' })],
      destinationSyncMode,
    });

    assert.deepEqual(
      await copy.query('SELECT id, note FROM marts.items ORDER BY id'),
      [
        { id: 'a', note: 'x' },
        { id: 'b', note: null },
        { id: 'c', note: 'z' },
      ],
    );
  },
);

test(
  'a column that comes back as another type is empty in the stored rows, refuses none of them, and expires the position before it left',
  { skip: emulation },
  async () => {
    await using copy = await scratch();
    await copy.run({
      properties: note,
      messages: [item({ id: 'a', note: 'x' }), item({ id: 'b', note: null })],
    });
    const before = await copy.newest();
    await copy.run({ properties: {} });

    await copy.run({
      properties: {
        note: { type: ['integer', 'null'], description: 'Its note.' },
      },
      messages: [item({ id: 'c', note: 3 })],
    });

    assert.deepEqual(
      await copy.query('SELECT id, note FROM marts.items ORDER BY id'),
      [
        { id: 'a', note: null },
        { id: 'b', note: null },
        { id: 'c', note: '3' },
      ],
    );
    assert.equal(
      await copy.asOf(before, 'SELECT id, note FROM marts.items'),
      'expired',
    );
    assert.deepEqual(copy.states, [null, { read: 1 }, { read: 2 }]);
  },
);

void test.each(
  [
    {
      again: 'as the same list has its values',
      to: listOf('integer'),
      parts: '[1]',
      shape: ['integer[]'],
    },
    {
      again: 'as a list of other items is empty and takes the new shape',
      to: listOf('string'),
      parts: null,
      shape: ['text[]'],
    },
    {
      again: 'as text is empty and has no shape',
      to: textOrNull('Its parts.'),
      parts: null,
      shape: [],
    },
  ],
  ({ again, to, parts, shape }) =>
    test(
      `a list that a stream loses keeps its shape while it is away, and one that comes back ${again}`,
      { skip: emulation },
      async () => {
        await using copy = await scratch();
        const shapes = async () =>
          (
            await copy.query(
              `SELECT [shape] FROM _warehouse._elt_shapes WHERE [table] = N'raw_items' AND [column] = N'parts'`,
            )
          ).map(({ shape }) => shape);
        await copy.run({
          properties: { parts: listOf('integer') },
          messages: [item({ id: 'a', parts: [1] })],
        });
        await copy.run({ properties: {} });
        const away = await shapes();

        await copy.run({ properties: { parts: to } });

        assert.deepEqual(away, ['integer[]']);
        assert.deepEqual(
          await copy.query('SELECT id, parts FROM marts.items'),
          [{ id: 'a', parts }],
        );
        assert.deepEqual(await shapes(), shape);
      },
    ),
);

test(
  'a column that a stream lost stays with its values when another column changes its type later',
  { skip: emulation },
  async () => {
    await using copy = await scratch();
    await copy.run({
      properties: { ...size('integer'), ...note },
      messages: [item({ id: 'a', size: 1, note: 'x' })],
    });
    await copy.run({ properties: size('integer') });

    await copy.run({ properties: size('number') });

    assert.deepEqual(
      await copy.query('SELECT id, size, note FROM _warehouse.raw_items'),
      [{ id: 'a', size: 1, note: 'x' }],
    );
    assert.deepEqual(await copy.columns('marts.items'), [
      'id',
      'size',
      'loaded_at',
    ]);
  },
);

test(
  'while a stream does not have a column, the reader view, the catalog and a read as of a position list exactly the columns of the stream',
  { skip: emulation },
  async () => {
    await using copy = await scratch();
    await copy.run({
      properties: { ...title, ...note },
      messages: [item({ id: 'a', title: 'A', note: 'x' })],
    });

    await copy.run({ properties: title });

    const shown = ['id', 'title', 'loaded_at'];
    const catalog = await copy.query(
      `SELECT name FROM marts.catalog WHERE kind = N'column' AND name LIKE N'items.%' ORDER BY name`,
    );
    const read = await copy.asOf(
      await copy.newest(),
      'SELECT * FROM marts.items',
    );
    if (read === 'expired') assert.fail('the newest position expired');
    assert.deepEqual(await copy.columns('marts.items'), shown);
    assert.deepEqual(catalog, [
      { name: 'items.id' },
      { name: 'items.loaded_at' },
      { name: 'items.title' },
    ]);
    assert.deepEqual(
      read.map((row) => Object.keys(row)),
      [shown],
    );
    assert.ok((await copy.columns('_warehouse.raw_items')).includes('note'));
  },
);

test(
  'an overwrite whose stream lost a column leaves the old table whole when it fails, and sheds the column when it succeeds',
  { skip: emulation },
  async () => {
    await using copy = await scratch();
    const destinationSyncMode = 'overwrite';
    await copy.run({
      properties: note,
      messages: [item({ id: 'a', note: 'x' })],
      destinationSyncMode,
    });

    await assert.rejects(
      copy.run({
        properties: {},
        messages: [item({ id: 'b' })],
        fails: 'after its messages',
        destinationSyncMode,
      }),
      fails,
    );
    const failed = await copy.query('SELECT id, note FROM marts.items');
    await copy.run({
      properties: {},
      messages: [item({ id: 'b' })],
      destinationSyncMode,
    });

    assert.deepEqual(failed, [{ id: 'a', note: 'x' }]);
    assert.deepEqual(await copy.query('SELECT id FROM marts.items'), [
      { id: 'b' },
    ]);
    assert.equal(
      (await copy.columns('_warehouse.raw_items')).includes('note'),
      false,
    );
  },
);

test(
  'a row that the first commit of a run replaces while a column is away reads with its old value at the position before, once the column is back',
  { skip: emulation },
  async () => {
    await using copy = await scratch();
    await copy.run({
      properties: { ...title, ...note },
      messages: [item({ id: 'a', title: 'A', note: 'x' })],
    });
    const before = await copy.newest();
    await copy.run({ properties: title });
    await copy.run({
      properties: title,
      messages: [item({ id: 'a', title: 'changed' })],
    });

    await copy.run({ properties: { ...title, ...note } });

    assert.deepEqual(
      await copy.asOf(before, 'SELECT id, title, note FROM marts.items'),
      [{ id: 'a', title: 'A', note: 'x' }],
    );
    assert.deepEqual(
      await copy.query('SELECT id, title, note FROM marts.items'),
      [{ id: 'a', title: 'changed', note: null }],
    );
  },
);

test(
  'a reload that a run left open starts over when the stream has lost a column since, and none of its rows remain',
  { skip: emulation },
  async () => {
    await using copy = await scratch();
    await copy.run({
      properties: note,
      messages: [item({ id: 'a', note: 'x' })],
    });
    await assert.rejects(
      copy.run({
        properties: note,
        messages: [
          { type: 'RESET', stream: 'items' },
          item({ id: 'leftover', note: 'y' }),
        ],
        fails: 'after its messages',
      }),
      fails,
    );

    await copy.run({ properties: {}, messages: [item({ id: 'b' })] });

    assert.deepEqual(await copy.query('SELECT id FROM marts.items'), [
      { id: 'b' },
    ]);
    assert.deepEqual(copy.states, [null, { read: 1 }, null]);
  },
);

test(
  'a stream that starts over while a column is away reloads its rows in place, and the history keeps their values of the column',
  { skip: emulation },
  async () => {
    await using copy = await scratch();
    await copy.run({
      properties: note,
      messages: [item({ id: 'a', note: 'x' }), item({ id: 'b', note: 'y' })],
    });
    const before = await copy.newest();
    await copy.run({ properties: {} });

    await copy.run({
      properties: {},
      messages: [{ type: 'RESET', stream: 'items' }, item({ id: 'a' })],
    });
    await copy.run({ properties: note });

    assert.deepEqual(await copy.query('SELECT id, note FROM marts.items'), [
      { id: 'a', note: null },
    ]);
    assert.deepEqual(
      await copy.asOf(before, 'SELECT id, note FROM marts.items ORDER BY id'),
      [
        { id: 'a', note: 'x' },
        { id: 'b', note: 'y' },
      ],
    );
  },
);

test(
  'a column whose type changes while the table has no reader view keeps its values, as a column that never left',
  { skip: emulation },
  async () => {
    await using copy = await scratch();
    await copy.run({
      properties: size('integer'),
      messages: [item({ id: 'a', size: 1 })],
    });
    await copy.query('DROP VIEW marts.items');

    await copy.run({ properties: size('number') });

    assert.deepEqual(await copy.query('SELECT id, size FROM marts.items'), [
      { id: 'a', size: 1 },
    ]);
  },
);

test(
  'a column that never left refuses a changed list over its stored values, in the run in which another column comes back',
  { skip: emulation },
  async () => {
    await using copy = await scratch();
    await copy.run({
      properties: { parts: listOf('integer'), ...note },
      messages: [item({ id: 'a', parts: [1], note: 'x' })],
    });
    await copy.run({ properties: { parts: listOf('integer') } });

    await assert.rejects(
      copy.run({ properties: { parts: listOf('string'), ...note } }),
      (error) => {
        assert.ok(error instanceof PipelineError, String(error));
        assert.ok(error.errors[0] instanceof StoredRowsRefusedError);
        assert.match(error.errors[0].message, /column parts is integer\[\]/);
        return true;
      },
    );

    assert.deepEqual(
      await copy.query('SELECT id, parts, note FROM _warehouse.raw_items'),
      [{ id: 'a', parts: '[1]', note: 'x' }],
    );
  },
);

void test.each(
  [
    {
      relation: 'reads no table',
      view: () => 'SELECT 1 AS one',
      then: 'the stream keeps its columns',
      properties: note,
    },
    {
      relation: 'reads no table',
      view: () => 'SELECT 1 AS one',
      then: 'the stream loses a column',
      properties: {},
    },
    {
      relation: 'shows a column that the table does not have',
      view: (history: string) =>
        `SELECT id, 1 AS one FROM _warehouse.raw_items UNION ALL SELECT id, 1 FROM _warehouse.${history}`,
      then: 'the stream keeps its columns',
      properties: note,
    },
    {
      relation: 'reads another table too',
      view: (history: string) =>
        `SELECT id, note FROM _warehouse.raw_items UNION ALL SELECT id, note FROM _warehouse.${history} WHERE EXISTS (SELECT 1 FROM _warehouse._elt_commits)`,
      then: 'the stream keeps its columns',
      properties: note,
    },
  ],
  ({ relation, view, then, properties }) =>
    test(
      `an overwrite refuses a view of the name of its reader view that ${relation}, since no load made it, when ${then}, and leaves it as it was`,
      { skip: emulation },
      async () => {
        await using copy = await scratch();
        const destinationSyncMode = 'overwrite';
        await copy.run({
          properties: note,
          messages: [item({ id: 'a', note: 'x' })],
          destinationSyncMode,
        });
        const [history] = await copy.query(
          "SELECT name FROM sys.tables WHERE name LIKE N'[_]elt[_]history[_]%'",
        );
        await copy.query('DROP VIEW marts.items');
        await copy.query(
          `CREATE VIEW marts.items AS ${view(String(history?.name))}`,
        );
        const definition = () =>
          copy.query(
            "SELECT OBJECT_DEFINITION(OBJECT_ID(N'marts.items', N'V')) AS text",
          );
        const made = await definition();

        await assert.rejects(
          copy.run({
            properties,
            messages: [item({ id: 'b' })],
            destinationSyncMode,
          }),
          (error) => {
            assert.ok(error instanceof PipelineError, String(error));
            assert.match(
              String(error.errors[0]),
              /\[marts\]\.\[items\] is not a view of exactly \[_warehouse\]\.\[raw_items\]/,
            );
            return true;
          },
        );

        assert.deepEqual(await definition(), made);
      },
    ),
);

void test.each(
  [
    {
      change: 'keeps its type',
      type: 'integer',
      away: false,
      stored: '1',
    },
    {
      change: 'changes its type',
      type: 'string',
      away: false,
      stored: '1',
    },
    {
      change: 'comes back as another type',
      type: 'string',
      away: true,
      stored: null,
    },
  ] as const,
  ({ change, type, away, stored }) =>
    test(
      `a field whose name changes only its case and that ${change} stays one column, which readers see under the new name`,
      { skip: emulation },
      async () => {
        await using copy = await scratch();
        await copy.run({
          properties: { Size: { type: 'integer', description: 'Its size.' } },
          messages: [item({ id: 'a', Size: 1 })],
        });
        if (away) await copy.run({ properties: {} });

        await copy.run({ properties: size(type) });

        const raw = await copy.columns('_warehouse.raw_items');
        assert.deepEqual(
          raw.filter((name) => name.toLowerCase() === 'size'),
          ['Size'],
        );
        assert.deepEqual(await copy.columns('marts.items'), [
          'id',
          'size',
          'loaded_at',
        ]);
        assert.deepEqual(await copy.query('SELECT id, size FROM marts.items'), [
          { id: 'a', size: stored },
        ]);
      },
    ),
);

test(
  'an overwrite whose field changes only the case of its name shows the new name, and the position before still reads the old row',
  { skip: emulation },
  async () => {
    await using copy = await scratch();
    const destinationSyncMode = 'overwrite';
    await copy.run({
      properties: { Size: { type: 'integer', description: 'Its size.' } },
      messages: [item({ id: 'a', Size: 1 })],
      destinationSyncMode,
    });
    const before = await copy.newest();

    await copy.run({
      properties: size('integer'),
      messages: [item({ id: 'b', size: 2 })],
      destinationSyncMode,
    });

    assert.deepEqual(await copy.columns('marts.items'), [
      'id',
      'size',
      'loaded_at',
    ]);
    assert.deepEqual(await copy.query('SELECT id, size FROM marts.items'), [
      { id: 'b', size: '2' },
    ]);
    assert.deepEqual(
      await copy.asOf(before, 'SELECT id, size FROM marts.items'),
      [{ id: 'a', size: '1' }],
    );
  },
);

test(
  'a reader view that a host dropped is back after the next load, which brings no row and finds the table as the stream needs it',
  { skip: emulation },
  async () => {
    await using copy = await scratch();
    await copy.run({
      properties: title,
      messages: [item({ id: 'a', title: 'A' })],
    });
    await copy.query('DROP VIEW marts.items');

    await copy.run({ properties: title });

    assert.deepEqual(await copy.columns('marts.items'), [
      'id',
      'title',
      'loaded_at',
    ]);
    assert.deepEqual(await copy.query('SELECT id, title FROM marts.items'), [
      { id: 'a', title: 'A' },
    ]);
  },
);

test(
  'a column that a host adds to the raw table stays, and a row that a load rewrites holds NULL there',
  { skip: emulation },
  async () => {
    await using copy = await scratch();
    await copy.run({
      properties: title,
      messages: [item({ id: 'a', title: 'A' }), item({ id: 'b', title: 'B' })],
    });
    await copy.query(
      'ALTER TABLE _warehouse.raw_items ADD mine nvarchar(50) NULL',
    );
    await copy.query("UPDATE _warehouse.raw_items SET mine = N'host'");

    await copy.run({
      properties: title,
      messages: [item({ id: 'a', title: 'changed' })],
    });

    assert.deepEqual(
      await copy.query(
        'SELECT id, title, mine FROM _warehouse.raw_items ORDER BY id',
      ),
      [
        { id: 'a', title: 'changed', mine: null },
        { id: 'b', title: 'B', mine: 'host' },
      ],
    );
    const [history] = await copy.query(
      "SELECT name FROM sys.tables WHERE name LIKE N'[_]elt[_]history[_]%'",
    );
    assert.deepEqual(
      await copy.query(
        `SELECT id, title, mine FROM _warehouse.[${String(history?.name)}]`,
      ),
      [{ id: 'a', title: 'A', mine: 'host' }],
    );
    assert.deepEqual(await copy.columns('marts.items'), [
      'id',
      'title',
      'loaded_at',
    ]);
  },
);

test(
  'a column of the raw table whose value the engine computes is not a kept column, and no load writes to it',
  { skip: emulation },
  async () => {
    await using copy = await scratch();
    await copy.run({
      properties: { ...title, ...note },
      messages: [item({ id: 'a', title: 'a', note: 'x' })],
    });
    await copy.query(
      'ALTER TABLE _warehouse.raw_items ADD up AS UPPER(title), stamp rowversion',
    );

    // The run loses note, so it changes the table before it loads the rows.
    await copy.run({
      properties: title,
      messages: [
        item({ id: 'a', title: 'changed' }),
        item({ id: 'b', title: 'b' }),
      ],
    });

    assert.deepEqual(
      await copy.query(
        'SELECT id, title, note, up, IIF(stamp IS NULL, 0, 1) AS stamped FROM _warehouse.raw_items ORDER BY id',
      ),
      [
        { id: 'a', title: 'changed', note: null, up: 'CHANGED', stamped: 1 },
        { id: 'b', title: 'b', note: null, up: 'B', stamped: 1 },
      ],
    );
  },
);

test(
  "a view of the reader view's name that a host made over the raw table is refused, and nothing is emptied",
  { skip: emulation },
  async () => {
    await using copy = await scratch();
    await copy.run({
      properties: { ...title, ...note },
      messages: [item({ id: 'a', title: 'A', note: 'x' })],
    });
    await copy.query('DROP VIEW marts.items');
    await copy.query(
      "CREATE VIEW marts.items AS SELECT id, title FROM _warehouse.raw_items WHERE title <> N'secret'",
    );

    // The view shows no note, whose type the run changes.
    await assert.rejects(
      copy.run({
        properties: {
          ...title,
          note: { type: ['integer', 'null'], description: 'Its note.' },
        },
        messages: [item({ id: 'b', title: 'B', note: 3 })],
      }),
      (error) => {
        assert.ok(error instanceof PipelineError, String(error));
        assert.match(String(error.errors[0]), /is not a view of exactly/);
        return true;
      },
    );

    assert.deepEqual(
      await copy.query('SELECT id, title, note FROM _warehouse.raw_items'),
      [{ id: 'a', title: 'A', note: 'x' }],
    );
    assert.deepEqual(await copy.columns('marts.items'), ['id', 'title']);
  },
);

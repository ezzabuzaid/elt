import assert from 'node:assert/strict';
import { once } from 'node:events';
import { connect, createServer } from 'node:net';

import { test } from '@testrig/parameterized';
import { SqlServer } from '@testrig/sqlserver';
import { SemaphoreSlim } from '@zukhruf/async';
import type { SqlServerQueryable } from '@zukhruf/sql/sqlserver';

import {
  CompositeDataset,
  Connection,
  Copy,
  type DeclaredDataset,
  type FailureType,
  IterableSource,
  type LoadedRow,
  Pipeline,
  UniformRule,
} from '@eltjs/elt';
import { SqlServerDatabase } from '@eltjs/sdk-microsoft-sql-server';

import {
  ComputedDataset,
  SqlServerDestination,
  type SqlServerLogin,
  SqlServerSyncHistory,
  type SqlServerTable,
  View,
  warehouse as declaration,
  readDerivedStatus,
} from './index.ts';
import { passwordLogin } from './testing/password-login.ts';

const sqlServer = new SqlServer({ environment: process.env });

const emulation = await SqlServer.emulation({ environment: process.env });

// A database of its own for one test, which keeps row versions for readers,
// with the warehouse that a host applies before the first load.
async function scratch() {
  await using stack = new AsyncDisposableStack();
  const database = stack.use(await sqlServer.database());
  const login = passwordLogin(database.config);
  const admin = stack.use(new SqlServerDatabase(login).dataSource());
  await admin.query(
    `ALTER DATABASE [${database.database}] SET ALLOW_SNAPSHOT_ISOLATION ON; ALTER DATABASE [${database.database}] SET READ_COMMITTED_SNAPSHOT ON WITH ROLLBACK IMMEDIATE`,
    {},
  );
  await declaration.apply(admin, { rows: 'keep' });
  const resources = stack.move();
  return {
    login,
    admin,
    name: database.database,
    address: database.config,
    // A login of the server with no permission in the database.
    newLogin: () => database.login(),
    rows: async (sql: string) =>
      (await admin.query(sql, {})).map((row) => ({ ...row })),
    [Symbol.asyncDispose]: () => resources.disposeAsync(),
  };
}

// Runs a statement that must be the only one of its batch.
const make = (queryable: SqlServerQueryable, statement: string) =>
  queryable.query('EXEC sys.sp_executesql @statement', { statement });

const text = {
  text: { type: 'text', description: 'The text of the row.' },
} as const;

// Gives the text of a row back, and records in calls each call under its name.
class Keep extends UniformRule<string, typeof text, readonly ['id', 'text']> {
  override readonly key = { name: 'id', description: 'Note id.' };
  override readonly output = text;
  override readonly batch = 100;
  override readonly concurrency = 1;
  override readonly reads = ['id', 'text'] as const;
  readonly #name: string;
  readonly #calls: string[];

  constructor(name: string, calls: string[]) {
    super();
    this.#name = name;
    this.#calls = calls;
  }

  override read(row: LoadedRow<'id' | 'text'>) {
    return { key: String(row.id), input: String(row.text) };
  }

  override async madeBy() {
    return 'keep-v1';
  }

  override async compute(inputs: readonly string[]) {
    this.#calls.push(this.#name);
    return inputs.map((input) => ({ value: { text: input } }));
  }
}

// Some derived datasets that the pipeline refreshes as one.
class Together extends CompositeDataset<SqlServerTable> {
  readonly name: string;
  readonly members: CompositeDataset<SqlServerTable>['members'];

  constructor(
    name: string,
    members: CompositeDataset<SqlServerTable>['members'],
  ) {
    super();
    this.name = name;
    this.members = members;
  }
}

// The declarations of a pipeline that loads the notes, one until the test
// adds more, into the database of login.
function warehouse(login: SqlServerLogin) {
  const destination = new SqlServerDestination({ login });
  const notes = destination.table('notes');
  const loaded = new Map([['n1', 'old']]);
  const source = new IterableSource({
    identity: 'notes',
    streams: {
      notes: {
        description: 'The notes of the test.',
        jsonSchema: {
          type: 'object',
          description: 'A note.',
          properties: {
            id: { type: 'string', description: 'Note id.' },
            text: { type: 'string', description: 'What the note says.' },
          },
          required: ['id', 'text'],
        },
        primaryKey: ['id'],
        snapshot: () => [...loaded].map(([id, said]) => ({ id, text: said })),
      },
    },
  });
  const calls: string[] = [];
  return {
    loaded,
    notes,
    calls,
    view: (
      name: string,
      sql: string,
      columns: Readonly<Record<string, string>> = {
        id: 'Note id.',
        text: 'What the note says.',
      },
      into = destination,
    ) =>
      new View({
        into,
        name,
        description: `The view ${name}.`,
        columns,
        sql,
      }),
    computed: (name: string, from: SqlServerTable | View) =>
      new ComputedDataset({
        into: destination,
        name,
        description: `The computed dataset ${name}.`,
        from: [from],
        compute: new Keep(name, calls),
      }),
    pipeline: (derived: readonly DeclaredDataset<SqlServerTable>[]) =>
      new Pipeline({
        clock: globalThis,
        history: new SqlServerSyncHistory({ login }),
        connections: [
          new Connection({
            name: 'notes',
            source,
            destination,
            steps: [new Copy(source.streams.notes, notes)],
          }),
        ],
        derived,
        admission: new SemaphoreSlim(1),
      }),
  };
}

test(
  'datasets listed in reverse refresh each after the one it reads: the first run makes all of them, and one run brings the last one up to date with a changed row',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const { loaded, notes, view, computed, pipeline } = warehouse(
      database.login,
    );
    const firstView = view('first_view', 'SELECT id, text FROM first');
    const secondView = view('second_view', 'SELECT id, text FROM second');
    const derived = pipeline([
      view('third_view', 'SELECT id, text FROM third'),
      computed('third', secondView),
      secondView,
      computed('second', firstView),
      firstView,
      computed('first', notes),
    ]);

    await derived.run();
    const made = await database.rows('SELECT id, text FROM marts.third_view');
    loaded.set('n1', 'new');
    await derived.run();

    assert.deepEqual(made, [{ id: 'n1', text: 'old' }]);
    assert.deepEqual(
      await database.rows('SELECT id, text FROM marts.third_view'),
      [{ id: 'n1', text: 'new' }],
    );
  },
);

void test.each(
  [
    ['on a new database', () => [], "Invalid object name 'right_view'."],
    [
      'on a database that holds both',
      ({ view }: ReturnType<typeof warehouse>) => [
        view('left_view', 'SELECT id, text FROM notes'),
        view('right_view', 'SELECT id, text FROM left_view'),
      ],
      'The statement terminated. The maximum recursion 100 has been exhausted before statement completion.',
    ],
  ] as const,
  ([where, held, refusal]) =>
    test(
      `two views that read each other ${where} fail the run with the error of the store and the names of the circle, and a dataset beside them refreshes`,
      { skip: emulation },
      async () => {
        await using database = await scratch();
        const declared = warehouse(database.login);
        const { loaded, notes, view, computed, pipeline } = declared;
        await pipeline(held(declared)).run();
        loaded.set('n1', 'new');

        await assert.rejects(
          pipeline([
            view('left_view', 'SELECT id, text FROM right_view'),
            view('right_view', 'SELECT id, text FROM left_view'),
            computed('beside', notes),
          ]).run(),
          {
            name: 'DerivedDatasetError',
            dataset: 'left_view',
            message: `Derived dataset left_view failed: ${refusal} The datasets read each other in a circle: left_view -> right_view -> left_view`,
          },
        );

        assert.deepEqual(
          await database.rows('SELECT id, text FROM marts.beside'),
          [{ id: 'n1', text: 'new' }],
        );
      },
    ),
);

void test.each(
  [
    ['from the lowest', [0, 1, 2]],
    ['from the highest', [2, 1, 0]],
  ] as const,
  ([listing, order]) =>
    test(
      `views that all change in one update, each to read a column that the stored one below it does not have yet, are up to date after one run, listed ${listing}`,
      { skip: emulation },
      async () => {
        await using database = await scratch();
        const { view, pipeline } = warehouse(database.login);
        const id = { id: 'Note id.' };
        const listed = (views: readonly View[]) =>
          pipeline(order.flatMap((index) => views[index] ?? []));
        await pipeline([
          view('low', 'SELECT id FROM notes', id),
          view('middle', 'SELECT id FROM low', id),
          view('high', 'SELECT id FROM middle', id),
        ]).run();

        await listed([
          view('low', 'SELECT id, text FROM notes'),
          view('middle', 'SELECT id, text FROM low'),
          view('high', 'SELECT id, text FROM middle'),
        ]).run();

        assert.deepEqual(
          await database.rows('SELECT id, text FROM marts.high'),
          [{ id: 'n1', text: 'old' }],
        );
      },
    ),
);

test(
  'a view that reads a member of a composite, listed before it, refreshes after the composite once the composite was made',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const { loaded, notes, calls, view, computed, pipeline } = warehouse(
      database.login,
    );
    const outside = view('outside', 'SELECT id, text FROM member_view');
    const together = new Together('together', [
      computed('member', notes),
      view('member_view', 'SELECT id, text FROM _warehouse.raw_member'),
    ]);
    await pipeline([together]).run();
    calls.length = 0;
    loaded.set('n1', 'new');
    const between = view('between', 'SELECT id, text FROM middle');

    await pipeline([
      computed('last', between),
      between,
      computed('middle', outside),
      outside,
      together,
    ]).run();

    assert.deepEqual(calls, ['member', 'middle', 'last']);
    assert.deepEqual(await database.rows('SELECT id, text FROM marts.last'), [
      { id: 'n1', text: 'new' },
    ]);
  },
);

void test.each(
  [
    ['a bare name', 'notes'],
    ['a name with its schema', 'marts.notes'],
  ] as const,
  ([name, from]) =>
    test(
      `a CTE with the name of another dataset, over ${name}, is no read of that dataset, which reads the view of the CTE`,
      { skip: emulation },
      async () => {
        await using database = await scratch();
        const { view, pipeline } = warehouse(database.login);

        await pipeline([
          view('top_view', 'SELECT id, text FROM over_view'),
          view('over_view', 'SELECT id, text FROM other'),
          view('other', 'SELECT id, text FROM shadowing'),
          view(
            'shadowing',
            `WITH other AS (SELECT id, text FROM ${from}) SELECT id, text FROM other`,
          ),
        ]).run();

        assert.deepEqual(
          await database.rows('SELECT id, text FROM marts.top_view'),
          [{ id: 'n1', text: 'old' }],
        );
      },
    ),
);

void test.each(
  [
    ['a name in another case', 'Base', 'SELECT id, text FROM MARTS.[bASE]'],
    [
      'a name with its schema in a CTE with the name of the dataset',
      'base',
      'WITH base AS (SELECT id, text FROM marts.base) SELECT id, text FROM base',
    ],
    [
      'the raw table of a dataset',
      'base',
      'SELECT id, text FROM _warehouse.raw_base',
    ],
    [
      'a subquery that gives no column',
      'base',
      "SELECT 'n1' AS id, (SELECT max(text) FROM base) AS text WHERE EXISTS (SELECT 1 AS one FROM base)",
    ],
  ] as const,
  ([name, dataset, sql]) =>
    test(
      `${name} reads the dataset, which refreshes first`,
      { skip: emulation },
      async () => {
        await using database = await scratch();
        const { loaded, notes, calls, view, computed, pipeline } = warehouse(
          database.login,
        );
        const reader = view('reader', sql);
        const derived = pipeline([
          view('last_view', 'SELECT id, text FROM last'),
          computed('last', reader),
          reader,
          computed(dataset, notes),
        ]);

        await derived.run();
        const first = calls.splice(0);
        loaded.set('n1', 'new');
        await derived.run();

        assert.deepEqual(first, [dataset, 'last']);
        assert.deepEqual(calls, [dataset, 'last']);
        assert.deepEqual(
          await database.rows('SELECT id, text FROM marts.last_view'),
          [{ id: 'n1', text: 'new' }],
        );
      },
    ),
);

test(
  'while a relation that a view reads is not there, the view names the dataset that makes it, whatever the case of its name',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const { notes, view, computed } = warehouse(database.login);
    const base = computed('Base', notes);

    assert.deepEqual(
      await view('reader', 'SELECT id, text FROM bASE').reads({
        among: [base],
      }),
      { kind: 'missing', maker: base },
    );
  },
);

test(
  'a view of another database is no read of a view that reads a table of the same name, nor the other way around, where both would be a circle',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    await using another = await scratch();
    const { view, pipeline } = warehouse(database.login);
    const other = warehouse(another.login);
    await another.rows("SELECT N'x' AS id, N'other' AS text INTO marts.low");

    await pipeline([
      view('top_view', 'SELECT id, text FROM over_view'),
      view('over_view', 'SELECT id, text FROM low'),
      view('low', 'SELECT id, text FROM notes'),
      other.view('notes', 'SELECT id, text FROM low'),
    ]).run();

    assert.deepEqual(
      await database.rows('SELECT id, text FROM marts.top_view'),
      [{ id: 'n1', text: 'old' }],
    );
    assert.deepEqual(await another.rows('SELECT id, text FROM marts.notes'), [
      { id: 'x', text: 'other' },
    ]);
  },
);

test(
  'a question about a view waits for no load that changes a relation of its SQL, and the view tells once the load ended',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const { notes, view, computed, pipeline } = warehouse(database.login);
    const base = computed('base', notes);
    await pipeline([base]).run();
    const joined = view(
      'joined',
      'SELECT base.id, base.text FROM notes JOIN base ON base.id = notes.id',
    );

    // The load ends only after the answer.
    const during = await database.admin.transaction(async (load) => {
      await load.query("EXEC sys.sp_refreshview N'marts.base'", {});
      return await joined.reads({ among: [base] });
    });

    assert.deepEqual(during, { kind: 'unknown' });
    const after = await joined.reads({ among: [base] });
    assert.deepEqual(
      after.kind === 'known' && { ...after, names: after.names?.toSorted() },
      {
        kind: 'known',
        datasets: [base],
        names: [
          '_warehouse._elt_history_4df6839324e431fcb95617738fb4ba0d8e792452',
          '_warehouse.raw_notes',
          'marts.base',
          'marts.notes',
        ],
      },
    );
  },
);

test(
  'a view that the host made and the pipeline does not declare counts as the datasets that it reads, down to the first one',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const { notes, view, computed, pipeline } = warehouse(database.login);
    const base = computed('base', notes);
    const low = view('low', 'SELECT id, text FROM base');
    await pipeline([base, low]).run();
    await make(
      database.admin,
      'CREATE VIEW marts.of_host AS SELECT id, text FROM marts.low',
    );
    await make(
      database.admin,
      'CREATE VIEW marts.over_it AS SELECT id, text FROM marts.of_host',
    );
    const reader = view('reader', 'SELECT id, text FROM over_it');

    assert.deepEqual(await reader.reads({ among: [base, low, reader] }), {
      kind: 'known',
      names: ['marts.over_it', 'marts.of_host', 'marts.low'],
      datasets: [low],
    });
  },
);

void test.each(
  [
    [
      'an inline function that reads it',
      'SELECT id, text FROM listed()',
      ['marts.listed', 'marts.base'],
    ],
    [
      'a function of statements that reads it',
      'SELECT id, text FROM filled()',
      ['marts.filled', 'marts.base'],
    ],
    [
      'a function that calls a function that reads it',
      "SELECT 'n1' AS id, marts.latest() AS text",
      ['marts.latest', 'marts.filled', 'marts.base'],
    ],
    [
      'a function that reads it, below a view that the pipeline does not declare',
      'SELECT id, text FROM of_host',
      ['marts.of_host', 'marts.listed', 'marts.base'],
    ],
  ] as const,
  ([through, sql, names]) =>
    test(
      `a view reads a dataset through ${through}`,
      { skip: emulation },
      async () => {
        await using database = await scratch();
        const { notes, view, computed, pipeline } = warehouse(database.login);
        const base = computed('base', notes);
        await pipeline([base]).run();
        for (const statement of [
          'CREATE FUNCTION marts.listed() RETURNS TABLE AS RETURN SELECT id, text FROM marts.base',
          'CREATE FUNCTION marts.filled() RETURNS @rows TABLE (id nvarchar(50), text nvarchar(max)) AS BEGIN INSERT @rows SELECT id, text FROM marts.base; RETURN END',
          'CREATE FUNCTION marts.latest() RETURNS nvarchar(max) AS BEGIN RETURN (SELECT max(text) FROM marts.filled()) END',
          'CREATE VIEW marts.of_host AS SELECT id, text FROM marts.listed()',
        ])
          await make(database.admin, statement);

        assert.deepEqual(await view('reader', sql).reads({ among: [base] }), {
          kind: 'known',
          names,
          datasets: [base],
        });
      },
    ),
);

void test.each(
  [
    ['a synonym', () => 'SELECT id, text FROM alias_of_base'],
    [
      'a synonym, below a view that the pipeline does not declare',
      () => 'SELECT id, text FROM of_host',
    ],
    [
      'another database',
      (other: string) => `SELECT id, text FROM [${other}].marts.base`,
    ],
    [
      'a function whose text is encrypted',
      () => 'SELECT id, text FROM encrypted()',
    ],
    [
      'a computed column of a table of the host',
      () => 'SELECT id, text FROM of_column',
    ],
    [
      'a security policy of a table of the host',
      () => 'SELECT id, id AS text FROM of_policy',
    ],
  ] as const,
  ([through, sql]) =>
    test(
      `a view that reads a dataset through ${through} tells that it cannot tell`,
      { skip: emulation },
      async () => {
        await using database = await scratch();
        await using another = await scratch();
        const { notes, view, computed, pipeline } = warehouse(database.login);
        const base = computed('base', notes);
        await pipeline([base]).run();
        await another.rows(
          "SELECT N'x' AS id, N'other' AS text INTO marts.base",
        );
        for (const statement of [
          'CREATE SYNONYM marts.alias_of_base FOR marts.base',
          'CREATE VIEW marts.of_host AS SELECT id, text FROM marts.alias_of_base',
          'CREATE FUNCTION marts.encrypted() RETURNS TABLE WITH ENCRYPTION AS RETURN SELECT id, text FROM marts.base',
          'CREATE FUNCTION marts.newest() RETURNS nvarchar(max) AS BEGIN RETURN (SELECT max(text) FROM marts.base) END',
          'CREATE TABLE marts.of_column (id nvarchar(400), text AS marts.newest())',
          'CREATE FUNCTION marts.allowed(@id nvarchar(400)) RETURNS TABLE WITH SCHEMABINDING AS RETURN SELECT 1 AS yes FROM _warehouse.raw_base WHERE id = @id',
          'CREATE TABLE marts.of_policy (id nvarchar(400))',
          'CREATE SECURITY POLICY marts.only_allowed ADD FILTER PREDICATE marts.allowed(id) ON marts.of_policy',
        ])
          await make(database.admin, statement);

        assert.deepEqual(
          await view('reader', sql(another.name)).reads({ among: [base] }),
          { kind: 'unknown' },
        );
      },
    ),
);

test(
  'a bare name that finds a table of dbo, while the dataset of that name was not made yet, cannot tell, and it tells the dataset once that was made',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const { notes, view, computed, pipeline } = warehouse(database.login);
    const base = computed('base', notes);
    const reader = view('reader', 'SELECT id, text FROM base');
    await make(
      database.admin,
      "SELECT N'n1' AS id, N'legacy' AS text INTO dbo.base",
    );

    const before = await reader.reads({ among: [base] });
    await pipeline([base]).run();

    assert.deepEqual(before, { kind: 'unknown' });
    assert.deepEqual(await reader.reads({ among: [base] }), {
      kind: 'known',
      names: ['marts.base'],
      datasets: [base],
    });
  },
);

test(
  'a login that may only make views in marts and read them tells what its view reads, and cannot tell what is below a view whose text it cannot see',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const { notes, computed, pipeline } = warehouse(database.login);
    const base = computed('base', notes);
    await pipeline([base]).run();
    await make(database.admin, 'CREATE SCHEMA of_host');
    await make(
      database.admin,
      'CREATE VIEW of_host.hidden AS SELECT id, text FROM marts.base',
    );
    const { user, password } = await database.newLogin();
    await database.admin.query(
      `GRANT CREATE VIEW TO [${user}]; GRANT ALTER, SELECT ON SCHEMA::marts TO [${user}]; GRANT SELECT ON SCHEMA::of_host TO [${user}]`,
      {},
    );
    const loader = warehouse({
      ...database.login,
      signIn: { kind: 'password', user, password },
    });
    const among = [loader.computed('base', loader.notes)];

    assert.deepEqual(
      await loader.view('reader', 'SELECT id, text FROM base').reads({ among }),
      { kind: 'known', names: ['marts.base'], datasets: among },
    );
    assert.deepEqual(
      await loader
        .view('reader', 'SELECT id, text FROM of_host.hidden')
        .reads({ among }),
      { kind: 'unknown' },
    );
  },
);

test(
  'a view whose server refuses its login fails alone and by name, and the dataset after it refreshes',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const { notes, computed, pipeline } = warehouse(database.login);

    await assert.rejects(
      pipeline([
        warehouse({
          ...database.login,
          signIn: {
            kind: 'password',
            user: 'sa',
            password: 'not the password',
          },
        }).view('refused', 'SELECT 1 AS id, 2 AS text'),
        computed('beside', notes),
      ]).run(),
      { name: 'DerivedDatasetError', dataset: 'refused' },
    );

    assert.deepEqual(await database.rows('SELECT id, text FROM marts.beside'), [
      { id: 'n1', text: 'old' },
    ]);
  },
);

// A TCP hop to the server at an address, which ends each connection at once while
// down is set, and counts them.
async function hopTo({
  server,
  port,
}: {
  readonly server: string;
  readonly port: number;
}) {
  const hop = { down: true, refused: 0 };
  const listener = createServer((socket) => {
    if (hop.down) {
      hop.refused += 1;
      socket.destroy();
      return;
    }
    const upstream = connect({ host: server, port });
    socket.on('error', () => {
      upstream.destroy();
    });
    upstream.on('error', () => {
      socket.destroy();
    });
    socket.pipe(upstream).pipe(socket);
  }).listen(0, '127.0.0.1');
  await once(listener, 'listening');
  const address = listener.address();
  if (address === null || typeof address === 'string')
    assert.fail('the hop listens on no port');
  return Object.assign(hop, {
    port: address.port,
    [Symbol.asyncDispose]: () => listener[Symbol.asyncDispose](),
  });
}

test(
  'while the server of three views cannot be reached, one question tries it beside their three refreshes, and once it answers they refresh in the order of what they read',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    await using hop = await hopTo(database.address);
    const { view, pipeline } = warehouse(database.login);
    // Aborts once each view failed, so the run does not wait for its retries.
    const stop = new AbortController();
    let failures = 0;
    let refused = 0;
    const into = new (class extends SqlServerDestination {
      override failureType(error: unknown): FailureType {
        if (++failures === 3) {
          refused = hop.refused;
          stop.abort();
        }
        return super.failureType(error);
      }
    })({ login: { ...database.login, server: '127.0.0.1', port: hop.port } });
    const views = pipeline([
      view('high', 'SELECT id, text FROM middle', undefined, into),
      view('middle', 'SELECT id, text FROM low', undefined, into),
      view('low', 'SELECT id, text FROM notes', undefined, into),
    ]);

    await assert.rejects(views.run({ signal: stop.signal }), {
      name: 'DerivedDatasetsError',
    });
    hop.down = false;
    await views.run();

    assert.equal(refused, 4);
    assert.deepEqual(await database.rows('SELECT id, text FROM marts.high'), [
      { id: 'n1', text: 'old' },
    ]);
  },
);

test(
  'datasets below a view that fails keep their rows and tell that they were skipped by it, and are up to date after the run that recovers it',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const { loaded, view, computed, pipeline } = warehouse(database.login);
    const base = (text: string) =>
      view('base', `SELECT id, ${text} AS text FROM notes`);
    const over = view('over_base', 'SELECT id, text FROM base');
    const kept = computed('kept', over);
    const top = view('last', 'SELECT id, text FROM kept');
    const run = (text: string) => pipeline([base(text), over, kept, top]).run();
    const below = async () => ({
      top: await database.rows('SELECT text FROM marts.last'),
      status: await database.rows(
        `SELECT dataset, state, skipped_by, error, inputs, as_of FROM marts.derived_status WHERE dataset <> 'marts.base' ORDER BY dataset`,
      ),
    });
    await run('text');
    const before = await below();

    loaded.set('n1', 'new');
    await assert.rejects(run('no_such_column'), {
      name: 'DerivedDatasetError',
      dataset: 'base',
    });
    const skipped = await below();
    const read = await readDerivedStatus(database.login);
    await run('text');
    const after = await below();

    assert.deepEqual(before.top, [{ text: 'old' }]);
    assert.deepEqual(skipped, {
      top: before.top,
      status: before.status.map((row) => ({
        ...row,
        state: 'skipped',
        skipped_by: 'base',
      })),
    });
    assert.deepEqual(
      read.datasets.map((status) => [
        status.dataset,
        status.state,
        status.state === 'skipped' ? status.skippedBy : null,
      ]),
      [
        ['marts.base', 'failed', null],
        ['marts.kept', 'skipped', 'base'],
        ['marts.last', 'skipped', 'base'],
        ['marts.over_base', 'skipped', 'base'],
      ],
    );
    assert.deepEqual(
      {
        top: after.top,
        status: after.status.map(({ state, skipped_by }) => [
          state,
          skipped_by,
        ]),
      },
      {
        top: [{ text: 'new' }],
        status: [
          ['current', null],
          ['current', null],
          ['current', null],
        ],
      },
    );
  },
);

import assert from 'node:assert/strict';

import { SemaphoreSlim } from '@zukhruf/async';
import { test } from '@zukhruf/parameterized-test';
import { Postgres } from '@zukhruf/testing/postgres';
import postgres from 'postgres';

import {
  CompositeDataset,
  Connection,
  Copy,
  type DeclaredDataset,
  IterableSource,
  type LoadedRow,
  Pipeline,
  UniformRule,
} from '@eltjs/elt';

import {
  ComputedDataset,
  PostgresDestination,
  PostgresSyncHistory,
  type PostgresTable,
  View,
  readDerivedStatus,
} from './index.ts';
import { warehouseDatabases } from './testing/warehouse-databases.ts';

const databases = warehouseDatabases(
  new Postgres({ environment: process.env }),
);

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
class Together extends CompositeDataset<PostgresTable> {
  readonly name: string;
  readonly members: CompositeDataset<PostgresTable>['members'];

  constructor(
    name: string,
    members: CompositeDataset<PostgresTable>['members'],
  ) {
    super();
    this.name = name;
    this.members = members;
  }
}

// The declarations of a pipeline that loads the notes, one until the test
// adds more, into the database of url.
function warehouse(url: string) {
  const destination = new PostgresDestination({ url });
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
    ) =>
      new View({
        into: destination,
        name,
        description: `The view ${name}.`,
        columns,
        sql,
      }),
    computed: (name: string, from: PostgresTable | View) =>
      new ComputedDataset({
        into: destination,
        name,
        description: `The computed dataset ${name}.`,
        from: [from],
        compute: new Keep(name, calls),
      }),
    pipeline: (derived: readonly DeclaredDataset<PostgresTable>[]) =>
      new Pipeline({
        clock: globalThis,
        history: new PostgresSyncHistory({ url }),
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

async function rows(
  url: string,
  sql: string,
): Promise<Record<string, unknown>[]> {
  await using client = postgres(url, { max: 1, onnotice: () => {} });
  return (await client.unsafe(sql)).map((row) => Object.assign({}, row));
}

test('datasets listed in reverse refresh each after the one it reads: the first run makes all of them, and one run brings the last one up to date with a changed row', async () => {
  await using database = await databases.database();
  const url = database.connectionString;
  const { loaded, notes, view, computed, pipeline } = warehouse(url);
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
  const made = await rows(url, 'SELECT id, text FROM marts.third_view');
  loaded.set('n1', 'new');
  await derived.run();

  assert.deepEqual(made, [{ id: 'n1', text: 'old' }]);
  assert.deepEqual(await rows(url, 'SELECT id, text FROM marts.third_view'), [
    { id: 'n1', text: 'new' },
  ]);
});

void test.each(
  [
    ['on a new database', () => []],
    [
      'on a database that holds both',
      ({ view }: ReturnType<typeof warehouse>) => [
        view('left_view', 'SELECT id, text FROM notes'),
        view('right_view', 'SELECT id, text FROM left_view'),
      ],
    ],
  ] as const,
  ([where, held]) =>
    test(`two views that read each other ${where} fail the run with the error of the store and the names of the circle, and a dataset beside them refreshes`, async () => {
      await using database = await databases.database();
      const url = database.connectionString;
      const declared = warehouse(url);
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
          message:
            'Derived dataset left_view failed: relation "right_view" does not exist. The datasets read each other in a circle: left_view -> right_view -> left_view',
        },
      );

      assert.deepEqual(await rows(url, 'SELECT id, text FROM marts.beside'), [
        { id: 'n1', text: 'new' },
      ]);
    }),
);

void test.each(
  [
    ['from the lowest', [0, 1, 2]],
    ['from the highest', [2, 1, 0]],
  ] as const,
  ([listing, order]) =>
    test(`views that all change in one update, each to read a column that the stored one below it does not have yet, are up to date after one run, listed ${listing}`, async () => {
      await using database = await databases.database();
      const url = database.connectionString;
      const { view, pipeline } = warehouse(url);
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

      assert.deepEqual(await rows(url, 'SELECT id, text FROM marts.high'), [
        { id: 'n1', text: 'old' },
      ]);
    }),
);

test('a view that reads a member of a composite, listed before it, refreshes after the composite once the composite was made', async () => {
  await using database = await databases.database();
  const url = database.connectionString;
  const { loaded, notes, calls, view, computed, pipeline } = warehouse(url);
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
  assert.deepEqual(await rows(url, 'SELECT id, text FROM marts.last'), [
    { id: 'n1', text: 'new' },
  ]);
});

void test.each(
  [
    ['a bare name', 'notes'],
    ['a name with its schema', 'marts.notes'],
  ] as const,
  ([name, from]) =>
    test(`a CTE with the name of another dataset, over ${name}, is no read of that dataset, which reads the view of the CTE`, async () => {
      await using database = await databases.database();
      const url = database.connectionString;
      const { view, pipeline } = warehouse(url);

      await pipeline([
        view('top', 'SELECT id, text FROM over'),
        view('over', 'SELECT id, text FROM other'),
        view('other', 'SELECT id, text FROM shadowing'),
        view(
          'shadowing',
          `WITH other AS (SELECT id, text FROM ${from}) SELECT id, text FROM other`,
        ),
      ]).run();

      assert.deepEqual(await rows(url, 'SELECT id, text FROM marts.top'), [
        { id: 'n1', text: 'old' },
      ]);
    }),
);

void test.each(
  [
    ['a quoted name with capitals', 'Base', 'SELECT id, text FROM "Base"'],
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
      "SELECT 'n1' AS id, (SELECT max(text) FROM base) AS text WHERE EXISTS (SELECT FROM base)",
    ],
  ] as const,
  ([name, dataset, sql]) =>
    test(`${name} reads the dataset, which refreshes first`, async () => {
      await using database = await databases.database();
      const url = database.connectionString;
      const { loaded, notes, calls, view, computed, pipeline } = warehouse(url);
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
        await rows(url, 'SELECT id, text FROM marts.last_view'),
        [{ id: 'n1', text: 'new' }],
      );
    }),
);

test('a view of another database is no read of a view that reads a table of the same name, nor the other way around, where both would be a circle', async () => {
  await using database = await databases.database();
  await using another = await databases.database();
  const url = database.connectionString;
  const { view, pipeline } = warehouse(url);
  const other = warehouse(another.connectionString);
  await rows(
    another.connectionString,
    "CREATE TABLE marts.low AS SELECT 'x' AS id, 'other' AS text",
  );

  await pipeline([
    view('top', 'SELECT id, text FROM over'),
    view('over', 'SELECT id, text FROM low'),
    view('low', 'SELECT id, text FROM notes'),
    other.view('notes', 'SELECT id, text FROM low'),
  ]).run();

  assert.deepEqual(await rows(url, 'SELECT id, text FROM marts.top'), [
    { id: 'n1', text: 'old' },
  ]);
  assert.deepEqual(
    await rows(another.connectionString, 'SELECT id, text FROM marts.notes'),
    [{ id: 'x', text: 'other' }],
  );
});

test('a question about a view gives way to a load that holds one of the tables of its SQL and waits for another one, and the view tells once the load ended', async () => {
  await using database = await databases.database();
  const url = database.connectionString;
  const { notes, view, computed, pipeline } = warehouse(url);
  const base = computed('base', notes);
  await pipeline([base]).run();
  const joined = view(
    'joined',
    'SELECT id, base.text FROM notes JOIN base USING (id)',
  );
  await using load = postgres(url, { max: 1, onnotice: () => {} });

  const during = await load.begin(async (sql) => {
    await sql`LOCK TABLE marts.base IN ACCESS EXCLUSIVE MODE`;
    const question = joined.reads({ among: [base] });
    // The question holds marts.notes while it waits for marts.base.
    await sql`LOCK TABLE marts.notes IN ACCESS EXCLUSIVE MODE`;
    return await question;
  });

  assert.deepEqual(during, { kind: 'unknown' });
  const after = await joined.reads({ among: [base] });
  assert.deepEqual(
    after.kind === 'known' && { ...after, names: after.names?.toSorted() },
    {
      kind: 'known',
      datasets: [base],
      names: [
        '_warehouse._elt_history_d9a7cfda343559e339d445ddf86263953f29be60',
        '_warehouse.raw_notes',
        'marts.base',
        'marts.notes',
      ],
    },
  );
  assert.deepEqual(
    await rows(
      url,
      'SELECT deadlocks::int FROM pg_stat_database WHERE datname = current_database()',
    ),
    [{ deadlocks: 0 }],
  );
});

test('a view that the host made and the pipeline does not declare counts as the datasets that it reads, down to the first one', async () => {
  await using database = await databases.database();
  const url = database.connectionString;
  const { notes, view, computed, pipeline } = warehouse(url);
  const base = computed('base', notes);
  const low = view('low', 'SELECT id, text FROM base');
  await pipeline([base, low]).run();
  await rows(
    url,
    `CREATE VIEW marts.of_host AS SELECT id, text FROM marts.low;
    CREATE VIEW marts.over_it AS SELECT id, text FROM marts.of_host`,
  );
  const reader = view('reader', 'SELECT id, text FROM over_it');

  assert.deepEqual(await reader.reads({ among: [base, low, reader] }), {
    kind: 'known',
    names: ['marts.over_it', 'marts.of_host', 'marts.low'],
    datasets: [low],
  });
});

void test.each(
  [
    ['that can read a table', 'SELECT id, text FROM listed()', 'unknown'],
    [
      'that can read a table, below a view that the pipeline does not declare',
      'SELECT id, text FROM of_host',
      'unknown',
    ],
    [
      'declared IMMUTABLE, which reads no table',
      'SELECT id, tidy(text) AS text FROM base',
      'known',
    ],
  ] as const,
  ([called, sql, kind]) =>
    test(`a view that calls a function ${called}, tells ${kind === 'known' ? 'all that it reads' : 'that it cannot tell'}`, async () => {
      await using database = await databases.database();
      const url = database.connectionString;
      const { notes, view, computed, pipeline } = warehouse(url);
      const base = computed('base', notes);
      await pipeline([base]).run();
      await rows(
        url,
        `CREATE FUNCTION marts.listed() RETURNS TABLE (id text, text text) LANGUAGE sql STABLE
          AS 'SELECT id, text FROM marts.base';
        CREATE VIEW marts.of_host AS SELECT id, text FROM marts.listed();
        CREATE FUNCTION marts.tidy(said text) RETURNS text LANGUAGE sql IMMUTABLE
          AS 'SELECT trim(said)'`,
      );

      assert.deepEqual(
        await view('reader', sql).reads({ among: [base] }),
        kind === 'known'
          ? { kind, names: ['marts.base'], datasets: [base] }
          : { kind },
      );
    }),
);

void test.each(
  [
    ['with row level security', 'of_policy'],
    ['of another server', 'foreign_base'],
  ] as const,
  ([kind, table]) =>
    test(`a view that reads a table of the host ${kind}, which can give rows of a dataset, tells that it cannot tell`, async () => {
      await using database = await databases.database();
      const url = database.connectionString;
      const { notes, view, computed, pipeline } = warehouse(url);
      const base = computed('base', notes);
      await pipeline([base]).run();
      await rows(
        url,
        `CREATE TABLE marts.of_policy (id text, text text);
        ALTER TABLE marts.of_policy ENABLE ROW LEVEL SECURITY;
        CREATE POLICY known_ids ON marts.of_policy USING (id IN (SELECT id FROM marts.base));
        CREATE EXTENSION postgres_fdw;
        CREATE SERVER same FOREIGN DATA WRAPPER postgres_fdw;
        CREATE FOREIGN TABLE marts.foreign_base (id text, text text)
          SERVER same OPTIONS (schema_name 'marts', table_name 'base')`,
      );

      assert.deepEqual(
        await view('reader', `SELECT id, text FROM ${table}`).reads({
          among: [base],
        }),
        { kind: 'unknown' },
      );
    }),
);

test('a view whose database refuses the TLS of its URL fails alone and by name, and the dataset after it refreshes', async () => {
  await using database = await databases.database();
  const url = database.connectionString;
  const { notes, computed, pipeline } = warehouse(url);
  const secure = new URL(url);
  secure.searchParams.set('sslmode', 'verify-full');

  await assert.rejects(
    pipeline([
      warehouse(secure.href).view('refused', 'SELECT 1 AS id, 2 AS text'),
      computed('beside', notes),
    ]).run(),
    { name: 'DerivedDatasetError', dataset: 'refused' },
  );

  assert.deepEqual(await rows(url, 'SELECT id, text FROM marts.beside'), [
    { id: 'n1', text: 'old' },
  ]);
});

test('datasets below a view that fails keep their rows and tell that they were skipped by it, and are up to date after the run that recovers it', async () => {
  await using database = await databases.database();
  const url = database.connectionString;
  const { loaded, view, computed, pipeline } = warehouse(url);
  const base = (text: string) =>
    view('base', `SELECT id, ${text} AS text FROM notes`);
  const over = view('over_base', 'SELECT id, text FROM base');
  const kept = computed('kept', over);
  const top = view('top', 'SELECT id, text FROM kept');
  const run = (text: string) => pipeline([base(text), over, kept, top]).run();
  const below = async () => ({
    top: await rows(url, 'SELECT text FROM marts.top'),
    status: await rows(
      url,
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
  const read = await readDerivedStatus(url);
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
      ['marts.over_base', 'skipped', 'base'],
      ['marts.top', 'skipped', 'base'],
    ],
  );
  assert.deepEqual(
    {
      top: after.top,
      status: after.status.map(({ state, skipped_by }) => [state, skipped_by]),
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
});

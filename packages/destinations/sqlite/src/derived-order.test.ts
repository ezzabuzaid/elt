import assert from 'node:assert/strict';
import { join } from 'node:path';
import { setImmediate as nextTurn } from 'node:timers/promises';

import { test } from '@testrig/parameterized';
import { SemaphoreSlim } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { open } from '@zukhruf/sqlite-open';

import {
  Catalog,
  CompositeDataset,
  Connection,
  Copy,
  type CopyConfiguration,
  type DeclaredDataset,
  DerivedDatasetError,
  Gauge,
  type LoadedRow,
  Pipeline,
  RefreshFailed,
  Source,
  Stream,
  UniformRule,
  UniformTableRule,
  type Upstream,
  passChannels,
} from '@eltjs/elt';

import {
  ComputedDataset,
  SQLiteDestination,
  SQLiteSyncHistory,
  type SQLiteTable,
  View,
  readDerivedStatus,
} from './index.ts';
import { withWarehouse } from './testing/warehouse.ts';

class Version extends Gauge<number> {
  protected async read(): Promise<number> {
    return 0;
  }
}

// Notes that the test edits between runs; it counts the reads.
class Notes extends Source {
  readonly identity = 'notes';
  readonly rows = new Map<string, string>();
  reads = 0;
  readonly notes = new Stream({
    name: 'notes',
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
    supportedSyncModes: ['full_refresh'],
  });
  protected readonly catalog = new Catalog([this.notes]);

  override coverage() {
    return { description: 'test', selection: {} };
  }

  override async upstream(): Promise<Upstream> {
    return { kind: 'live' };
  }

  protected override async open() {
    return new AsyncDisposableStack();
  }

  override changeSignals(streams: readonly Stream[]) {
    return [{ gauge: new Version(), streams, interval: 1000, timeout: 1000 }];
  }

  protected override async *extract(configuration: CopyConfiguration) {
    this.reads += 1;
    for (const [id, text] of this.rows)
      yield { stream: configuration.stream.name, data: { id, text } };
  }
}

const text = {
  text: { description: 'The text of the row.', type: 'text' },
} as const;

// Gives the text of a row back, and records in calls each call under its name.
class Keep extends UniformRule<string, typeof text, readonly ['id', 'text']> {
  readonly key = { name: 'id', description: 'Note id.' };
  readonly output = text;
  readonly batch = 100;
  readonly concurrency = 1;
  readonly reads = ['id', 'text'] as const;
  readonly #name: string;
  readonly #calls: string[];
  // While set, a refresh of the dataset fails with it.
  refusal: Error | undefined;

  constructor(name: string, calls: string[]) {
    super();
    this.#name = name;
    this.#calls = calls;
  }

  read(row: LoadedRow<'id' | 'text'>) {
    return { key: String(row.id), input: String(row.text) };
  }

  async madeBy() {
    if (this.refusal !== undefined) throw this.refusal;
    return 'keep-v1';
  }

  async compute(inputs: readonly string[]) {
    this.#calls.push(this.#name);
    return inputs.map((input) => ({ value: { text: input } }));
  }
}

const at = {
  at: { description: 'Where the part starts.', type: 'integer' },
} as const;

// Gives the text of a row back as its one part.
class KeepParts extends UniformTableRule<
  string,
  typeof text,
  typeof at,
  readonly ['id', 'text']
> {
  readonly key = { name: 'id', description: 'Note id.' };
  readonly output = text;
  readonly place = at;
  readonly batch = 100;
  readonly concurrency = 1;
  readonly reads = ['id', 'text'] as const;

  read(row: LoadedRow<'id' | 'text'>) {
    return { key: String(row.id), input: String(row.text) };
  }

  async madeBy() {
    return 'keep-parts-v1';
  }

  async compute(inputs: readonly string[]) {
    return inputs.map((input) => ({
      parts: [{ text: input, at: 0 }] as const,
    }));
  }
}

// Every order of a list.
function orders<Item>(list: readonly Item[]): Item[][] {
  if (list.length === 0) return [[]];
  return list.flatMap((first, index) =>
    orders(list.toSpliced(index, 1)).map((rest) => [first, ...rest]),
  );
}

// Some derived datasets that the pipeline refreshes as one.
class Together extends CompositeDataset<SQLiteTable> {
  readonly name: string;
  readonly members: CompositeDataset<SQLiteTable>['members'];

  constructor(name: string, members: CompositeDataset<SQLiteTable>['members']) {
    super();
    this.name = name;
    this.members = members;
  }
}

// A file with one note, and the declarations of a pipeline that loads it.
function warehouse(directory: string) {
  const path = join(directory, 'data.sqlite');
  const destination = withWarehouse(new SQLiteDestination({ path }));
  const source = new Notes();
  source.rows.set('n1', 'old');
  const notes = destination.table('notes');
  const calls: string[] = [];
  return {
    path,
    source,
    notes,
    calls,
    destination,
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
    computed: (
      name: string,
      from: SQLiteTable | View,
      into = destination,
      compute = new Keep(name, calls),
    ) =>
      new ComputedDataset({
        into,
        name,
        description: `The computed dataset ${name}.`,
        from: [from],
        compute,
      }),
    pipeline: (derived: readonly DeclaredDataset<SQLiteTable>[]) =>
      new Pipeline({
        clock: globalThis,
        history: new SQLiteSyncHistory(),
        connections: [
          new Connection({
            name: 'notes',
            source,
            destination,
            steps: [new Copy(source.notes, notes)],
          }),
        ],
        derived,
        admission: new SemaphoreSlim(1),
      }),
  };
}

function rows(path: string, sql: string) {
  using database = open(path, { readOnly: true });
  return database
    .prepare(sql)
    .all()
    .map((row) => ({ ...row }));
}

test('datasets listed in reverse refresh each after the one it reads: the first run makes all of them, and one run brings the last one up to date with a changed row', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-order-');
  const { path, source, notes, view, computed, pipeline } = warehouse(
    scratch.path,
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
  const made = rows(path, 'SELECT id, text FROM third_view');
  source.rows.set('n1', 'new');
  await derived.run();

  assert.deepEqual(made, [{ id: 'n1', text: 'old' }]);
  assert.deepEqual(rows(path, 'SELECT id, text FROM third_view'), [
    { id: 'n1', text: 'new' },
  ]);
});

test('datasets listed in a right order refresh in that order, at the first run and at the next', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-order-');
  const { source, notes, calls, view, computed, pipeline } = warehouse(
    scratch.path,
  );
  const overDelta = view('over_delta', 'SELECT id, text FROM delta');
  const overBravo = view('over_bravo', 'SELECT id, text FROM bravo');
  const derived = pipeline([
    computed('delta', notes),
    overDelta,
    computed('charlie', overDelta),
    computed('bravo', notes),
    overBravo,
    computed('echo', overBravo),
    computed('alpha', notes),
  ]);

  await derived.run();
  const first = calls.splice(0);
  source.rows.set('n1', 'new');
  await derived.run();

  const listed = ['delta', 'charlie', 'bravo', 'echo', 'alpha'];
  assert.deepEqual(first, listed);
  assert.deepEqual(calls, listed);
});

void test.each(
  [
    ['on a new file', () => [], 'no such table: right_view'],
    [
      'on a file that holds both',
      ({ view }: ReturnType<typeof warehouse>) => [
        view('left_view', 'SELECT id, text FROM notes'),
        view('right_view', 'SELECT id, text FROM left_view'),
      ],
      'view left_view is circularly defined',
    ],
  ] as const,
  ([where, held, refusal]) =>
    test(`two views that read each other ${where} fail the run with the error of the store and the names of the circle, and a dataset beside them refreshes`, async () => {
      await using scratch = await new TemporaryFiles().directory('elt-order-');
      const file = warehouse(scratch.path);
      const { path, source, notes, view, computed, pipeline } = file;
      await pipeline(held(file)).run();
      source.rows.set('n1', 'new');

      await assert.rejects(
        pipeline([
          view('left_view', 'SELECT id, text FROM right_view'),
          view('right_view', 'SELECT id, text FROM left_view'),
          computed('beside', notes),
        ]).run(),
        {
          name: 'DerivedDatasetError',
          dataset: 'left_view',
          message: `Derived dataset left_view failed: ${refusal}. The datasets read each other in a circle: left_view -> right_view -> left_view`,
        },
      );

      assert.deepEqual(rows(path, 'SELECT id, text FROM beside'), [
        { id: 'n1', text: 'new' },
      ]);
    }),
);

test('a view that reads itself fails the run as a circle of one', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-order-');
  const { view, pipeline } = warehouse(scratch.path);

  await assert.rejects(
    pipeline([view('alone', 'SELECT id, text FROM alone')]).run(),
    {
      name: 'DerivedDatasetError',
      message:
        'Derived dataset alone failed: no such table: alone. The datasets read each other in a circle: alone -> alone',
    },
  );
});

test('a computed dataset whose raw table was dropped is built again, though its stored view is broken', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-order-');
  const { path, notes, view, computed, pipeline } = warehouse(scratch.path);
  const clean = view('clean', 'SELECT id, text FROM notes');
  const derived = [
    clean,
    computed('kept', clean),
    view('over', 'SELECT id, text FROM kept'),
    computed('beside', notes),
  ];
  await pipeline(derived).run();
  {
    using database = open(path);
    database.exec('DROP TABLE raw_kept');
  }

  await pipeline(derived).run();

  assert.deepEqual(rows(path, 'SELECT id, text FROM over'), [
    { id: 'n1', text: 'old' },
  ]);
});

void test.each(
  [
    [
      'the view itself',
      ({ view }: ReturnType<typeof warehouse>, sql: string) => [
        view('totals', sql),
      ],
    ],
    [
      'a dataset that reads the view',
      ({ view, computed }: ReturnType<typeof warehouse>, sql: string) => {
        const clean = view('clean', sql);
        return [clean, computed('totals', clean)];
      },
    ],
  ] as const,
  ([named, listed]) =>
    test(`a list in a right order runs when a view has a CTE of which it reads no column, with the name of ${named}`, async () => {
      await using scratch = await new TemporaryFiles().directory('elt-order-');
      const file = warehouse(scratch.path);

      await file
        .pipeline(
          listed(
            file,
            'WITH totals AS (SELECT max(id) AS last FROM notes) SELECT notes.id, notes.text FROM notes, totals',
          ),
        )
        .run();

      assert.deepEqual(rows(file.path, 'SELECT id, text FROM totals'), [
        { id: 'n1', text: 'old' },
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
      await using scratch = await new TemporaryFiles().directory('elt-order-');
      const { path, view, pipeline } = warehouse(scratch.path);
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

      assert.deepEqual(rows(path, 'SELECT id, text FROM high'), [
        { id: 'n1', text: 'old' },
      ]);
    }),
);

test('a view that reads a member of a composite, listed before it, refreshes after the composite', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-order-');
  const { path, source, notes, calls, view, computed, pipeline } = warehouse(
    scratch.path,
  );
  const outside = view('outside', 'SELECT id, text FROM member_view');
  const derived = pipeline([
    computed('last', outside),
    outside,
    new Together('together', [
      computed('member', notes),
      view('member_view', 'SELECT id, text FROM member'),
    ]),
  ]);

  await derived.run();
  const first = calls.splice(0);
  source.rows.set('n1', 'new');
  await derived.run();

  assert.deepEqual(first, ['member', 'last']);
  assert.deepEqual(calls, ['member', 'last']);
  assert.deepEqual(rows(path, 'SELECT id, text FROM last'), [
    { id: 'n1', text: 'new' },
  ]);
});

test('a composite with a member that reads a dataset listed after it waits for that dataset', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-order-');
  const { path, source, notes, calls, view, computed, pipeline } = warehouse(
    scratch.path,
  );
  const clean = view('clean', 'SELECT id, text FROM base');
  const derived = pipeline([
    new Together('together', [
      computed('member', clean),
      view('member_view', 'SELECT id, text FROM member'),
    ]),
    clean,
    computed('base', notes),
  ]);

  await derived.run();
  const first = calls.splice(0);
  source.rows.set('n1', 'new');
  await derived.run();

  assert.deepEqual(first, ['base', 'member']);
  assert.deepEqual(calls, ['base', 'member']);
  assert.deepEqual(rows(path, 'SELECT id, text FROM member_view'), [
    { id: 'n1', text: 'new' },
  ]);
});

test('composites whose views read what the composite makes refresh in the order of what they read, in a right list on a new file and in any list after it', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-order-');
  const { path, source, notes, calls, view, computed, pipeline } = warehouse(
    scratch.path,
  );
  // The view of the composite reads the raw table of its computed dataset,
  // which is not in the file before the composite refreshed.
  const composite = (name: string, from: SQLiteTable | View) =>
    new Together(`${name}_pair`, [
      computed(name, from),
      view(`${name}_view`, `SELECT id, text FROM raw_${name}`),
    ]);
  const overLow = view('over_low', 'SELECT id, text FROM low_view');
  const overMiddle = view('over_middle', 'SELECT id, text FROM middle_view');

  const list = () => [
    composite('low', notes),
    overLow,
    composite('middle', overLow),
    overMiddle,
    composite('high', overMiddle),
  ];

  await pipeline(list()).run();
  assert.deepEqual(calls.splice(0), ['low', 'middle', 'high']);

  source.rows.set('n1', 'new');
  await pipeline(list().toReversed()).run();
  assert.deepEqual(calls, ['low', 'middle', 'high']);
  assert.deepEqual(rows(path, 'SELECT id, text FROM high_view'), [
    { id: 'n1', text: 'new' },
  ]);
});

void test.each(
  [
    [
      'the computed dataset of the composite',
      () => new Keep('made', []),
      'made',
      'TRUE',
    ],
    [
      'the raw table of that dataset',
      () => new Keep('made', []),
      'raw_made',
      "made.committed_in > 0 AND made._elt_row_hash <> ''",
    ],
    [
      'the parts of a table rule',
      () => new KeepParts(),
      'made_parts',
      'made.seq = 0',
    ],
    [
      'the raw table of those parts',
      () => new KeepParts(),
      'raw_made_parts',
      "made.seq = 0 AND made.committed_in > 0 AND made._elt_row_hash <> ''",
    ],
  ] as const,
  ([relation, rule, name, condition]) =>
    test(`composites, each with a view that reads ${relation}, one over the other, and a reader are made by the first run of a new file, in every order of the list`, async () => {
      for (const order of orders([0, 1, 2, 3])) {
        await using scratch = await new TemporaryFiles().directory(
          'elt-order-',
        );
        const { path, destination, view, pipeline } = warehouse(scratch.path);
        const composite = (prefix: string, from: View) => {
          const over = view(
            `${prefix}_rows`,
            `SELECT source.id, made.text FROM ${name.replace('made', `${prefix}_made`)} AS made JOIN ${from.name} AS source ON source.id = made.id WHERE ${condition}`,
          );
          const both = new Together(prefix, [
            new ComputedDataset({
              into: destination,
              name: `${prefix}_made`,
              description: 'What the rule made.',
              from: [from],
              compute: rule(),
            }),
            over,
          ]);
          return { both, over };
        };
        const clean = view('clean', 'SELECT id, text FROM notes');
        const one = composite('one', clean);
        const two = composite('two', one.over);
        const reader = view('reader', 'SELECT id, text FROM two_rows');
        const right = [clean, one.both, two.both, reader];

        await pipeline(order.flatMap((index) => right[index] ?? [])).run();

        assert.deepEqual(rows(path, 'SELECT id, text FROM reader'), [
          { id: 'n1', text: 'old' },
        ]);
      }
    }),
);

test('a view that reads a column which the computed dataset does not declare fails the run with the error of the store', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-order-');
  const { notes, view, computed, pipeline } = warehouse(scratch.path);

  await assert.rejects(
    pipeline([
      view('over', 'SELECT id, title AS text FROM made'),
      computed('made', notes),
    ]).run(),
    {
      name: 'DerivedDatasetError',
      dataset: 'over',
      message: 'Derived dataset over failed: no such column: title',
    },
  );
});

test('a CTE with the name of another dataset is no read of it: a view that the other one reads refreshes', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-order-');
  const { path, view, pipeline } = warehouse(scratch.path);

  await pipeline([
    view('other', 'SELECT id, text FROM shadowing'),
    view(
      'shadowing',
      'WITH other AS (SELECT id, text FROM notes) SELECT id, text FROM other',
    ),
  ]).run();

  assert.deepEqual(rows(path, 'SELECT id, text FROM other'), [
    { id: 'n1', text: 'old' },
  ]);
});

void test.each(
  [
    ['a quoted name in another case', 'SELECT id, text FROM "BASE"', 'new'],
    ['a name with its schema', 'SELECT id, text FROM main.base', 'new'],
    [
      'a count of the rows',
      `SELECT 'n1' AS id, count(*) || ' rows' AS text FROM base`,
      '2 rows',
    ],
    [
      'a count in a CTE',
      `WITH counted AS (SELECT count(*) AS n FROM base) SELECT 'n1' AS id, n || ' rows' AS text FROM counted`,
      '2 rows',
    ],
  ] as const,
  ([name, sql, expected]) =>
    test(`${name} reads the dataset, which refreshes first`, async () => {
      await using scratch = await new TemporaryFiles().directory('elt-order-');
      const { path, source, notes, calls, view, computed, pipeline } =
        warehouse(scratch.path);
      const reader = view('reader', sql);
      const derived = pipeline([
        computed('last', reader),
        reader,
        computed('base', notes),
      ]);

      await derived.run();
      const first = calls.splice(0);
      source.rows.set('n1', 'new').set('n2', 'more');
      await derived.run();

      assert.deepEqual(first, ['base', 'last']);
      assert.deepEqual(calls, ['base', 'last']);
      assert.deepEqual(rows(path, "SELECT text FROM last WHERE id = 'n1'"), [
        { text: expected },
      ]);
    }),
);

test('a dataset of another file with the name of a table that a view reads is no read of the view, so it can follow the view', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-order-');
  const { view, computed, pipeline } = warehouse(scratch.path);
  const path = join(scratch.path, 'served.sqlite');
  const served = withWarehouse(new SQLiteDestination({ path }));
  const clean = view('clean', 'SELECT id, text FROM notes');

  await pipeline([computed('notes', clean, served), clean]).run();

  assert.deepEqual(rows(path, 'SELECT id, text FROM notes'), [
    { id: 'n1', text: 'old' },
  ]);
});

test('a view and the computed dataset that serves it in another file under the same name in another case are no circle', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-order-');
  const { view, computed, pipeline } = warehouse(scratch.path);
  const path = join(scratch.path, 'served.sqlite');
  const served = withWarehouse(new SQLiteDestination({ path }));
  const clean = view('Clean', 'SELECT id, text FROM notes');

  await pipeline([clean, computed('clean', clean, served)]).run();

  assert.deepEqual(rows(path, 'SELECT id, text FROM clean'), [
    { id: 'n1', text: 'old' },
  ]);
});

test('names of one file that another file holds in another case change no order: a right list over two files is up to date after one run', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-order-');
  await using other = await new TemporaryFiles().directory('elt-order-');
  const here = warehouse(scratch.path);
  const there = warehouse(other.path);
  {
    using database = open(there.path);
    database.exec(
      "CREATE TABLE seed (id TEXT, text TEXT); INSERT INTO seed VALUES ('s1', 'seed')",
    );
  }
  // A pipeline of its own for each run, as a new process makes it.
  const run = async () => {
    const clean = here.view('clean', 'SELECT id, text FROM notes');
    const y = here.view('y', 'SELECT id, text FROM x');
    const overZ = here.view('over_z', 'SELECT id, text FROM z');
    const otherY = there.view('Y', 'SELECT id, text FROM seed');
    const otherClean = there.view('CLEAN', 'SELECT id, text FROM seed');
    await here
      .pipeline([
        clean,
        here.computed('x', clean),
        y,
        here.computed('z', y),
        overZ,
        here.computed('last', overZ),
        otherY,
        there.computed('Z', otherY),
        otherClean,
        there.computed('X', otherClean),
      ])
      .run();
  };

  await run();
  here.source.rows.set('n1', 'new');
  await run();

  assert.deepEqual(rows(here.path, 'SELECT id, text FROM last'), [
    { id: 'n1', text: 'new' },
  ]);
});

void test.each(
  [
    [
      'another pipeline',
      async ({ pipeline }: ReturnType<typeof warehouse>) => {
        await pipeline([]).run();
      },
    ],
    [
      'the host',
      async ({ path }: ReturnType<typeof warehouse>) => {
        using database = open(path);
        database.exec(
          "CREATE TABLE notes (id TEXT, text TEXT); INSERT INTO notes VALUES ('n1', 'old')",
        );
      },
    ],
  ] as const,
  ([maker, make]) =>
    test(`a table that ${maker} made is no dataset of another file with its name, so that dataset can follow a view over the table`, async () => {
      await using scratch = await new TemporaryFiles().directory('elt-order-');
      await using loaded = await new TemporaryFiles().directory('elt-order-');
      const made = warehouse(loaded.path);
      await make(made);
      const { pipeline, computed, path } = warehouse(scratch.path);
      const clean = made.view('clean', 'SELECT id, text FROM notes');
      const served = join(scratch.path, 'served.sqlite');

      await pipeline([
        clean,
        computed(
          'notes',
          clean,
          withWarehouse(new SQLiteDestination({ path: served })),
        ),
      ]).run();

      assert.notEqual(path, served);
      assert.deepEqual(rows(served, 'SELECT id, text FROM notes'), [
        { id: 'n1', text: 'old' },
      ]);
    }),
);

void test.each(
  [
    [
      'a CTE that reads a name with its schema',
      (name: string) =>
        `WITH kept AS (SELECT id, text FROM main.${name}) SELECT id, text FROM kept`,
    ],
    [
      'a stored view that the pipeline does not declare',
      (name: string) => `SELECT id, text FROM host_${name}`,
    ],
  ] as const,
  ([through, sql]) =>
    test(`a read through ${through} counts: datasets listed in reverse are up to date after one run`, async () => {
      await using scratch = await new TemporaryFiles().directory('elt-order-');
      const { path, source, notes, view, computed, pipeline } = warehouse(
        scratch.path,
      );
      {
        using database = open(path);
        for (const name of ['first', 'second', 'third'])
          database.exec(
            `CREATE VIEW host_${name} AS SELECT id, text FROM ${name}`,
          );
      }
      const overFirst = view('over_first', sql('first'));
      const overSecond = view('over_second', sql('second'));
      const overThird = view('over_third', sql('third'));
      const right = [
        computed('first', notes),
        overFirst,
        computed('second', overFirst),
        overSecond,
        computed('third', overSecond),
        overThird,
        computed('last', overThird),
      ];
      await pipeline(right).run();
      source.rows.set('n1', 'new');

      await pipeline(right.toReversed()).run();

      assert.deepEqual(rows(path, 'SELECT id, text FROM last'), [
        { id: 'n1', text: 'new' },
      ]);
    }),
);

// A view that calls ask each time the pipeline asks what it reads.
function askedView(
  into: SQLiteDestination,
  name: string,
  sql: string,
  ask: (name: string) => void,
) {
  return new (class extends View {
    override async reads(options: Parameters<View['reads']>[0]) {
      ask(name);
      return super.reads(options);
    }
  })({
    into,
    name,
    description: `The view ${name}.`,
    columns: { id: 'Note id.', text: 'What the note says.' },
    sql,
  });
}

test('each view over a table that nothing loads is asked once in an order what it reads', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-order-');
  const { path, pipeline } = warehouse(scratch.path);
  const into = new SQLiteDestination({ path });
  const asked: string[] = [];
  const names = Array.from({ length: 40 }, (_, index) => `view_${index}`);

  await assert.rejects(
    pipeline(
      names.map((name) =>
        askedView(into, name, 'SELECT id, text FROM never', () => {
          asked.push(name);
        }),
      ),
    ).run(),
    { name: 'DerivedDatasetsError' },
  );

  // The refresh after the commit of the copy and the one after the pass.
  assert.deepEqual(asked, [...names, ...names]);
});

test('what a view told that it reads is not asked again, and one that waits for a table that nothing loads is asked once in an order', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-order-');
  const { path, notes, computed, pipeline } = warehouse(scratch.path);
  const into = new SQLiteDestination({ path });
  const asked: string[] = [];
  const ask = (name: string) => {
    asked.push(name);
  };
  const derived: DeclaredDataset<SQLiteTable>[] = [
    askedView(into, 'without', 'SELECT id, text FROM never', ask),
  ];
  let from: SQLiteTable | View = notes;
  for (let index = 0; index < 10; index += 1) {
    derived.push(computed(`made_${index}`, from));
    from = askedView(
      into,
      `over_${index}`,
      `SELECT id, text FROM made_${index}`,
      ask,
    );
    derived.push(from);
  }
  const repeated = pipeline(derived);
  const failure = {
    message: 'Derived dataset without failed: no such table: never',
  };
  await assert.rejects(repeated.run(), failure);
  asked.length = 0;

  await assert.rejects(repeated.run(), failure);

  // In the refresh after the commit of the copy and in the one after the pass.
  assert.deepEqual(asked, ['without', 'without']);
});

test('a stop during an order comes before the next view is asked what it reads, and the run resolves as its passes did', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-order-');
  const { path, pipeline } = warehouse(scratch.path);
  const into = new SQLiteDestination({ path });
  const controller = new AbortController();
  const asked: string[] = [];
  const derived = pipeline(
    Array.from({ length: 10 }, (_, index) =>
      askedView(into, `view_${index}`, 'SELECT id, text FROM never', (name) => {
        asked.push(name);
        // As a signal of the process stops it: in a turn of the event loop.
        setImmediate(() => controller.abort());
      }),
    ),
  );

  const passes = await derived.run({ signal: controller.signal });

  assert.deepEqual(
    passes.map(({ count }) => count),
    [1],
  );
  assert.deepEqual(asked, ['view_0']);
});

test('a view with a column that SQLite cannot name fails alone, and a view that reads it is skipped', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-order-');
  const { path, notes, view, computed, pipeline } = warehouse(scratch.path);

  await assert.rejects(
    pipeline([
      view('over_bad', 'SELECT id, text FROM bad'),
      computed('good', notes),
      view('bad', 'SELECT id FROM notes', { 'a\0b': 'No name.' }),
    ]).run(),
    { name: 'DerivedDatasetError', dataset: 'bad' },
  );

  assert.deepEqual(
    rows(path, 'SELECT dataset, state FROM derived_status ORDER BY dataset'),
    [
      { dataset: 'bad', state: 'failed' },
      { dataset: 'good', state: 'current' },
      { dataset: 'over_bad', state: 'skipped' },
    ],
  );
});

test('a view whose columns SQLite takes for one fails alone, and datasets listed in reverse beside it are up to date after one run', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-order-');
  const { path, source, notes, view, computed, pipeline } = warehouse(
    scratch.path,
  );
  const overFirst = view('over_first', 'SELECT id, text FROM first');
  const overSecond = view('over_second', 'SELECT id, text FROM second');
  const overThird = view('over_third', 'SELECT id, text FROM third');
  const right = [
    computed('first', notes),
    overFirst,
    computed('second', overFirst),
    overSecond,
    computed('third', overSecond),
    overThird,
    computed('last', overThird),
  ];
  await pipeline(right).run();
  source.rows.set('n1', 'new');

  await assert.rejects(
    pipeline([
      view('bad', 'SELECT id, text FROM notes', { id: 'One.', ID: 'Same.' }),
      ...right.toReversed(),
    ]).run(),
    { name: 'DerivedDatasetError', dataset: 'bad' },
  );

  assert.deepEqual(rows(path, 'SELECT id, text FROM last'), [
    { id: 'n1', text: 'new' },
  ]);
});

test('views that read each other fail in a watch, which goes on and gives the error of the store', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-order-');
  const { view, pipeline } = warehouse(scratch.path);
  const controller = new AbortController();
  const events: string[] = [];

  for await (const event of pipeline([
    view('left_view', 'SELECT id, text FROM right_view'),
    view('right_view', 'SELECT id, text FROM left_view'),
  ]).watch({ signal: controller.signal })) {
    events.push(
      event.kind === 'refresh'
        ? `${event.dataset}: ${String(event.error)}`
        : event.kind,
    );
    if (events.length === 2) controller.abort();
  }

  assert.deepEqual(
    events.toSorted((one, other) => one.localeCompare(other)),
    ['left_view: Error: no such table: right_view', 'pass'],
  );
});

test('a view that every refresh of a run fails is published once on the refresh failure channel, with its error and failure type', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-order-');
  const { view, pipeline } = warehouse(scratch.path);
  const heard: RefreshFailed[] = [];
  const hear = (message: unknown) => {
    if (message instanceof RefreshFailed && message.dataset === 'told_view')
      heard.push(message);
  };
  passChannels.refreshFailure.subscribe(hear);

  try {
    await assert.rejects(
      pipeline([view('told_view', 'SELECT id, text FROM missing')]).run(),
      DerivedDatasetError,
    );
  } finally {
    passChannels.refreshFailure.unsubscribe(hear);
  }

  assert.deepEqual(
    heard.map(({ error, failureType }) => [String(error), failureType]),
    [['Error: no such table: missing', 'system']],
  );
});

test('a chain of three below a computed dataset that fails keeps its rows and tells that it was skipped by the failed one, and is up to date after the run that recovers it', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-order-');
  const { path, source, notes, calls, destination, view, computed, pipeline } =
    warehouse(scratch.path);
  const keep = new Keep('base', calls);
  const base = computed('base', notes, destination, keep);
  const over = view('over_base', 'SELECT id, text FROM base');
  const middle = computed('middle', over);
  const top = view('top', 'SELECT id, text FROM middle');
  const run = () => pipeline([top, middle, over, base]).run();
  const texts = () =>
    rows(path, 'SELECT text FROM top UNION ALL SELECT text FROM middle').map(
      ({ text }) => text,
    );
  const recorded = () =>
    rows(
      path,
      'SELECT dataset, state, skipped_by, error, inputs, as_of FROM derived_status ORDER BY dataset',
    );
  await run();
  const [, middleBefore, overBefore, topBefore] = recorded();

  source.rows.set('n1', 'new');
  keep.refusal = new Error('the model is unreachable');
  await assert.rejects(run(), { name: 'DerivedDatasetError', dataset: 'base' });
  const below = {
    texts: texts(),
    recorded: recorded(),
    status: readDerivedStatus(path),
  };
  keep.refusal = undefined;
  await run();

  const skipped = { state: 'skipped', skipped_by: 'base', error: null };
  assert.deepEqual(below.texts, ['old', 'old']);
  assert.deepEqual(below.recorded.slice(1), [
    { ...middleBefore, ...skipped },
    { ...overBefore, ...skipped },
    { ...topBefore, ...skipped },
  ]);
  assert.equal(below.status.complete, false);
  assert.deepEqual(
    below.status.datasets.map((status) => [
      status.dataset,
      status.kind,
      status.complete,
      status.state === 'skipped' ? status.skippedBy : status.error,
    ]),
    [
      ['base', 'computed', false, 'the model is unreachable'],
      ['middle', 'computed', false, 'base'],
      ['over_base', 'view', false, 'base'],
      ['top', 'view', false, 'base'],
    ],
  );
  assert.deepEqual(texts(), ['new', 'new']);
  assert.deepEqual(
    recorded().map(({ state, skipped_by }) => [state, skipped_by]),
    [
      ['current', null],
      ['current', null],
      ['current', null],
      ['current', null],
    ],
  );
});

test('datasets below one that fails at the first run have no relation and no counts yet, and tell that they were skipped by it', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-order-');
  const { path, view, computed, pipeline } = warehouse(scratch.path);
  const base = view('base', 'SELECT id, body AS text FROM notes');
  const over = view('over_base', 'SELECT id, text FROM base');

  await assert.rejects(pipeline([base, over, computed('kept', over)]).run(), {
    dataset: 'base',
  });

  const skipped = {
    asOf: null,
    state: 'skipped',
    complete: false,
    error: null,
    skippedBy: 'base',
  };
  assert.deepEqual(readDerivedStatus(path).datasets.slice(1), [
    { dataset: 'kept', kind: 'computed', rule: null, ...skipped },
    { dataset: 'over_base', kind: 'view', ...skipped },
  ]);
});

test('a skip that the file cannot record fails nothing: a warning says why at each refresh, and the dataset below it is skipped too', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-order-');
  const { path, view, pipeline } = warehouse(scratch.path);
  {
    using database = open(path);
    database.exec(
      `CREATE TRIGGER refuse BEFORE INSERT ON "_elt_derived_status" WHEN NEW."dataset" = 'over_base' BEGIN SELECT RAISE(ABORT, 'the skip is refused'); END`,
    );
  }
  const warnings: string[] = [];
  const listener = (warning: NodeJS.ErrnoException & { detail?: string }) => {
    if (
      warning.code === 'ELT_UNRECORDED_REFRESH' &&
      warning.detail === 'the skip is refused'
    )
      warnings.push(warning.message);
  };
  process.on('warning', listener);
  try {
    await assert.rejects(
      pipeline([
        view('base', 'SELECT id, body AS text FROM notes'),
        view('over_base', 'SELECT id, text FROM base'),
        view('top', 'SELECT id, text FROM over_base'),
      ]).run(),
      { name: 'DerivedDatasetError', dataset: 'base' },
    );
    // A warning is emitted on the next tick.
    await nextTurn();

    // The refresh for the commit and the one after the pass.
    const warned = 'derived_status could not record a skipped refresh';
    assert.deepEqual(warnings, [warned, warned]);
    assert.deepEqual(
      rows(
        path,
        'SELECT dataset, state, skipped_by FROM derived_status ORDER BY dataset',
      ),
      [
        { dataset: 'base', state: 'failed', skipped_by: null },
        { dataset: 'top', state: 'skipped', skipped_by: 'base' },
      ],
    );
  } finally {
    process.off('warning', listener);
  }
});

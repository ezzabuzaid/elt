import assert from 'node:assert/strict';
import { mkdir, rm } from 'node:fs/promises';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';

import { SemaphoreSlim } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { test } from '@zukhruf/parameterized-test';
import { Command } from '@zukhruf/process';
import { open } from '@zukhruf/sqlite-open';
import { TestClock } from '@zukhruf/testing/clock';

import {
  CompositeDataset,
  Connection,
  Copy,
  type DeclaredDataset,
  DerivedDatasetError,
  IterableSource,
  type LoadedRow,
  Pipeline,
  type Reads,
  Rule,
  type RuleColumns,
  UnidentifiedInput,
  UniformRule,
  UniformTableRule,
} from '@eltjs/elt';

import {
  ComputedDataset,
  SQLiteDestination,
  SQLiteSyncHistory,
  type SQLiteTable,
  View,
  readDerivedStatus,
} from './index.ts';
import { SQLiteLineage } from './sqlite-lineage.ts';
import { storedRows } from './testing/stored-rows.ts';
import { withWarehouse } from './testing/warehouse.ts';

const loud = { loud: { type: 'text', description: 'The id, loud.' } } as const;

// A rule that the test versions, that refuses each input in failing, that finds
// each input in gone gone, and that throws, as a store that is lost, while down.
class Shout extends UniformRule<string, typeof loud, readonly ['id']> {
  version = 'shout-1';
  down = false;
  readonly failing = new Set<string>();
  readonly gone = new Set<string>();
  override readonly key = { name: 'id', description: 'The note.' };
  override readonly output = loud;
  override readonly batch = 10;
  override readonly concurrency = 1;
  override readonly reads = ['id'] as const;

  override read({ id }: LoadedRow<'id'>) {
    return { key: String(id), input: String(id) };
  }

  override async madeBy() {
    return this.version;
  }

  override async compute(inputs: readonly string[]) {
    if (this.down) throw new Error('the model is unreachable');
    return inputs.map((id) => {
      if (this.gone.has(id)) return { gone: true as const };
      return this.failing.has(id)
        ? { error: `the model refused ${id}` }
        : { value: { loud: id.toUpperCase() } };
    });
  }
}

const at = {
  at: { type: 'integer', description: 'Where the part starts.' },
} as const;

// One part for each note.
class Whole extends UniformTableRule<
  string,
  typeof loud,
  typeof at,
  readonly ['id']
> {
  version = 'whole-1';
  override readonly key = { name: 'id', description: 'The note.' };
  override readonly output = loud;
  override readonly place = at;
  override readonly batch = 10;
  override readonly concurrency = 1;
  override readonly reads = ['id'] as const;

  override read({ id }: LoadedRow<'id'>) {
    return { key: String(id), input: String(id) };
  }

  override async madeBy() {
    return this.version;
  }

  override async compute(inputs: readonly string[]) {
    return inputs.map((id) => ({ parts: [{ loud: id, at: 0 }] as const }));
  }
}

// A run that loads nothing, so it refreshes each dataset once.
const refreshOnce = (derived: readonly DeclaredDataset<SQLiteTable>[]) =>
  new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [],
    derived,
    admission: new SemaphoreSlim(1),
  }).run();

// Two notes that a pipeline loads into a file of folder, and the makers of the
// datasets over them.
function notes(folder: string) {
  const source = new IterableSource({
    identity: 'notes',
    streams: {
      notes: {
        description: 'Two notes.',
        jsonSchema: {
          type: 'object',
          description: 'A note.',
          properties: { id: { type: 'string', description: 'Note id.' } },
          required: ['id'],
        },
        primaryKey: ['id'],
        snapshot: () => [{ id: 'a' }, { id: 'b' }],
      },
    },
  });
  const into = withWarehouse(
    new SQLiteDestination({ path: join(folder, 'notes.sqlite') }),
  );
  const table = into.table('notes');
  return {
    into,
    table,
    path: into.path,
    view: (name: string, sql: string, destination = into) =>
      new View({
        into: destination,
        name,
        description: 'Some notes.',
        columns: { id: 'Note id.' },
        sql,
      }),
    computed: (
      name: string,
      from: SQLiteTable | View,
      compute: Shout | Whole,
      destination = into,
    ) =>
      new ComputedDataset({
        into: destination,
        name,
        description: 'Something of each note.',
        from: [from],
        compute,
      }),
    run: (
      derived: readonly DeclaredDataset<SQLiteTable>[],
      signal?: AbortSignal,
    ) =>
      new Pipeline({
        clock: globalThis,
        history: new SQLiteSyncHistory(),
        connections: [
          new Connection({
            name: 'notes',
            source,
            destination: into,
            steps: [new Copy(source.streams.notes, table)],
          }),
        ],
        derived,
        admission: new SemaphoreSlim(1),
      }).run({ signal }),
  };
}

// The datasets that readDerivedStatus gives of names, by name.
function traced(path: string, ...names: string[]) {
  const { datasets, ...rest } = readDerivedStatus(path, { of: names });
  return {
    ...rest,
    reads: Object.fromEntries(
      datasets.map(({ dataset, reads }) => [dataset, reads]),
    ),
    fingerprints: Object.fromEntries(
      datasets.map(({ dataset, fingerprint }) => [dataset, fingerprint]),
    ),
  };
}

test('readDerivedStatus with of gives the named dataset and all that it reads at any depth, each with the names that it reads itself and a fingerprint, and no other dataset', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-lineage-');
  const { path, table, view, computed, run } = notes(scratch.path);
  const chosen = view('chosen', 'SELECT id FROM notes');
  const shouted = computed('shouted', chosen, new Shout());
  const heard = view('heard', 'SELECT id FROM shouted JOIN notes USING (id)');
  const beside = computed('beside', table, new Shout());

  await run([heard, beside, shouted, chosen]);

  const { complete, missing, reads, fingerprints } = traced(path, 'heard');
  assert.deepEqual(
    { complete, missing, reads },
    {
      complete: true,
      missing: [],
      reads: {
        chosen: ['notes', 'raw_notes'],
        heard: ['raw_notes', 'shouted'],
        shouted: ['chosen'],
      },
    },
  );
  assert.deepEqual(
    Object.values(fingerprints).map((value) =>
      /^[0-9a-f]{64}$/.test(String(value)),
    ),
    [true, true, true],
  );
  assert.deepEqual(Object.keys(traced(path, 'chosen').reads), ['chosen']);
});

test('a rule that changes moves the fingerprint of its dataset and of each one above it, and no other, and a neighbour that failed does not make the others incomplete', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-lineage-');
  const { path, table, view, computed, run } = notes(scratch.path);
  const left = new Shout();
  const right = new Shout();
  const derived = [
    computed('left', table, left),
    computed('right', table, right),
    view('over_left', 'SELECT id FROM left'),
    view('over_right', 'SELECT id FROM right'),
  ];
  await run(derived);
  const before = traced(path, 'over_left', 'over_right').fingerprints;

  left.version = 'shout-2';
  left.failing.add('a');
  await run(derived);

  const { fingerprints } = traced(path, 'over_left', 'over_right');
  assert.deepEqual(
    Object.keys(before).filter((name) => before[name] !== fingerprints[name]),
    ['left', 'over_left'],
  );
  assert.deepEqual(
    [
      traced(path, 'over_left').complete,
      traced(path, 'over_right').complete,
      readDerivedStatus(path).complete,
    ],
    [false, true, false],
  );
});

test('a view whose SQL changes moves its own fingerprint and those above it', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-lineage-');
  const { path, view, run } = notes(scratch.path);
  const top = view('top', 'SELECT id FROM base');
  await run([view('base', 'SELECT id FROM notes'), top]);
  const before = traced(path, 'top').fingerprints;

  await run([view('base', "SELECT id FROM notes WHERE id <> 'a'"), top]);

  const after = traced(path, 'top').fingerprints;
  assert.notEqual(after.base, before.base);
  assert.notEqual(after.top, before.top);
});

test('a run in which no dataset is made from anything else writes no lineage', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-lineage-');
  const { path, table, view, computed, run } = notes(scratch.path);
  const shout = new Shout();
  const derived = [
    computed('shouted', table, shout),
    view('heard', 'SELECT id FROM shouted'),
  ];
  await run(derived);
  {
    using database = open(path);
    database.exec(
      `CREATE TRIGGER refuse BEFORE INSERT ON "_elt_derived_lineage" BEGIN SELECT RAISE(ABORT, 'the lineage was written'); END`,
    );
  }

  await run(derived);

  shout.version = 'shout-2';
  await assert.rejects(run(derived), /the lineage was written/);
});

test('a run in which nothing changed opens the lineage of its file at most once for each of its two rounds, and not for each of its four datasets', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-lineage-');
  const { path, run } = notes(scratch.path);
  let opened = 0;
  class Counted extends SQLiteLineage {
    override async open() {
      opened += 1;
      return await super.open();
    }
  }
  const into = new (class extends SQLiteDestination {
    override lineage(): Counted {
      return new Counted(path);
    }
  })({ path });
  const views = ['one', 'two', 'three', 'four'].map(
    (name) =>
      new View({
        into,
        name,
        description: 'Some notes.',
        columns: { id: 'Note id.' },
        sql: 'SELECT id FROM notes',
      }),
  );
  await run(views);

  opened = 0;
  await run(views);

  assert.ok(opened >= 1, 'opened no lineage');
  assert.ok(opened <= 2, `opened ${opened} times`);
});

test('a file that another pipeline deletes and makes again in a call of the rule of the dataset below gives the dataset above it the fingerprint of the rule that made its rows, or none', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-lineage-');
  class Said extends Shout {
    override async compute(inputs: readonly string[]) {
      return inputs.map((id) => ({ value: { loud: `${this.version} ${id}` } }));
    }
  }
  const said = (version: string) => Object.assign(new Said(), { version });
  const recorded = (path: string) => {
    using database = open(path);
    const row = database.prepare('SELECT loud FROM said').get();
    return {
      rule: String(row?.loud).split(' ')[0],
      fingerprint: traced(path, 'said').fingerprints.said,
    };
  };
  let swaps = 0;

  for (let calls = Infinity, at = 1; at <= calls; at += 1) {
    const folder = join(scratch.path, String(at));
    await mkdir(folder);
    const { path, table, computed, run } = notes(folder);
    const made: ReturnType<typeof recorded>[] = [];
    let asked = 0;
    class Swapping extends Shout {
      override async madeBy() {
        asked += 1;
        if (made.length === 1 && asked === at) {
          for (const suffix of ['', '-wal', '-shm'])
            await rm(`${path}${suffix}`, { force: true });
          const other = notes(folder);
          await other.run([
            other.computed('shouted', other.table, new Shout()),
            other.computed('said', other.table, said('said-2')),
          ]);
          made.push(recorded(path));
          swaps += 1;
        }
        return this.version;
      }
    }
    const derived = [
      computed('shouted', table, new Swapping()),
      computed('said', table, said('said-1')),
    ];
    await run(derived);
    made.push(recorded(path));

    asked = 0;
    await run(derived);
    calls = asked;

    const { rule, fingerprint } = recorded(path);
    assert.ok(
      fingerprint === null ||
        made.some(
          (one) => one.rule === rule && one.fingerprint === fingerprint,
        ),
      `swapped at call ${at}: the rows of ${String(rule)} have ${String(fingerprint)}`,
    );
  }

  assert.ok(swaps >= 1, 'the file was never made again');
});

void test.each(['open', 'read'] as const, (refused) =>
  test(`a run whose store refuses to ${refused} the lineage ends after each call of a rule that it started`, async (t) => {
    await using scratch = await new TemporaryFiles().directory('elt-lineage-');
    const { path, table, computed, run } = notes(scratch.path);
    const refusal = Promise.withResolvers();
    const refuse = async () => {
      refusal.resolve(undefined);
      throw new Error('the store is away');
    };
    class Refusing extends SQLiteLineage {
      override async open() {
        if (refused === 'open') return await refuse();
        const lineage = await super.open();
        return {
          read: refuse,
          change: refuse,
          [Symbol.asyncDispose]: () => lineage[Symbol.asyncDispose](),
        };
      }
    }
    const into = new (class extends SQLiteDestination {
      override lineage(): Refusing {
        return new Refusing(path);
      }
    })({ path });
    const answer = Promise.withResolvers<string>();
    class Slow extends Shout {
      override async madeBy() {
        return await answer.promise;
      }
    }
    await using clock = new TestClock(t, 0);
    let ended = false;

    const running = run([computed('shouted', table, new Slow(), into)]).finally(
      () => {
        ended = true;
      },
    );
    const rejected = assert.rejects(running, /the store is away/);
    await refusal.promise;
    await clock.tick(0);

    assert.equal(ended, false);
    answer.resolve('shout-1');
    await rejected;
  }),
);

test('a dataset that cannot tell what it reads has null for its reads and its fingerprint, and each one above it a null fingerprint, so neither is complete, and the pipeline refreshes both', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-lineage-');
  const { path, into, view, run } = notes(scratch.path);
  const silent = new (class extends View {
    override async reads(): Promise<Reads<SQLiteTable>> {
      return { kind: 'unknown' };
    }
  })({
    into,
    name: 'silent',
    description: 'Some notes.',
    columns: { id: 'Note id.' },
    sql: 'SELECT id FROM notes',
  });

  await run([silent, view('top', 'SELECT id FROM silent')]);

  assert.deepEqual(traced(path, 'top'), {
    complete: false,
    missing: [],
    reads: { silent: null, top: ['silent'] },
    fingerprints: { silent: null, top: null },
  });
  assert.equal(readDerivedStatus(path).complete, true);
});

test('a dataset that the pipeline does not declare is followed by each relation that it makes, and a rule of it that changes moves what reads it', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-lineage-');
  const { path, table, view, computed, run } = notes(scratch.path);
  const shout = new Shout();
  const whole = new Whole();
  const below = [
    computed('shouted', table, shout),
    computed('pieces', table, whole),
  ];
  const above = [
    view('by_name', 'SELECT id FROM SHOUTED'),
    view('by_raw_table', 'SELECT id FROM raw_shouted'),
    view('by_parts', 'SELECT id FROM pieces_parts'),
    view('by_raw_parts', 'SELECT id FROM raw_pieces_parts'),
  ];
  const names = above.map(({ name }) => name);
  await run(below);
  await run(above);
  const before = traced(path, ...names);

  shout.version = 'shout-2';
  whole.version = 'whole-2';
  await run(below);
  const between = traced(path, ...names);
  await run(above);
  const after = traced(path, ...names);

  assert.deepEqual(before.reads, {
    by_name: ['shouted'],
    by_parts: ['pieces'],
    by_raw_parts: ['pieces'],
    by_raw_table: ['shouted'],
    pieces: ['notes'],
    shouted: ['notes'],
  });
  assert.deepEqual(
    names.map((name) => between.fingerprints[name]),
    [null, null, null, null],
  );
  assert.deepEqual(
    names.map((name) => [
      typeof after.fingerprints[name],
      after.fingerprints[name] === before.fingerprints[name],
    ]),
    names.map(() => ['string', false]),
  );
});

test('a dataset that only derived_status knows, as one that an older elt refreshed, makes each one above it not known', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-lineage-');
  const { path, table, view, computed, run } = notes(scratch.path);
  await run([computed('shouted', table, new Shout())]);
  {
    using database = open(path);
    database.exec('DELETE FROM "_elt_derived_lineage"');
  }

  await run([view('heard', 'SELECT id FROM shouted')]);

  assert.deepEqual(traced(path, 'heard'), {
    complete: false,
    missing: [],
    reads: { heard: ['shouted'], shouted: null },
    fingerprints: { heard: null, shouted: null },
  });
});

test('a computed dataset over a view of another file is not known, also when its own file has a dataset with the name of that view', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-lineage-');
  const { view, computed, run } = notes(scratch.path);
  const other = withWarehouse(
    new SQLiteDestination({ path: join(scratch.path, 'other.sqlite') }),
  );
  const heard = view('heard', 'SELECT id FROM notes');
  await run([view('heard', "SELECT 'c' AS id", other)]);

  await run([heard, computed('echoed', heard, new Shout(), other)]);

  assert.deepEqual(traced(other.path, 'echoed'), {
    complete: false,
    missing: [],
    reads: { echoed: null },
    fingerprints: { echoed: null },
  });
});

test('a name that no refresh knows and a dataset below whose relation was dropped are missing, so the answer is not complete', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-lineage-');
  const { path, view, run } = notes(scratch.path);
  await run([
    view('gone', 'SELECT id FROM notes'),
    view('top', 'SELECT id FROM gone'),
  ]);
  {
    using database = open(path);
    database.exec('DROP VIEW gone');
  }

  const { complete, missing, reads } = traced(path, 'top', 'never');

  assert.deepEqual(
    { complete, missing: missing.toSorted(), reads },
    { complete: false, missing: ['gone', 'never'], reads: { top: ['gone'] } },
  );
});

test('datasets that read each other are not known, and a second run writes no lineage', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-lineage-');
  const { path, view, run } = notes(scratch.path);
  await run([
    view('first', 'SELECT id FROM notes'),
    view('second', 'SELECT id FROM first'),
  ]);
  // SQLite reports the name of a CTE of which no column is read, so each view
  // tells that it reads the other one.
  const circle = [
    view(
      'first',
      'WITH second AS (SELECT 1) SELECT id FROM notes WHERE (SELECT count(*) FROM second) = 1',
    ),
    view('second', 'SELECT id FROM first'),
  ];
  await run(circle);
  const rows = () =>
    storedRows(path, 'SELECT rowid, * FROM "_elt_derived_lineage"');
  const before = rows();

  await run(circle);

  assert.deepEqual(rows(), before);
  assert.deepEqual(traced(path, 'second').fingerprints, {
    first: null,
    second: null,
  });
});

test('a view whose column appears in the same run is known after that run, as a member of a composite and outside one', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-lineage-');
  const { path, into, view, computed } = notes(scratch.path);
  const base = view('base', "SELECT 'a' AS id");
  await refreshOnce([base, computed('lengths', base, new Shout())]);
  const extra = { ...loud, extra: loud.loud } as const;
  class Wider extends UniformRule<string, typeof extra, readonly ['id']> {
    override readonly key = { name: 'id', description: 'The note.' };
    override readonly output = extra;
    override readonly batch = 10;
    override readonly concurrency = 1;
    override readonly reads = ['id'] as const;
    override read({ id }: LoadedRow<'id'>) {
      return { key: String(id), input: String(id) };
    }
    override async madeBy() {
      return 'wider';
    }
    override async compute(inputs: readonly string[]) {
      return inputs.map((id) => ({ value: { loud: id, extra: id } }));
    }
  }
  const wide = new ComputedDataset({
    into,
    name: 'lengths',
    description: 'Something of each note.',
    from: [base],
    compute: new Wider(),
  });
  class Together extends CompositeDataset<SQLiteTable> {
    override readonly name = 'together';
    override readonly members = [
      wide,
      view('inside', 'SELECT extra AS id FROM lengths'),
    ] as const;
  }

  await refreshOnce([
    base,
    new Together(),
    view('outside', 'SELECT extra AS id FROM lengths'),
    computed('other', base, new Shout()),
  ]);

  assert.deepEqual(traced(path, 'inside', 'outside').reads, {
    base: [],
    inside: ['lengths'],
    lengths: ['base'],
    outside: ['lengths'],
  });
});

test('a refresh that throws after the rule changed leaves its dataset and each one above it not known, until a refresh succeeds', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-lineage-');
  const { path, table, view, computed, run } = notes(scratch.path);
  const shout = new Shout();
  const derived = [
    computed('shouted', table, shout),
    view('heard', 'SELECT id FROM shouted'),
  ];
  await run(derived);

  shout.version = 'shout-2';
  shout.down = true;
  await assert.rejects(run(derived), DerivedDatasetError);
  const failed = traced(path, 'heard');
  shout.down = false;
  await run(derived);

  assert.deepEqual(failed, {
    complete: false,
    missing: [],
    reads: { heard: ['shouted'], shouted: null },
    fingerprints: { heard: null, shouted: null },
  });
  assert.equal(typeof traced(path, 'heard').fingerprints.heard, 'string');
});

test('a dataset skipped for one that failed with the rule that it had keeps its lineage, as it keeps its data', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-lineage-');
  const { path, into, table, view, computed, run } = notes(scratch.path);
  const derived = [
    computed('shouted', table, new Shout()),
    view('heard', 'SELECT id FROM shouted'),
  ];
  await run(derived);
  const before = traced(path, 'heard').fingerprints;
  {
    using database = open(into.path);
    database.exec(
      `CREATE TRIGGER refuse BEFORE UPDATE ON "_elt_derived_status" WHEN NEW."dataset" = 'shouted' AND NEW."state" IN ('refreshing', 'current') BEGIN SELECT RAISE(ABORT, 'the store refused'); END`,
    );
  }

  await assert.rejects(run(derived), /the store refused/);

  assert.deepEqual(
    readDerivedStatus(path).datasets.map(({ dataset, state }) => [
      dataset,
      state,
    ]),
    [
      ['heard', 'skipped'],
      ['shouted', 'failed'],
    ],
  );
  assert.deepEqual(traced(path, 'heard').fingerprints, before);
});

test('a stop in the refresh of a dataset whose rule changed leaves it and each one above it not known', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-lineage-');
  const { path, table, view, computed, run } = notes(scratch.path);
  const controller = new AbortController();
  class Stopping extends Shout {
    override async compute(inputs: readonly string[]) {
      if (this.version === 'shout-2') controller.abort();
      return super.compute(inputs);
    }
  }
  const shout = new Stopping();
  const derived = [
    computed('shouted', table, shout),
    view('heard', 'SELECT id FROM shouted'),
  ];
  await run(derived);

  shout.version = 'shout-2';
  await run(derived, controller.signal).catch((error: unknown) => {
    if (error !== controller.signal.reason) throw error;
  });

  assert.equal(controller.signal.aborted, true);
  assert.deepEqual(traced(path, 'heard').fingerprints, {
    heard: null,
    shouted: null,
  });
});

test('a process killed after a dataset was made of a new rule, and before the turn of the one above it, leaves the one above it not known', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-lineage-');
  const { path, view, computed, run } = notes(scratch.path);
  const base = view('base', "SELECT 'a' AS id");
  const heard = view('heard', 'SELECT id FROM shouted');
  await run([base, computed('shouted', base, new Shout()), heard]);
  const before = traced(path, 'heard').fingerprints;
  // Makes shouted of its next version, and then holds for ever in the rule of
  // another dataset, before the turn of heard.
  const script = `
    import { SemaphoreSlim } from '@zukhruf/async';
    import { Pipeline, UniformRule } from '@eltjs/elt';
    import { ComputedDataset, SQLiteDestination, SQLiteSyncHistory, View } from ${JSON.stringify(pathToFileURL(join(import.meta.dirname, 'index.ts')).href)};
    class Rule extends UniformRule {
      key = { name: 'id', description: 'The note.' };
      output = { loud: { type: 'text', description: 'The id, loud.' } };
      batch = 10;
      concurrency = 1;
      reads = ['id'];
      constructor(version) { super(); this.version = version; }
      read({ id }) { return { key: String(id), input: String(id) }; }
      async madeBy() { return this.version; }
      async compute(inputs) {
        if (this.version === 'holds') { process.stdout.write('holding\\n'); await new Promise(() => setInterval(() => {}, 1 << 30)); }
        return inputs.map((id) => ({ value: { loud: id } }));
      }
    }
    const into = new SQLiteDestination({ path: process.env.DATABASE });
    const view = (name, sql) => new View({ into, name, description: 'Some notes.', columns: { id: 'Note id.' }, sql });
    const base = view('base', "SELECT 'a' AS id");
    const computed = (name, version) => new ComputedDataset({ into, name, description: 'Something of each note.', from: [base], compute: new Rule(version) });
    await new Pipeline({
      clock: globalThis,
      history: new SQLiteSyncHistory(),
      connections: [],
      derived: [base, computed('shouted', 'shout-2'), computed('held', 'holds'), view('heard', 'SELECT id FROM shouted')],
      admission: new SemaphoreSlim(1),
    }).run();
  `;

  const killed = await new Command(
    process.execPath,
    ['--input-type=module', '-e', script],
    {
      cwd: import.meta.dirname,
      env: { ...process.env, DATABASE: path },
      clock: globalThis,
    },
  ).start({ stdin: 'ignore', stderr: 'inherit', ready: { line: 'holding' } });
  killed.signal('SIGKILL');
  await killed.ended;

  const { complete, fingerprints } = traced(path, 'heard');
  assert.equal(complete, false);
  assert.equal(fingerprints.heard, null);
  assert.equal(typeof fingerprints.shouted, 'string');
  assert.notEqual(fingerprints.shouted, before.shouted);
  assert.equal(fingerprints.base, before.base);
});

test('a dataset that another pipeline makes anew while a run refreshes moves the one above it in the same run', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-lineage-');
  const { path, table, view, computed, run } = notes(scratch.path);
  const shout = new Shout();
  const base = view('base', "SELECT 'a' AS id");
  const another = [base, computed('shouted', base, shout)];
  await refreshOnce(another);
  const heard = view('heard', 'SELECT id FROM shouted');
  await run([heard]);
  const before = traced(path, 'heard');
  // Its first call, in the refresh that the commit of the copy asked for, runs
  // the other pipeline with a new rule.
  class Between extends Shout {
    override async compute(inputs: readonly string[]) {
      if (shout.version === 'shout-1') {
        shout.version = 'shout-2';
        await refreshOnce(another);
      }
      return super.compute(inputs);
    }
  }

  await run([computed('between', table, new Between()), heard]);

  const after = traced(path, 'heard');
  assert.deepEqual([before.complete, after.complete], [true, true]);
  assert.notEqual(after.fingerprints.shouted, before.fingerprints.shouted);
  assert.notEqual(after.fingerprints.heard, before.fingerprints.heard);
});

// A rule that takes the key and the text of a row from the columns that a test
// names, and whose version does not tell which.
class Column extends UniformRule<string, RuleColumns, readonly string[]> {
  override readonly key = { name: 'id', description: 'The note.' };
  override readonly output: RuleColumns;
  override readonly batch = 10;
  override readonly concurrency = 1;
  override readonly reads: readonly string[];
  readonly #column: string;

  constructor(column: string, output = 'loud') {
    super();
    this.#column = column;
    this.reads = ['id', column];
    this.output = { [output]: loud.loud };
  }

  override read(row: LoadedRow<string>) {
    return { key: String(row.id), input: String(row[this.#column]) };
  }

  override async madeBy() {
    return 'column-1';
  }

  override async compute(inputs: readonly string[]) {
    return inputs.map((text) => ({
      value: Object.fromEntries(
        Object.keys(this.output).map((name) => [name, text]),
      ),
    }));
  }
}

test('a computed dataset moves its fingerprint with its rows when its rule reads another column, when its inputs change their order and when its column has another name, while the version of the rule stays', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-lineage-');

  const { into, path, run } = notes(scratch.path);
  const wide = (name: string, swapped = false) =>
    new View({
      into,
      name,
      description: 'The notes with two texts.',
      columns: { id: 'Note id.', title: 'A text.', body: 'A text.' },
      sql: swapped
        ? 'SELECT id, body AS title, title AS body FROM wide'
        : "SELECT id, 't' || id AS title, 'b' || id AS body FROM notes",
    });
  const made = async (rule: Column, from: readonly View[]) => {
    await run([
      ...from,
      new ComputedDataset({
        into,
        name: 'made',
        description: 'A text of each note.',
        from,
        compute: rule,
      }),
    ]);
    const { complete, fingerprints } = traced(path, 'made');
    assert.equal(complete, true);
    return {
      fingerprint: fingerprints['made'],
      rows: storedRows(path, 'SELECT * FROM made ORDER BY id').map(
        (row) => row.loud,
      ),
    };
  };
  const first = wide('wide');
  const second = wide('swapped', true);

  const title = await made(new Column('title'), [first, second]);
  const again = await made(new Column('title'), [first, second]);
  const body = await made(new Column('body'), [first, second]);
  const reordered = await made(new Column('title'), [second, first]);
  const renamed = await made(new Column('title', 'text'), [first, second]);

  assert.deepEqual(again, title);
  assert.deepEqual(
    [title.rows, body.rows, reordered.rows, renamed.rows],
    [
      ['ta', 'tb'],
      ['ba', 'bb'],
      ['ba', 'bb'],
      [undefined, undefined],
    ],
  );
  assert.equal(
    new Set(
      [title, body, reordered, renamed].map(({ fingerprint }) => fingerprint),
    ).size,
    4,
  );
});

test('a view over the parts of a dataset that only an older elt refreshed has no fingerprint until the pipeline of that dataset ran, and a view over a table of the host has one', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-lineage-');

  const { path, table, view, computed, run } = notes(scratch.path);
  const below = [computed('pieces', table, new Whole())];
  const above = [
    view('by_parts', 'SELECT id FROM pieces_parts'),
    view('by_host', 'SELECT id FROM notes'),
  ];
  await run(below);
  {
    using database = open(path);
    database.exec('DELETE FROM "_elt_derived_lineage"');
  }

  await run(above);
  const former = traced(path, 'by_parts');
  const host = traced(path, 'by_host');
  await run(below);
  await run(above);

  assert.deepEqual(former, {
    complete: false,
    missing: [],
    reads: { by_parts: ['pieces'], pieces: null },
    fingerprints: { by_parts: null, pieces: null },
  });
  assert.equal(host.complete, true);
  assert.equal(traced(path, 'by_parts').complete, true);
});

test('a dataset that another pipeline declares again in another case is the same one, so a new rule of it moves the view above it', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-lineage-');

  const { path, table, view, computed, run } = notes(scratch.path);
  const heard = view('heard', 'SELECT id FROM shouted');
  await run([computed('shouted', table, new Shout())]);
  await run([heard]);
  const before = traced(path, 'heard');
  const next = new Shout();
  next.version = 'shout-2';

  await run([computed('Shouted', table, next)]);
  const between = traced(path, 'heard');
  await run([heard]);
  const after = traced(path, 'HEARD');

  assert.equal(before.complete, true);
  assert.deepEqual(between.missing, []);
  assert.equal(between.fingerprints['heard'], null);
  assert.equal(after.complete, true);
  assert.notEqual(after.fingerprints['heard'], before.fingerprints['heard']);
  assert.equal(Object.keys(after.reads).length, 2);
});

test('a view that another pipeline recorded while a run computes has no fingerprint once that run makes the dataset below it of a new rule', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-lineage-');

  const { path, table, view, computed, run } = notes(scratch.path);
  await run([computed('shouted', table, new Shout())]);
  const heard = view('heard', 'SELECT id FROM shouted');
  const next = new Shout();
  next.version = 'shout-2';
  const recorded: (string | null | undefined)[] = [];
  class Slow extends Shout {
    override async compute(inputs: readonly string[]) {
      await run([heard]);
      recorded.push(traced(path, 'heard').fingerprints['heard']);
      return super.compute(inputs);
    }
  }

  await run([
    computed('slow', table, new Slow()),
    computed('shouted', table, next),
  ]);

  const { fingerprints } = traced(path, 'heard');
  assert.equal(typeof recorded[0], 'string');
  assert.equal(fingerprints['heard'], null);
  assert.equal(typeof fingerprints['shouted'], 'string');
});

test('a view that reads a view which the pipeline does not declare has the lineage that it had while the pipeline declared both', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-lineage-');

  const { path, table, view, computed, run } = notes(scratch.path);
  const shouted = computed('shouted', table, new Shout());
  const top = view('top', 'SELECT id FROM middle');
  await run([shouted, view('middle', 'SELECT id FROM shouted'), top]);
  const together = traced(path, 'top');

  await run([top]);
  const alone = traced(path, 'top');
  await run([shouted, top]);

  assert.deepEqual(together.reads['top'], ['middle']);
  assert.deepEqual(alone, together);
  assert.deepEqual(traced(path, 'top'), together);
});

test('a dataset whose input another pipeline makes of a new rule during the refresh is not known, until its next refresh', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-lineage-');
  const { path, table, view, computed, run } = notes(scratch.path);
  const shout = new Shout();
  const below = [computed('shouted', table, shout)];
  await run(below);
  class Meanwhile extends Shout {
    override async compute(inputs: readonly string[]) {
      shout.version = 'shout-2';
      await run(below);
      return super.compute(inputs);
    }
  }
  const heard = view('heard', 'SELECT id FROM shouted');
  const above = [heard, computed('echoed', heard, new Meanwhile())];

  await refreshOnce(above);
  const during = traced(path, 'echoed').fingerprints;
  await refreshOnce(above);

  assert.deepEqual([during.heard, during.echoed], [null, null]);
  assert.equal(typeof during.shouted, 'string');
  assert.equal(traced(path, 'echoed').complete, true);
});

test('a dataset has no fingerprint, nor has the one above it, while an input that is gone for its new rule keeps the row of the rule before, until a refresh makes that row', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-lineage-');
  const { path, table, view, computed, run } = notes(scratch.path);
  const shout = new Shout();
  const derived = [
    computed('shouted', table, shout),
    view('heard', 'SELECT id FROM shouted'),
  ];
  await run(derived);
  const before = traced(path, 'heard');

  shout.version = 'shout-2';
  shout.gone.add('a');
  await run(derived);
  const during = traced(path, 'heard');
  shout.gone.clear();
  await run(derived);
  const after = traced(path, 'heard');

  assert.deepEqual(during, {
    complete: false,
    missing: [],
    reads: before.reads,
    fingerprints: { heard: null, shouted: null },
  });
  assert.deepEqual([before.complete, after.complete], [true, true]);
  assert.notEqual(after.fingerprints.shouted, before.fingerprints.shouted);
  assert.notEqual(after.fingerprints.heard, before.fingerprints.heard);
});

test('a dataset has its fingerprint when an input that is gone never had a row', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-lineage-');
  const { path, table, computed, run } = notes(scratch.path);
  const shout = new Shout();
  shout.gone.add('a');
  // Its failed row makes the refresh after the passes compare each input again.
  shout.failing.add('b');

  await run([computed('shouted', table, shout)]);

  assert.equal(typeof traced(path, 'shouted').fingerprints.shouted, 'string');
});

test('a dataset whose row another pipeline makes of another rule between the two refreshes of a run has no fingerprint, nor has the one above it, until the next run makes that row again', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-lineage-');
  const { path, table, view, computed, run } = notes(scratch.path);
  const other = new Shout();
  other.version = 'shout-2';
  let made = false;
  let meanwhile = 0;
  class Shouting extends Shout {
    override async compute(inputs: readonly string[]) {
      made = true;
      return super.compute(inputs);
    }
  }
  // Its turn comes first, so its first call after shouted was made is in the
  // second refresh.
  class Between extends Shout {
    override async madeBy() {
      if (made && meanwhile === 0) {
        meanwhile += 1;
        await run([computed('shouted', table, other)]);
      }
      return super.madeBy();
    }
  }
  const derived = [
    computed('between', table, new Between()),
    computed('shouted', table, new Shouting()),
    view('heard', 'SELECT id FROM shouted'),
  ];

  await run(derived);
  const during = traced(path, 'heard');
  const rules = storedRows(path, 'SELECT DISTINCT rule FROM shouted');
  await run(derived);
  const after = traced(path, 'heard');

  assert.equal(meanwhile, 1);
  assert.deepEqual(
    rules.map(({ rule }) => rule),
    ['shout-2'],
  );
  assert.deepEqual(during, {
    complete: false,
    missing: [],
    reads: { heard: ['shouted'], shouted: ['notes'] },
    fingerprints: { heard: null, shouted: null },
  });
  assert.equal(after.complete, true);
});

test('a dataset that keeps an output only on the word of a position with no mark of its outputs has no fingerprint, nor has the one above it, until a refresh that identifies the input finds each row right and changes none', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-lineage-');
  const { into, path, table, view, run } = notes(scratch.path);
  class Unplugged extends Rule<string, typeof loud, readonly ['id']> {
    away = false;
    computed = 0;
    override readonly key = { name: 'id', description: 'The note.' };
    override readonly output = loud;
    override readonly batch = 10;
    override readonly concurrency = 1;
    override readonly reads = ['id'] as const;
    override read({ id }: LoadedRow<'id'>) {
      return { key: String(id), input: String(id) };
    }
    override async identity() {
      return this.away
        ? new UnidentifiedInput({ identity: 'unknown' })
        : 'known';
    }
    override async fingerprint() {
      return 'unplugged-1';
    }
    override async compute(inputs: readonly string[]) {
      this.computed += inputs.length;
      return inputs.map((id) => ({ value: { loud: id } }));
    }
  }
  const rule = new Unplugged();
  const derived = [
    new ComputedDataset({
      into,
      name: 'scanned',
      description: 'Something of each note.',
      from: [table],
      compute: rule,
    }),
    view('heard', 'SELECT id FROM scanned'),
  ];
  await run(derived);
  const before = traced(path, 'heard');
  {
    using database = open(path);
    database.exec(
      `UPDATE zukhruf_checkpoints SET version = 3 WHERE position LIKE '%"fingerprint"%'`,
    );
  }

  rule.away = true;
  await run(derived);
  const during = traced(path, 'heard');
  rule.away = false;
  await run(derived);

  assert.equal(before.complete, true);
  assert.deepEqual(during, {
    complete: false,
    missing: [],
    reads: before.reads,
    fingerprints: { heard: null, scanned: null },
  });
  assert.deepEqual(traced(path, 'heard'), before);
  assert.equal(rule.computed, 2);
});

test('a dataset that waits, as a relation that it reads is gone, has no fingerprint, nor has the one above it, until the relation is back', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-lineage-');
  const { path, view, computed } = notes(scratch.path);
  const base = view('base', "SELECT 'a' AS id");
  const shout = new Shout();
  const above = [
    computed('shouted', base, shout),
    view('heard', 'SELECT id FROM shouted'),
  ];
  await refreshOnce([base, ...above]);
  const before = traced(path, 'heard');
  {
    using database = open(path);
    database.exec('DROP VIEW base');
  }

  shout.version = 'shout-2';
  await refreshOnce(above);
  const waiting = traced(path, 'heard');
  shout.version = 'shout-1';
  await refreshOnce([base, ...above]);

  assert.equal(before.complete, true);
  assert.deepEqual(waiting, {
    complete: false,
    missing: ['base'],
    reads: { heard: ['shouted'], shouted: ['base'] },
    fingerprints: { heard: null, shouted: null },
  });
  assert.deepEqual(traced(path, 'heard'), before);
});

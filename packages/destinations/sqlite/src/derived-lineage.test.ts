import assert from 'node:assert/strict';
import { mkdir, rm } from 'node:fs/promises';
import { join } from 'node:path';
import { setImmediate } from 'node:timers/promises';
import { pathToFileURL } from 'node:url';

import { Latch, SemaphoreSlim } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { test } from '@zukhruf/parameterized-test';
import { Command } from '@zukhruf/process';
import { SqliteDeclaration } from '@zukhruf/schema-drift/sqlite';
import { open } from '@zukhruf/sqlite-open';
import { waitFor } from '@zukhruf/testing/async';
import { TestClock } from '@zukhruf/testing/clock';

import {
  CompositeDataset,
  Connection,
  Copy,
  type DeclaredDataset,
  DerivedDataset,
  DerivedDatasetError,
  DerivedDatasetsError,
  IterableSource,
  type LoadedRow,
  Pipeline,
  type Reads,
  type RefreshTrigger,
  Rule,
  type RuleColumns,
  TakenError,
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
  holdClaim,
  readDerivedStatus,
  warehouse,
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
  override readonly batch: number = 10;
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
  const pipeline = (derived: readonly DeclaredDataset<SQLiteTable>[]) =>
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
    });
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
    ) => pipeline(derived).run({ signal }),
    clear: (derived: readonly DeclaredDataset<SQLiteTable>[]) =>
      pipeline(derived).clear(),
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
    // The other pipeline has another definition of said, so it can take it.
    await run(derived).catch((error: unknown) => {
      assert.ok(error instanceof DerivedDatasetError, String(error));
      assert.ok(error.cause instanceof TakenError, String(error.cause));
    });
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

test('a run ends with an error that names the dataset when a run of another definition took it between its two refreshes, and the rows, the status and the fingerprints are of the later run', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-lineage-');
  const { path, table, view, computed, run } = notes(scratch.path);
  let made = false;
  let meanwhile = 0;
  class Shouting extends Shout {
    override async compute(inputs: readonly string[]) {
      made = true;
      return super.compute(inputs);
    }
  }
  const other = new Shout();
  other.version = 'shout-2';
  const heard = view('heard', 'SELECT id FROM shouted');
  const later = [computed('shouted', table, other), heard];
  const left = async () => ({
    rules: storedRows(path, 'SELECT DISTINCT rule FROM shouted').map(
      ({ rule }) => rule,
    ),
    status: readDerivedStatus(path, { of: ['shouted'] }).datasets,
    lineage: traced(path, 'heard'),
  });
  let expected: Awaited<ReturnType<typeof left>> | undefined;
  // Its turn comes first, so its first call after shouted was made is in the
  // second refresh.
  class Between extends Shout {
    override async madeBy() {
      if (made && meanwhile === 0) {
        meanwhile += 1;
        await run(later);
        expected = await left();
      }
      return super.madeBy();
    }
  }
  const earlier = run([
    computed('between', table, new Between()),
    computed('shouted', table, new Shouting()),
    heard,
  ]);

  await assert.rejects(earlier, (error) => {
    assert.ok(error instanceof DerivedDatasetError, String(error));
    assert.ok(error.cause instanceof TakenError, String(error.cause));
    assert.equal(error.cause.dataset, 'shouted');
    assert.match(
      error.message,
      /^Derived dataset shouted failed: A later run with another definition took shouted, /,
    );
    return true;
  });
  assert.deepEqual(expected?.rules, ['shout-2']);
  assert.equal(expected.lineage.complete, true);
  assert.deepEqual(await left(), expected);
});

test('two runs of one definition, one from start to end between the two refreshes of the other, both succeed and leave the dataset complete', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-lineage-');
  const { path, table, view, computed, run } = notes(scratch.path);
  let made = false;
  let meanwhile = 0;
  class Shouting extends Shout {
    override async compute(inputs: readonly string[]) {
      made = true;
      return super.compute(inputs);
    }
  }
  const other = new Shout();

  const heard = view('heard', 'SELECT id FROM shouted');
  const later = [computed('shouted', table, other), heard];
  const left = async () => ({
    rules: storedRows(path, 'SELECT DISTINCT rule FROM shouted').map(
      ({ rule }) => rule,
    ),
    status: readDerivedStatus(path, { of: ['shouted'] }).datasets,
    lineage: traced(path, 'heard'),
  });
  let expected: Awaited<ReturnType<typeof left>> | undefined;
  // Its turn comes first, so its first call after shouted was made is in the
  // second refresh.
  class Between extends Shout {
    override async madeBy() {
      if (made && meanwhile === 0) {
        meanwhile += 1;
        await run(later);
        expected = await left();
      }
      return super.madeBy();
    }
  }
  const earlier = run([
    computed('between', table, new Between()),
    computed('shouted', table, new Shouting()),
    heard,
  ]);

  await earlier;

  const { rules, lineage } = await left();
  assert.equal(meanwhile, 1);
  assert.deepEqual(rules, ['shout-1']);
  assert.equal(lineage.complete, true);
  assert.deepEqual(lineage, expected?.lineage);
});

test('a run records no fingerprint over the rows of another definition when a third run, of its own definition, claimed the dataset after that and failed', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-lineage-');
  const { path, view, computed } = notes(scratch.path);
  const base = view('base', "SELECT 'a' AS id");
  const other = new Shout();
  other.version = 'shout-2';
  const broken = new Shout();
  broken.down = true;
  let failed: unknown;
  // Finds its input gone, so it writes no row that its closed load would refuse.
  class Overtaken extends Shout {
    override async compute(inputs: readonly string[]) {
      await refreshOnce([base, computed('shouted', base, other)]);
      failed = await refreshOnce([
        base,
        computed('shouted', base, broken),
      ]).catch((error: unknown) => error);
      return inputs.map(() => ({ gone: true as const }));
    }
  }

  await refreshOnce([base, computed('shouted', base, new Overtaken())]);

  assert.ok(failed instanceof DerivedDatasetError, String(failed));
  assert.deepEqual(storedRows(path, 'SELECT id, rule FROM shouted'), [
    { id: 'a', rule: 'shout-2' },
  ]);
  assert.equal(traced(path, 'shouted').fingerprints.shouted, null);
});

test('a store that an older elt made and the host upgraded with its rows computes no input again, and its first run gives each fingerprint that it had', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-lineage-');
  const { path, table, view, computed, run } = notes(scratch.path);
  let computes = 0;
  class Counted extends Shout {
    override async compute(inputs: readonly string[]) {
      computes += inputs.length;
      return super.compute(inputs);
    }
  }
  const derived = [
    computed('shouted', table, new Counted()),
    view('heard', 'SELECT id FROM shouted'),
  ];
  await run(derived);
  const before = traced(path, 'heard');
  // The declaration before the lineage had definition and claim.
  const former = new SqliteDeclaration(
    warehouse.statements.map((statement) =>
      statement
        .replace('"definition" TEXT, "claim" TEXT,', '')
        .replace(/,\s+CHECK \("claim" IS NOT NULL OR \S+ IS NULL\)/, ''),
    ),
    { name: '@eltjs/elt-sqlite/warehouse' },
  );
  {
    using database = open(path);
    former.apply(database, { rows: 'keep' });
    warehouse.apply(database, { rows: 'keep' });
  }
  const kept = traced(path, 'heard');
  const claims = storedRows(
    path,
    'SELECT DISTINCT claim FROM "_elt_derived_lineage"',
  );

  computes = 0;
  await run(derived);

  assert.deepEqual(claims, [{ claim: null }]);
  assert.deepEqual(kept, before);
  assert.equal(computes, 0);
  assert.equal(before.complete, true);
  assert.deepEqual(traced(path, 'heard'), before);
});

test('a watch that lost a dataset to a later run of another definition gives the failure once, does not take the dataset back, writes no status of it nor of the one above it, and goes on with its other datasets', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-lineage-');
  const { into, path, table, view, computed } = notes(scratch.path);
  let ids = ['a'];
  const source = new IterableSource({
    identity: 'letters',
    streams: {
      letters: {
        description: 'Some notes.',
        jsonSchema: {
          type: 'object',
          description: 'A note.',
          properties: { id: { type: 'string', description: 'Note id.' } },
          required: ['id'],
        },
        primaryKey: ['id'],
        snapshot: () => ids.map((id) => ({ id })),
      },
    },
  });
  const chosen = view('chosen', 'SELECT id FROM notes');
  const heard = view('heard', 'SELECT id FROM shouted');
  const taken = () => ({
    rows: storedRows(path, 'SELECT id, rule FROM shouted'),
    complete: traced(path, 'heard').complete,
    status: storedRows(
      path,
      `SELECT * FROM derived_status WHERE "dataset" IN ('shouted', 'heard')`,
    ),
    lineage: storedRows(
      path,
      `SELECT * FROM "_elt_derived_lineage" WHERE "dataset" IN ('shouted', 'heard')`,
    ),
  });
  const other = new Shout();
  other.version = 'shout-2';
  let taking = false;
  let before: ReturnType<typeof taken> | undefined;
  // Its turn comes first, so no refresh of shouted runs while the later run does.
  class Between extends Shout {
    override async madeBy() {
      if (taking && before === undefined) {
        await refreshOnce([chosen, computed('shouted', chosen, other), heard]);
        before = taken();
      }
      return super.madeBy();
    }
  }
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name: 'letters',
        source,
        destination: into,
        steps: [new Copy(source.streams.letters, table)],
      }),
    ],
    derived: [
      computed('between', table, new Between()),
      chosen,
      computed('shouted', chosen, new Shout()),
      heard,
      computed('beside', table, new Shout()),
    ],
    admission: new SemaphoreSlim(1),
  });
  const failures: unknown[] = [];
  const controller = new AbortController();
  const watching = (async () => {
    for await (const event of pipeline.watch({ signal: controller.signal }))
      if (event.kind === 'refresh') failures.push(event.error);
  })();
  const besides = (expected: readonly string[]) =>
    waitFor(
      () => {
        assert.deepEqual(
          storedRows(path, 'SELECT id FROM beside ORDER BY id').map(
            ({ id }) => id,
          ),
          expected,
        );
        assert.equal(traced(path, 'beside').complete, true);
      },
      { signal: t.signal, interval: 10 },
    );
  try {
    // The first pass has to make the relations before a test reads them.
    await waitFor(() => assert.equal(traced(path, 'beside').complete, true), {
      signal: t.signal,
      interval: 10,
    });
    taking = true;
    for (const next of [
      ['a', 'b'],
      ['a', 'b', 'c'],
    ]) {
      ids = next;
      source.changed(source.streams.letters);
      await besides(next);
    }
  } finally {
    controller.abort();
    await watching;
  }

  assert.equal(before?.complete, true);
  assert.deepEqual(taken(), before);
  assert.deepEqual(
    failures.map((error) => error instanceof TakenError && error.dataset),
    ['shouted'],
  );
});

// The destination of path, whose lineage calls moment after each read and each
// change of it: before and after a dataset refreshes.
function watched(path: string, moment: () => Promise<void>) {
  class Watched extends SQLiteLineage {
    override async open() {
      const open = await super.open();
      return {
        read: async (signal: AbortSignal | undefined) => {
          const rows = await open.read(signal);
          await moment();
          return rows;
        },
        change: async (...change: Parameters<typeof open.change>) => {
          await open.change(...change);
          await moment();
        },
        [Symbol.asyncDispose]: () => open[Symbol.asyncDispose](),
      };
    }
  }
  return new (class extends SQLiteDestination {
    override lineage() {
      return new Watched(path);
    }
  })({ path });
}

// Makes each row of its version, and calls moment in each call of it.
class Versioned extends Shout {
  readonly #moment: () => Promise<void>;
  constructor(version: string, moment = async () => {}) {
    super();
    this.version = version;
    this.#moment = moment;
  }
  override async madeBy() {
    await this.#moment();
    return this.version;
  }
  override async compute(inputs: readonly string[]) {
    await this.#moment();
    return inputs.map((id) => ({ value: { loud: `${this.version} ${id}` } }));
  }
}

// Two computed datasets and a view, where version is of the second one and of the
// SQL of the view.
const versioned = (
  { table, view, computed }: ReturnType<typeof notes>,
  version: string,
  into?: SQLiteDestination,
  moment?: () => Promise<void>,
) => [
  computed('below', table, new Versioned('below-1', moment), into),
  computed('said', table, new Versioned(version, moment), into),
  view('heard', `SELECT id FROM said WHERE '${version}' <> ''`, into),
];

const takenError = (error: unknown) =>
  error instanceof DerivedDatasetError && error.cause instanceof TakenError;

// All that the refreshes of said and heard leave in the file.
const leftIn = (path: string) => ({
  rows: storedRows(path, 'SELECT * FROM raw_said ORDER BY id'),
  view: storedRows(path, "SELECT sql FROM sqlite_schema WHERE name = 'heard'"),
  status: storedRows(
    path,
    "SELECT * FROM derived_status WHERE dataset IN ('said', 'heard') ORDER BY dataset",
  ),
  position: storedRows(
    path,
    "SELECT stream, version, position FROM zukhruf_checkpoints WHERE consumer_group = 'said' ORDER BY stream",
  ),
  fingerprints: traced(path, 'heard').fingerprints,
});

void test.each(
  [
    ['unchanged', 'said-1'],
    ['of a new definition', 'said-0'],
  ] as const,
  ([start, stored]) =>
    test(`a run ${start} that a run of another definition takes over at any moment rejects and leaves all as the later run left it, and before its own claim it makes all of its own definition`, async () => {
      await using scratch = await new TemporaryFiles().directory('elt-taken-');
      const alone = notes(scratch.path);
      await alone.run(versioned(alone, 'said-1'));
      const own = leftIn(alone.path);
      const ends: string[] = [];

      for (let calls = Infinity, at = 1; at <= calls; at += 1) {
        const folder = join(scratch.path, String(at));
        await mkdir(folder);
        const file = notes(folder);
        await file.run(versioned(file, stored));
        let called = 0;
        let taken: ReturnType<typeof leftIn> | undefined;
        const moment = async () => {
          called += 1;
          if (called !== at) return;
          await file.run(versioned(file, 'said-2'));
          taken = leftIn(file.path);
        };

        const end = await file
          .run(versioned(file, 'said-1', watched(file.path, moment), moment))
          .then(
            () => undefined,
            (error: unknown) => error,
          );

        const left = leftIn(file.path);
        const where = `taken over at moment ${at} of ${called}`;
        assert.notEqual(taken, undefined, where);
        if (end === undefined && called > at) {
          ends.push('made');
          assert.deepEqual(
            { view: left.view, fingerprints: left.fingerprints },
            { view: own.view, fingerprints: own.fingerprints },
            where,
          );
          assert.deepEqual(
            left.rows.map(({ rule, loud }) => [rule, loud]),
            own.rows.map(({ rule, loud }) => [rule, loud]),
            where,
          );
        } else {
          ends.push('left');
          assert.deepEqual(left, taken, where);
          // After its last call it has nothing left to write.
          if (called > at) {
            const errors: unknown[] =
              end instanceof AggregateError ? end.errors : [end];
            for (const error of errors) {
              assert.ok(error instanceof DerivedDatasetError, where);
              assert.ok(
                error.cause instanceof TakenError,
                `${where}: ${error.message}`,
              );
            }
          }
        }
        calls = called;
      }

      // It loses from its first claim on, and never before.
      assert.ok(ends.includes('made'));
      assert.deepEqual(ends, ends.toSorted().toReversed());
    }),
);

void test.each(
  [
    ['unchanged', 'said-1'],
    ['of a new definition', 'said-0'],
  ] as const,
  ([start, stored]) =>
    test(`a run ${start} succeeds when a run of its own definition runs from start to end at any moment, and the datasets are complete`, async () => {
      await using scratch = await new TemporaryFiles().directory('elt-taken-');
      const alone = notes(scratch.path);
      await alone.run(versioned(alone, 'said-1'));
      const { fingerprints } = leftIn(alone.path);

      for (let calls = Infinity, at = 1; at <= calls; at += 1) {
        const folder = join(scratch.path, String(at));
        await mkdir(folder);
        const file = notes(folder);
        await file.run(versioned(file, stored));
        let called = 0;
        const moment = async () => {
          called += 1;
          if (called === at) await file.run(versioned(file, 'said-1'));
        };

        await file.run(
          versioned(file, 'said-1', watched(file.path, moment), moment),
        );

        assert.ok(called >= at);
        assert.deepEqual(leftIn(file.path).fingerprints, fingerprints);
        assert.equal(traced(file.path, 'heard').complete, true);
        calls = called;
      }
    }),
);

void test.each(
  [
    ['before it opens its load', 'has opened its load'],
    ['before it makes its tables', 'only claimed the dataset'],
    ['before it commits its rows', 'only claimed the dataset'],
  ] as const,
  ([when, far]) =>
    test(`a run writes nothing more ${when} once a later run ${far}, and that run then succeeds and computes no input twice`, async () => {
      await using scratch = await new TemporaryFiles().directory('elt-taken-');
      const { path, table, computed, run } = notes(scratch.path);
      const opens = when === 'before it opens its load';
      await run([
        computed('said', table, opens ? new Versioned('said-1') : new Whole()),
      ]);
      const stored = () => ({
        objects: storedRows(path, 'SELECT name, sql FROM sqlite_schema'),
        rows: storedRows(path, 'SELECT * FROM raw_said'),
        status: storedRows(path, 'SELECT * FROM derived_status'),
      });
      const paused = new Latch();
      const resume = new Latch();
      const pause = async () => {
        paused.open();
        await resume.wait();
      };
      const computes: string[] = [];
      class Later extends Versioned {
        override async compute(inputs: readonly string[]) {
          computes.push(...inputs);
          if (opens) await pause();
          return super.compute(inputs);
        }
      }
      let calls = 0;
      // The first call is after its read, and the second after its claim.
      const claimed = watched(path, async () => {
        calls += 1;
        if (!opens && calls === 2) await pause();
      });
      let later: Promise<unknown> | undefined;
      let before: ReturnType<typeof stored> | undefined;
      const takeOver = async () => {
        if (later !== undefined) return;
        later = run([computed('said', table, new Later('said-2'), claimed)]);
        await Promise.race([paused.wait(), later]);
        before = stored();
      };
      let asked = 0;
      class Older extends Versioned {
        override async madeBy() {
          asked += 1;
          // The pipeline asks first, for the definition, and then the refresh.
          if (when === 'before it makes its tables' && asked === 2)
            await takeOver();
          return super.madeBy();
        }
        override async compute(inputs: readonly string[]) {
          if (when === 'before it commits its rows') await takeOver();
          return super.compute(inputs);
        }
      }

      try {
        await assert.rejects(
          run([
            computed(
              'said',
              table,
              new Older('said-1'),
              opens ? watched(path, takeOver) : undefined,
            ),
          ]),
          takenError,
        );
        assert.notEqual(before, undefined);
        assert.deepEqual(stored(), before);
      } finally {
        resume.open();
        await later;
      }

      assert.deepEqual(computes, ['a', 'b']);
      assert.deepEqual(storedRows(path, 'SELECT DISTINCT rule FROM said'), [
        { rule: 'said-2' },
      ]);
      assert.equal(traced(path, 'said').complete, true);
    }),
);

test('a view that a later run took keeps the SQL of that run when a relation of the older SQL is gone', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-taken-');
  const { path, table, view, computed, run } = notes(scratch.path);
  const said = computed('said', table, new Versioned('said-1'));
  await run([said, view('heard', 'SELECT id FROM said')]);
  let reads = 0;
  const into = watched(path, async () => {
    reads += 1;
    if (reads !== 1) return;
    await run([view('heard', 'SELECT id FROM notes')]);
    using database = open(path);
    database.exec('DROP VIEW said');
  });

  await assert.rejects(
    run([said, view('heard', 'SELECT id FROM said', into)]),
    takenError,
  );

  assert.ok(reads >= 1);
  assert.deepEqual(storedRows(path, 'SELECT id FROM heard ORDER BY id'), [
    { id: 'a' },
    { id: 'b' },
  ]);
});

test('a run that a later run took a dataset from writes neither its own failure nor a skip into the status of that run, and warns of neither', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-taken-');
  const { path, table, view, computed, run } = notes(scratch.path);
  const beside = new Shout();
  const over = (version: string) =>
    view(
      'heard',
      `SELECT s.id FROM beside b JOIN said s USING (id) WHERE '${version}' <> ''`,
    );
  const status = () =>
    storedRows(
      path,
      "SELECT * FROM derived_status WHERE dataset IN ('said', 'heard') ORDER BY dataset",
    );
  let taken: ReturnType<typeof status> | undefined;
  class Failing extends Versioned {
    override async compute(inputs: readonly string[]) {
      if (this.version !== 'said-1b') return super.compute(inputs);
      await run([
        computed('beside', table, new Shout()),
        computed('said', table, new Versioned('said-2')),
        over('said-2'),
      ]);
      taken = status();
      throw new Error('the rule is broken');
    }
  }
  const said = new Failing('said-1');
  let made = false;
  // Its turn comes last, so all of the first refresh was made before it.
  class Last extends Shout {
    override async compute(inputs: readonly string[]) {
      made = true;
      beside.down = true;
      beside.version = 'shout-2';
      said.version = 'said-1b';
      return super.compute(inputs);
    }
  }
  const unrecorded: (string | undefined)[] = [];
  const warned = (warning: Error & { code?: string; detail?: string }) => {
    if (warning.code === 'ELT_UNRECORDED_REFRESH')
      unrecorded.push(warning.detail);
  };
  process.on('warning', warned);

  try {
    await assert.rejects(
      run([
        computed('said', table, said),
        computed('beside', table, beside),
        over('said-1'),
        computed('last', table, new Last()),
      ]),
      /Derived dataset beside failed: the model is unreachable/,
    );
    // Node emits a warning on the tick after it.
    await setImmediate();
  } finally {
    process.off('warning', warned);
  }

  assert.equal(made, true);
  assert.notEqual(taken, undefined);
  assert.deepEqual(status(), taken);
  assert.deepEqual(unrecorded, []);
});

void test.each(
  [
    ['its own definition succeeds in its retry', 'said-1'],
    ['another definition rejects in its retry', 'said-2'],
  ] as const,
  ([ends, version]) =>
    test(`a run that cannot tell its definition for a moment and meets a run of ${ends}, and the rows and the fingerprint are of the later run`, async () => {
      await using scratch = await new TemporaryFiles().directory('elt-taken-');
      const { path, view, computed } = notes(scratch.path);
      const base = view('base', "SELECT 'a' AS id");
      let asked = 0;
      let taken: ReturnType<typeof traced> | undefined;
      // The pipeline asks first, for the definition, and then the refresh does.
      const said = new Versioned('said-1', async () => {
        asked += 1;
        if (asked === 1) throw new Error('the store is away');
        if (asked !== 2) return;
        await refreshOnce([
          base,
          computed('said', base, new Versioned(version)),
        ]);
        taken = traced(path, 'said');
      });
      let leapt = 0;
      const older = new Pipeline<SQLiteTable>({
        clock: {
          Date,
          performance: { now: () => performance.now() + leapt },
          setTimeout: (callback: () => void, ms: number) => {
            leapt += ms;
            return setTimeout(callback, 0);
          },
          clearTimeout,
        },
        history: new SQLiteSyncHistory(),
        connections: [],
        derived: [base, computed('said', base, said)],
        admission: new SemaphoreSlim(1),
      }).run();

      if (version === 'said-1') await older;
      else await assert.rejects(older, takenError);

      assert.ok(leapt > 0);
      assert.equal(taken?.complete, true);
      assert.deepEqual(traced(path, 'said'), taken);
      assert.deepEqual(storedRows(path, 'SELECT rule FROM said'), [
        { rule: version },
      ]);
    }),
);

test('a dataset has no fingerprint, nor has the one above it, when an input goes back within a run to what the run made of it before, and its row stays of the input in between, until the next run', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-lineage-');
  const { into, path, table, computed, view, run } = notes(scratch.path);
  const say = (text: string) => {
    using database = open(path);
    database.exec(
      `CREATE TABLE IF NOT EXISTS host (id TEXT, text TEXT); DELETE FROM host; INSERT INTO host VALUES ('x', '${text}')`,
    );
  };
  const chosen = new View({
    into,
    name: 'chosen',
    description: 'What the host says.',
    columns: { id: 'Its id.', text: 'Its text.' },
    sql: 'SELECT id, text FROM host',
  });
  const said = new ComputedDataset({
    into,
    name: 'said',
    description: 'What the host said.',
    from: [chosen],
    compute: new Column('text'),
  });
  const heard = view('heard', 'SELECT id FROM said');
  const rows = () => storedRows(path, 'SELECT loud FROM said');
  say('one');
  let made: ReturnType<typeof rows> | undefined;
  // Its turn comes last, and it computes in the first refresh only.
  class Last extends Shout {
    override async compute(inputs: readonly string[]) {
      made = rows();
      say('two');
      await refreshOnce([chosen, said, heard]);
      say('one');
      return super.compute(inputs);
    }
  }
  const derived = [chosen, said, heard, computed('last', table, new Last())];

  await run(derived);
  const during = { rows: rows(), lineage: traced(path, 'heard').fingerprints };
  await run(derived);
  const after = traced(path, 'heard');

  assert.deepEqual(made, [{ loud: 'one' }]);
  assert.deepEqual(during, {
    rows: [{ loud: 'two' }],
    lineage: { chosen: after.fingerprints.chosen, said: null, heard: null },
  });
  assert.deepEqual(rows(), [{ loud: 'one' }]);
  assert.equal(after.complete, true);
});

test('a run that cannot tell its definition for a moment joins no claim of another run, so that run records no fingerprint over rows of another rule', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-taken-');
  const { path, into, table, run } = notes(scratch.path);
  const declared = {
    into,
    name: 'said',
    description: 'Something of each note.',
    from: [table],
  };
  await run([
    new ComputedDataset({ ...declared, compute: new Versioned('said-1') }),
  ]);
  const ended = new Latch();
  const goesOn = new Latch();
  class Pausing extends ComputedDataset<string> {
    #refreshes = 0;
    override async refresh(
      options: Parameters<ComputedDataset<string>['refresh']>[0],
    ) {
      await super.refresh(options);
      this.#refreshes += 1;
      if (this.#refreshes !== 2) return;
      ended.open();
      await goesOn.wait();
    }
  }
  let other: Promise<unknown> | undefined;
  let during: unknown;
  class Moving extends Versioned {
    override readonly batch = 1;
    override async compute(inputs: readonly string[]) {
      if (inputs.includes('b')) {
        goesOn.open();
        await other;
        during = {
          rows: storedRows(path, 'SELECT loud FROM raw_said ORDER BY id'),
          fingerprint: traced(path, 'said').fingerprints.said,
        };
      }
      return super.compute(inputs);
    }
  }
  const rule = new Moving('said-1');
  class Unsure extends ComputedDataset<string> {
    #asked = 0;
    override async definition() {
      this.#asked += 1;
      if (this.#asked !== 2) return super.definition();
      {
        // As a run of said-1 that refreshes has the row.
        using database = open(path);
        database.exec(
          `UPDATE "_elt_derived_lineage" SET "reads" = NULL, "fingerprint" = NULL`,
        );
      }
      other = run([
        new Pausing({ ...declared, compute: new Versioned('said-1') }),
      ]);
      await ended.wait();
      rule.version = 'said-2';
      throw new Error('the store is away');
    }
  }

  await run([new Unsure({ ...declared, compute: rule })]);

  assert.deepEqual(during, {
    rows: [{ loud: 'said-2 a' }, { loud: 'said-1 b' }],
    fingerprint: null,
  });
});

test('a later run that cannot tell its definition at any two of its calls in a row keeps the dataset, and the older run rejects and writes nothing more to it', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-taken-');
  const alone = notes(scratch.path);
  await alone.run([
    alone.computed('said', alone.table, new Versioned('said-2')),
  ]);
  const own = traced(alone.path, 'said').fingerprints.said;
  const fingerprints = new Set<unknown>();

  for (let calls = Infinity, at = 1; at <= calls; at += 1) {
    const folder = join(scratch.path, String(at));
    await mkdir(folder);
    const { path, table, computed, run } = notes(folder);
    await run([computed('said', table, new Versioned('said-0'))]);
    const stored = () => ({
      rows: storedRows(path, 'SELECT * FROM raw_said'),
      status: storedRows(path, 'SELECT * FROM derived_status'),
      lineage: storedRows(path, 'SELECT * FROM "_elt_derived_lineage"'),
    });
    let asked = 0;
    class Later extends Versioned {
      override async madeBy() {
        asked += 1;
        if (asked === at || asked === at + 1)
          throw new Error('the store is away');
        return super.madeBy();
      }
    }
    let taken: ReturnType<typeof stored> | undefined;
    class Older extends Versioned {
      override async compute(inputs: readonly string[]) {
        if (taken === undefined) {
          // It rejects when its last refresh is the one that fails.
          await Promise.allSettled([
            run([computed('said', table, new Later('said-2'))]),
          ]);
          taken = stored();
        }
        return super.compute(inputs);
      }
    }

    const where = `the calls from ${at} of the later run fail`;
    await assert.rejects(
      run([computed('said', table, new Older('said-1'))]),
      takenError,
      where,
    );

    assert.notEqual(taken, undefined, where);
    assert.deepEqual(stored(), taken, where);
    fingerprints.add(traced(path, 'said').fingerprints.said);
    calls = asked;
  }

  assert.deepEqual(fingerprints, new Set([null, own]));
});

void test.each(
  [
    ['refreshed', true],
    ['does not declare', false],
  ] as const,
  ([knows, declares]) =>
    test(`a run writes nothing to a dataset four levels above one that a later run took, while that run makes one in between that this run ${knows}`, async () => {
      await using scratch = await new TemporaryFiles().directory('elt-taken-');
      const { path, view, computed } = notes(scratch.path);
      const base = view('base', "SELECT 'a' AS id UNION ALL SELECT 'b'");
      const middle = view('middle', 'SELECT loud AS id FROM one');
      const top = view('top', 'SELECT loud AS id FROM two');
      const one = (version: string) =>
        computed('one', base, new Versioned(version));
      const two = computed('two', middle, new Versioned('two-1'));
      const three = computed('three', top, new Versioned('three-1'));
      await refreshOnce([base, one('one-1'), middle, two, top, three]);
      const stored = () => ({
        rows: storedRows(path, 'SELECT * FROM raw_three ORDER BY id'),
        status: storedRows(
          path,
          "SELECT * FROM derived_status WHERE dataset = 'three'",
        ),
      });
      const before = stored();
      const paused = new Latch();
      const resume = new Latch();
      class Slow extends Versioned {
        override async compute(inputs: readonly string[]) {
          paused.open();
          await resume.wait();
          return super.compute(inputs);
        }
      }
      let later: Promise<unknown> | undefined;
      const between = new Versioned('between-1', async () => {
        later ??= refreshOnce([
          base,
          one('one-2'),
          middle,
          computed('two', middle, new Slow('two-1')),
          top,
          three,
        ]);
        await Promise.race([paused.wait(), later]);
      });

      try {
        await assert.rejects(
          refreshOnce([
            base,
            one('one-1'),
            ...(declares ? [middle, two, top] : []),
            computed('between', base, between),
            three,
          ]),
          (error) =>
            error instanceof DerivedDatasetError &&
            error.dataset === 'three' &&
            error.cause instanceof TakenError &&
            error.cause.dataset === 'one',
        );
        assert.deepEqual(stored(), before);
      } finally {
        resume.open();
        await later;
      }

      assert.deepEqual(storedRows(path, 'SELECT loud FROM three ORDER BY id'), [
        { loud: 'three-1 two-1 one-2 a' },
        { loud: 'three-1 two-1 one-2 b' },
      ]);
      assert.equal(traced(path, 'three').complete, true);
    }),
);

void test.each(
  [
    ['a dataset that failed for another reason', 'away', false],
    ['a member of a composite that failed for another reason', 'away', true],
    ['a dataset whose definition it could not tell', 'transient', false],
  ] as const,
  ([what, first, composite]) =>
    test(`a watch gives the loss of ${what} once, also when the dataset fails for another reason after that`, async (t) => {
      await using scratch = await new TemporaryFiles().directory('elt-taken-');
      const { into, path, table, computed } = notes(scratch.path);
      let ids = ['a'];
      const letters = () =>
        new IterableSource({
          identity: 'letters',
          streams: {
            letters: {
              description: 'Some notes.',
              jsonSchema: {
                type: 'object',
                description: 'A note.',
                properties: { id: { type: 'string', description: 'Note id.' } },
                required: ['id'],
              },
              primaryKey: ['id'],
              snapshot: () => ids.map((id) => ({ id })),
            },
          },
        });
      const source = letters();
      const program = (
        derived: DeclaredDataset<SQLiteTable>,
        from: typeof source,
      ) =>
        new Pipeline({
          clock: globalThis,
          history: new SQLiteSyncHistory(),
          connections: [
            new Connection({
              name: 'letters',
              source: from,
              destination: into,
              steps: [new Copy(from.streams.letters, table)],
            }),
          ],
          derived: [derived],
          admission: new SemaphoreSlim(1),
        });
      const takeOver = () =>
        program(
          computed('said', table, new Versioned('said-2')),
          letters(),
        ).run();
      let asked = 0;
      let away = first === 'away';
      // The pipeline asks first, for the definition, and then the refresh does.
      const older = new Versioned('said-1', async () => {
        asked += 1;
        if (away ? asked > 1 : first === 'transient' && asked === 1)
          throw new Error('the store is away');
        if (first === 'transient' && asked === 2) await takeOver();
      });
      let locked = false;
      let refused = false;
      const lineage = watched(path, async () => {
        if (!locked) return;
        refused = true;
        throw new Error('the lineage is locked');
      });
      const said = computed('said', table, older, lineage);
      class Together extends CompositeDataset<SQLiteTable> {
        override readonly name = 'together';
        override readonly members = [said] as const;
      }
      const pipeline = program(composite ? new Together() : said, source);
      const failures: string[] = [];
      const controller = new AbortController();
      const watching = (async () => {
        for await (const event of pipeline.watch({
          signal: controller.signal,
        })) {
          if (event.kind !== 'refresh') continue;
          let { error } = event;
          while (error instanceof DerivedDatasetError) error = error.cause;
          failures.push(error instanceof TakenError ? error.type : 'away');
        }
      })();
      const wait = (ready: () => void) =>
        waitFor(ready, { signal: t.signal, interval: 10 });
      const pass = async () => {
        const before = asked;
        ids = [...ids, `n${ids.length}`];
        source.changed(source.streams.letters);
        await wait(() => assert.ok(asked > before));
      };

      try {
        await wait(() => assert.ok(failures.length > 0));
        if (first === 'away') await takeOver();
        away = false;
        // The next attempt starts once the one before it gave its failure.
        await pass();
        await pass();
        locked = true;
        await pass();
        await wait(() => assert.equal(refused, true));
        locked = false;
        await pass();
        await pass();
      } finally {
        controller.abort();
        await watching;
      }

      assert.deepEqual(failures, [first, 'config']);
    }),
);

test('a run does not publish a view that could not tell what it reads once a later run took the view below it at any moment', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-taken-');
  let lost = 0;

  for (let reached = true, at = 1; reached; at += 1) {
    const folder = join(scratch.path, String(at));
    await mkdir(folder);
    const { path, view } = notes(folder);
    let called = 0;
    const into = watched(path, async () => {
      called += 1;
      if (called !== at) return;
      await refreshOnce([view('said', "SELECT 'later' AS id")]);
      using database = open(path);
      database.exec('CREATE TABLE host (id TEXT)');
    });

    // host is not there, so SQLite tells nothing of what heard reads.
    const end = await refreshOnce([
      view('said', "SELECT 'older' AS id", into),
      view('heard', 'SELECT id FROM said UNION SELECT id FROM host', into),
    ]).then(
      () => undefined,
      (error: unknown) => error,
    );

    const where = `taken over at moment ${at} of ${called}`;
    if (storedRows(path, 'SELECT id FROM said')[0]?.id === 'later') {
      lost += 1;
      assert.ok(end instanceof DerivedDatasetError, where);
      assert.deepEqual(
        storedRows(path, "SELECT 1 FROM sqlite_schema WHERE name = 'heard'"),
        [],
        where,
      );
    }
    // A run that loses said ends there, before moments that another one reaches.
    reached = called >= at;
  }

  assert.ok(lost > 0);
});

test('a run that lost a dataset to a later run fails that one alone and makes the ones that do not read it', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-taken-');
  const { path, table, view, computed, run } = notes(scratch.path);
  const beside = (version: string) =>
    computed('beside', table, new Versioned(version));
  const over = (sql: string) => [
    view('said', sql),
    view('heard', 'SELECT id FROM said'),
  ];
  await run([beside('beside-1'), ...over('SELECT id FROM notes')]);
  let later: Promise<unknown> | undefined;
  const between = new Versioned('between-1', async () => {
    later ??= run([beside('beside-2')]);
    await later;
  });

  await assert.rejects(
    run([
      beside('beside-1'),
      computed('between', table, between),
      ...over("SELECT id FROM notes WHERE id <> ''"),
    ]),
    (error) =>
      error instanceof DerivedDatasetError &&
      error.dataset === 'beside' &&
      error.cause instanceof TakenError,
  );

  assert.equal(traced(path, 'heard').complete, true);
});

// Calls during in each call that makes its rows, and not when it tells its
// definition.
class Interrupted extends Versioned {
  readonly #during: () => Promise<void>;
  constructor(version: string, during: () => Promise<void>) {
    super(version);
    this.#during = during;
  }
  override async compute(inputs: readonly string[]) {
    await this.#during();
    return super.compute(inputs);
  }
}

void test.each(
  [
    ['a dataset', false],
    ['a member of a composite', true],
  ] as const,
  ([what, composite]) =>
    test(`a run that lost ${what} to a later run rejects with that loss when the last refresh of it fails for another reason`, async () => {
      await using scratch = await new TemporaryFiles().directory('elt-taken-');
      const { path, table, computed, run } = notes(scratch.path);
      let locked = false;
      let refused = false;
      const into = watched(path, async () => {
        if (!locked) return;
        refused = true;
        throw new Error('the lineage is locked');
      });
      const said = computed(
        'said',
        table,
        new Interrupted('said-1', async () => {
          await run([computed('said', table, new Versioned('said-2'))]);
        }),
        into,
      );
      class Together extends CompositeDataset<SQLiteTable> {
        override readonly name = 'together';
        override readonly members = [said] as const;
      }
      const declared = composite ? new Together() : said;
      // Its turn comes last, so it ends the first refresh of said.
      const last = new Interrupted('last-1', async () => {
        locked = true;
      });

      await assert.rejects(
        run([declared, computed('last', table, last)]),
        (error) => {
          assert.ok(error instanceof DerivedDatasetError, String(error));
          assert.equal(error.dataset, declared.name);
          let { cause } = error;
          while (cause instanceof DerivedDatasetError) cause = cause.cause;
          assert.ok(cause instanceof TakenError, String(cause));
          assert.equal(cause.dataset, 'said');
          return true;
        },
      );
      assert.equal(refused, true);
    }),
);

test('a run that lost a dataset to a later run rejects with that loss and with the failure of the dataset below, when that one fails in the last refresh and skips it', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-taken-');
  const { path, table, view, computed, run } = notes(scratch.path);
  let locked = false;
  const into = watched(path, async () => {
    if (locked) throw new Error('the lineage is locked');
  });
  const sql = 'SELECT id FROM notes';
  const later = view('below', sql);
  const below = view('below', sql, into);
  const said = new Interrupted('said-1', async () => {
    await run([later, computed('said', later, new Versioned('said-2'))]);
  });
  // Its turn comes last, so it ends the first refresh of the others.
  const last = new Interrupted('last-1', async () => {
    locked = true;
  });

  await assert.rejects(
    run([below, computed('said', below, said), computed('last', table, last)]),
    (error) => {
      assert.ok(error instanceof DerivedDatasetsError, String(error));
      const [failed, lost, ...rest] = error.errors;
      assert.equal(failed?.dataset, 'below');
      assert.match(String(failed.cause), /the lineage is locked/);
      assert.equal(lost?.dataset, 'said');
      assert.ok(lost.cause instanceof TakenError, String(lost.cause));
      assert.deepEqual(rest, []);
      return true;
    },
  );
});

test('a run that lost a dataset to a later run succeeds when its last refresh finds the dataset of its own definition again', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-taken-');
  const { path, table, computed, run } = notes(scratch.path);
  const saying = (version: string) =>
    computed('said', table, new Versioned(version));
  let between: string[] = [];
  const said = new Interrupted('said-1', async () => {
    await run([saying('said-2')]);
  });
  // Its turn comes last, so it ends the first refresh of said.
  const last = new Interrupted('last-1', async () => {
    between = storedRows(path, 'SELECT loud FROM said ORDER BY id').map(
      ({ loud }) => String(loud),
    );
    await run([saying('said-1')]);
  });

  await run([computed('said', table, said), computed('last', table, last)]);

  assert.deepEqual(between, ['said-2 a', 'said-2 b']);
  assert.equal(traced(path, 'said').complete, true);
});

test('the claim of a dataset that makes no relation holds what its run took in the store, and that of a clear holds nothing', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-taken-');
  const { into, path, view, computed, clear } = notes(scratch.path);
  const base = view('base', "SELECT 'a' AS id");
  const said = (version: string) =>
    computed('said', base, new Versioned(version));
  const cleared: (readonly string[])[] = [];
  let kept = true;
  // As a kind that drops what a former version of it made.
  class Former extends DerivedDataset<SQLiteTable> {
    override readonly name = 'former';
    override readonly relations = [];
    override readonly into = into;
    override async definition() {
      return 'former';
    }
    override async reads(): Promise<Reads<SQLiteTable>> {
      return { kind: 'known', datasets: [], names: [] };
    }
    override async refresh({ trigger }: { readonly trigger: RefreshTrigger }) {
      if (trigger.kind === 'clear') {
        cleared.push(trigger.claim.datasets);
        return;
      }
      await refreshOnce([base, said('said-2')]);
      using database = open(path);
      holdClaim(database, trigger.claim);
      kept = false;
    }
    override async skip() {}
    override failureType() {
      return 'config' as const;
    }
  }

  await assert.rejects(
    refreshOnce([base, said('said-1'), new Former()]),
    (error) =>
      error instanceof DerivedDatasetError &&
      error.dataset === 'former' &&
      error.cause instanceof TakenError &&
      error.cause.dataset === 'said',
  );
  await clear([new Former()]);

  assert.equal(kept, true);
  assert.deepEqual(cleared, [[]]);
});

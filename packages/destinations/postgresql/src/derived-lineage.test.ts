import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';

import { Latch, SemaphoreSlim } from '@zukhruf/async';
import { test } from '@zukhruf/parameterized-test';
import { PostgresDeclaration } from '@zukhruf/schema-drift/postgres';
import { waitFor } from '@zukhruf/testing/async';
import { Postgres } from '@zukhruf/testing/postgres';
import postgres from 'postgres';

import {
  Connection,
  Copy,
  type DerivedDataset,
  DerivedDatasetError,
  IterableSource,
  type LoadedRow,
  Pipeline,
  type RuleColumns,
  TakenError,
  UniformRule,
  UniformTableRule,
} from '@eltjs/elt';

import {
  ComputedDataset,
  PostgresDestination,
  PostgresSyncHistory,
  type PostgresTable,
  View,
  readDerivedStatus,
  warehouse,
} from './index.ts';
import { postgresSession } from './postgres-checkpoint-session.ts';
import { PostgresLineage } from './postgres-lineage.ts';
import { warehouseDatabases } from './testing/warehouse-databases.ts';

const server = new Postgres({ environment: process.env });
const databases = warehouseDatabases(server);

const loud = { loud: { type: 'text', description: 'The id, loud.' } } as const;

// A rule that the test versions, that finds each input in gone gone, and that
// throws, as a store that is lost, while down.
class Shout extends UniformRule<string, typeof loud, readonly ['id']> {
  version = 'shout-1';
  down = false;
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
    return inputs.map((id) =>
      this.gone.has(id)
        ? { gone: true as const }
        : { value: { loud: id.toUpperCase() } },
    );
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

// Two notes that a pipeline loads into the database, and the makers of the
// datasets over them.
function notes(url: string) {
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
  const into = new PostgresDestination({ url });
  const table = into.table('notes');
  return {
    into,
    table,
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
      from: PostgresTable | View,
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
    run: (derived: readonly DerivedDataset<PostgresTable>[]) =>
      new Pipeline({
        clock: globalThis,
        history: new PostgresSyncHistory({ url }),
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
      }).run(),
  };
}

// What is below the reader view of the copied notes.
const copied = [
  '_warehouse._elt_history_d9a7cfda343559e339d445ddf86263953f29be60',
  '_warehouse.raw_notes',
];

// The datasets that readDerivedStatus gives of names, by name.
async function traced(url: string, ...names: string[]) {
  const { datasets, ...rest } = await readDerivedStatus(url, { of: names });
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

test('readDerivedStatus with of gives the named dataset and all that it reads at any depth, and a rule that changes moves only what is above it', async () => {
  await using database = await databases.database();
  const url = database.connectionString;

  const { table, view, computed, run } = notes(url);
  const left = new Shout();
  const chosen = view('chosen', 'SELECT id FROM notes');
  const derived = [
    view('heard', 'SELECT id FROM marts.shouted UNION SELECT id FROM notes'),
    computed('shouted', chosen, left),
    chosen,
    computed('beside', table, new Shout()),
    view('over_beside', 'SELECT id FROM marts.beside'),
  ];
  await run(derived);
  const before = await traced(url, 'marts.heard', 'marts.over_beside');

  left.version = 'shout-2';
  await run(derived);

  const after = await traced(url, 'marts.heard', 'marts.over_beside');
  assert.deepEqual(before.reads, {
    'marts.beside': ['marts.notes'],
    'marts.chosen': [...copied, 'marts.notes'],
    'marts.heard': [...copied, 'marts.notes', 'marts.shouted'],
    'marts.over_beside': ['marts.beside'],
    'marts.shouted': ['marts.chosen'],
  });
  assert.deepEqual([before.complete, after.complete], [true, true]);
  assert.deepEqual(
    Object.keys(before.fingerprints).filter(
      (name) => before.fingerprints[name] !== after.fingerprints[name],
    ),
    ['marts.heard', 'marts.shouted'],
  );
  assert.deepEqual(Object.keys((await traced(url, 'marts.shouted')).reads), [
    'marts.chosen',
    'marts.shouted',
  ]);
});

test('a run in which no dataset is made from anything else writes no lineage', async () => {
  await using database = await databases.database();
  const url = database.connectionString;

  const { table, view, computed, run } = notes(url);
  const shout = new Shout();
  const derived = [
    computed('shouted', table, shout),
    view('heard', 'SELECT id FROM marts.shouted'),
  ];
  await run(derived);
  {
    await using sql = postgres(url, { max: 1 });
    await sql.unsafe(
      `CREATE FUNCTION refuse() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'the lineage was written'; END $$; CREATE TRIGGER refuse BEFORE INSERT OR UPDATE ON _warehouse.derived_lineage FOR EACH ROW EXECUTE FUNCTION refuse()`,
    );
  }

  await run(derived);

  shout.version = 'shout-2';
  await assert.rejects(run(derived), /the lineage was written/);
});

test('a view that calls a function that can read a table is not known, nor is the fingerprint of one above it, and a view over the history of elt is known', async () => {
  await using database = await databases.database();
  const url = database.connectionString;

  const { view, run } = notes(url);
  {
    await using sql = postgres(url, { max: 1 });
    await sql.unsafe(
      `CREATE FUNCTION marts.known(id text) RETURNS boolean LANGUAGE sql AS 'SELECT true'`,
    );
  }

  const asked = view('asked', 'SELECT id FROM notes WHERE marts.known(id)');

  await run([
    asked,
    view('top', 'SELECT id FROM marts.asked'),
    view('fresh', 'SELECT dataset AS id FROM marts.derived_status'),
  ]);

  assert.deepEqual(await traced(url, 'marts.top'), {
    complete: false,
    missing: [],
    reads: { 'marts.asked': null, 'marts.top': ['marts.asked'] },
    fingerprints: { 'marts.asked': null, 'marts.top': null },
  });
  const fresh = await traced(url, 'marts.fresh');
  assert.deepEqual(
    { complete: fresh.complete, reads: fresh.reads },
    { complete: true, reads: { 'marts.fresh': ['marts.derived_status'] } },
  );
});

test('a dataset that the pipeline does not declare is followed by each relation that it makes, and a rule of it that changes moves what reads it', async () => {
  await using database = await databases.database();
  const url = database.connectionString;

  const { table, view, computed, run } = notes(url);
  const shout = new Shout();
  const whole = new Whole();
  const below = [
    computed('shouted', table, shout),
    computed('pieces', table, whole),
  ];
  const above = [
    view('by_name', 'SELECT id FROM marts.shouted'),
    view('by_raw_table', 'SELECT id FROM _warehouse.raw_shouted'),
    view('by_parts', 'SELECT id FROM marts.pieces_parts'),
    view('by_raw_parts', 'SELECT id FROM _warehouse.raw_pieces_parts'),
  ];
  const names = above.map(({ qualifiedName }) => qualifiedName);
  await run(below);
  await run(above);
  const before = await traced(url, ...names);

  shout.version = 'shout-2';
  whole.version = 'whole-2';
  await run(below);
  const between = await traced(url, ...names);
  await run(above);
  const after = await traced(url, ...names);

  assert.deepEqual(before.reads, {
    'marts.by_name': ['marts.shouted'],
    'marts.by_parts': ['marts.pieces'],
    'marts.by_raw_parts': ['marts.pieces'],
    'marts.by_raw_table': ['marts.shouted'],
    'marts.pieces': ['marts.notes'],
    'marts.shouted': ['marts.notes'],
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

test('a computed dataset over a view of another database is not known, also when its own database has a dataset with the name of that view', async () => {
  await using database = await databases.database();
  const url = database.connectionString;

  await using there = await databases.database();
  const other = notes(there.connectionString);
  const { view, computed, run } = notes(url);
  const heard = view('heard', 'SELECT id FROM notes');
  await other.run([other.view('heard', 'SELECT id FROM notes')]);

  await run([heard, computed('echoed', heard, new Shout(), other.into)]);

  assert.deepEqual(await traced(there.connectionString, 'marts.echoed'), {
    complete: false,
    missing: [],
    reads: { 'marts.echoed': null },
    fingerprints: { 'marts.echoed': null },
  });
});

test('a refresh that throws after the rule changed leaves its dataset and each one above it not known, until a refresh succeeds, and a name that no refresh knows is missing', async () => {
  await using database = await databases.database();
  const url = database.connectionString;

  const { table, view, computed, run } = notes(url);
  const shout = new Shout();
  const derived = [
    computed('shouted', table, shout),
    view('heard', 'SELECT id FROM marts.shouted'),
  ];
  await run(derived);

  shout.version = 'shout-2';
  shout.down = true;
  await assert.rejects(run(derived), DerivedDatasetError);
  const failed = await traced(url, 'marts.heard', 'marts.never');
  shout.down = false;
  await run(derived);

  assert.deepEqual(failed, {
    complete: false,
    missing: ['marts.never'],
    reads: { 'marts.heard': ['marts.shouted'], 'marts.shouted': null },
    fingerprints: { 'marts.heard': null, 'marts.shouted': null },
  });
  assert.equal((await traced(url, 'marts.heard')).complete, true);
});

test('a role that may read only marts reads what a dataset was made from', async () => {
  await using database = await databases.database();
  const url = database.connectionString;
  const { view, run } = notes(url);
  await run([view('chosen', 'SELECT id FROM notes')]);
  const role = `reader_${randomUUID().replaceAll('-', '')}`;
  await using sql = postgres(url, { max: 1 });
  await sql.unsafe(`CREATE ROLE ${role} LOGIN PASSWORD 'reader'`);
  try {
    await sql.unsafe(
      `GRANT USAGE ON SCHEMA marts TO ${role}; GRANT SELECT ON ALL TABLES IN SCHEMA marts TO ${role}`,
    );
    const reader = new URL(url);
    reader.username = role;
    reader.password = 'reader';

    assert.deepEqual(
      await traced(reader.href, 'marts.chosen'),
      await traced(url, 'marts.chosen'),
    );
    assert.equal((await traced(reader.href, 'marts.chosen')).complete, true);
  } finally {
    await sql.unsafe(`DROP OWNED BY ${role}; DROP ROLE ${role}`);
  }
});

async function storedRows(url: string, query: string) {
  await using sql = postgres(url, { max: 1 });
  return [...(await sql.unsafe<Record<string, unknown>[]>(query))];
}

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
  await using database = await databases.database();
  const url = database.connectionString;

  const { into, run } = notes(url);
  const wide = (name: string, swapped = false) =>
    new View({
      into,
      name,
      description: 'The notes with two texts.',
      columns: { id: 'Note id.', title: 'A text.', body: 'A text.' },
      sql: swapped
        ? 'SELECT id, body AS title, title AS body FROM marts.wide'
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
    const { complete, fingerprints } = await traced(url, 'marts.made');
    assert.equal(complete, true);
    return {
      fingerprint: fingerprints['marts.made'],
      rows: (await storedRows(url, 'SELECT * FROM marts.made ORDER BY id')).map(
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
  await using database = await databases.database();
  const url = database.connectionString;

  const { table, view, computed, run } = notes(url);
  const below = [computed('pieces', table, new Whole())];
  const above = [
    view('by_parts', 'SELECT id FROM marts.pieces_parts'),
    view('by_host', 'SELECT id FROM marts.notes'),
  ];
  await run(below);
  {
    await using sql = postgres(url, { max: 1 });
    await sql.unsafe('DELETE FROM _warehouse.derived_lineage');
  }

  await run(above);
  const former = await traced(url, 'marts.by_parts');
  const host = await traced(url, 'marts.by_host');
  await run(below);
  await run(above);

  assert.deepEqual(former, {
    complete: false,
    missing: [],
    reads: { 'marts.by_parts': ['marts.pieces'], 'marts.pieces': null },
    fingerprints: { 'marts.by_parts': null, 'marts.pieces': null },
  });
  assert.equal(host.complete, true);
  assert.equal((await traced(url, 'marts.by_parts')).complete, true);
});

test('two datasets whose names differ in case are two, so a new rule of one does not move the view above the other', async () => {
  await using database = await databases.database();
  const url = database.connectionString;

  const { table, view, computed, run } = notes(url);
  const loudest = new Shout();
  const derived = [
    computed('shouted', table, new Shout()),
    computed('Shouted', table, loudest),
    view('heard', 'SELECT id FROM marts.shouted'),
    view('heard_loudest', 'SELECT id FROM marts."Shouted"'),
  ];
  await run(derived);
  const before = await traced(url, 'marts.heard', 'marts.heard_loudest');

  loudest.version = 'shout-2';
  await run(derived);

  const after = await traced(url, 'marts.heard', 'marts.heard_loudest');
  assert.equal(after.complete, true);
  assert.deepEqual(
    Object.keys(before.fingerprints).filter(
      (name) => before.fingerprints[name] !== after.fingerprints[name],
    ),
    ['marts.Shouted', 'marts.heard_loudest'],
  );
});

test('a view that another pipeline recorded while a run computes has no fingerprint once that run makes the dataset below it of a new rule', async () => {
  await using database = await databases.database();
  const url = database.connectionString;

  const { table, view, computed, run } = notes(url);
  await run([computed('shouted', table, new Shout())]);
  const heard = view('heard', 'SELECT id FROM marts.shouted');
  const next = new Shout();
  next.version = 'shout-2';
  const recorded: (string | null | undefined)[] = [];
  class Slow extends Shout {
    override async compute(inputs: readonly string[]) {
      await run([heard]);
      recorded.push(
        (await traced(url, 'marts.heard')).fingerprints['marts.heard'],
      );
      return super.compute(inputs);
    }
  }

  await run([
    computed('slow', table, new Slow()),
    computed('shouted', table, next),
  ]);

  const { fingerprints } = await traced(url, 'marts.heard');
  assert.equal(typeof recorded[0], 'string');
  assert.equal(fingerprints['marts.heard'], null);
  assert.equal(typeof fingerprints['marts.shouted'], 'string');
});

test('a view that reads a view which the pipeline does not declare has the lineage that it had while the pipeline declared both', async () => {
  await using database = await databases.database();
  const url = database.connectionString;

  const { table, view, computed, run } = notes(url);
  const shouted = computed('shouted', table, new Shout());
  const top = view('top', 'SELECT id FROM marts.middle');
  await run([shouted, view('middle', 'SELECT id FROM marts.shouted'), top]);
  const together = await traced(url, 'marts.top');

  await run([top]);
  const alone = await traced(url, 'marts.top');
  await run([shouted, top]);

  assert.deepEqual(together.reads['marts.top'], ['marts.middle']);
  assert.deepEqual(alone, together);
  assert.deepEqual(await traced(url, 'marts.top'), together);
});

test('a dataset has no fingerprint, nor has the one above it, while an input that is gone for its new rule keeps the row of the rule before, until a refresh makes that row', async () => {
  await using database = await databases.database();
  const url = database.connectionString;

  const { table, view, computed, run } = notes(url);
  const shout = new Shout();
  const derived = [
    computed('shouted', table, shout),
    view('heard', 'SELECT id FROM marts.shouted'),
  ];
  await run(derived);
  const before = await traced(url, 'marts.heard');

  shout.version = 'shout-2';
  shout.gone.add('a');
  await run(derived);
  const during = await traced(url, 'marts.heard');
  shout.gone.clear();
  await run(derived);
  const after = await traced(url, 'marts.heard');

  assert.deepEqual(during, {
    complete: false,
    missing: [],
    reads: before.reads,
    fingerprints: { 'marts.heard': null, 'marts.shouted': null },
  });
  assert.deepEqual([before.complete, after.complete], [true, true]);
  assert.notEqual(
    after.fingerprints['marts.shouted'],
    before.fingerprints['marts.shouted'],
  );
});

test('a run ends with an error that names the dataset when a run of another definition took it between its two refreshes, and the rows, the status and the fingerprints are of the later run', async () => {
  await using database = await databases.database();
  const url = database.connectionString;
  await using sql = postgres(url, { max: 1 });
  const { table, view, computed, run } = notes(url);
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
  const heard = view('heard', 'SELECT id FROM marts.shouted');
  const later = [computed('shouted', table, other), heard];
  const left = async () => ({
    rules: (
      await sql.unsafe<{ rule: string }[]>(
        'SELECT DISTINCT rule FROM marts.shouted',
      )
    ).map(({ rule }) => rule),
    status: (await readDerivedStatus(url, { of: ['marts.shouted'] })).datasets,
    lineage: await traced(url, 'marts.heard'),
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
  await using database = await databases.database();
  const url = database.connectionString;
  await using sql = postgres(url, { max: 1 });
  const { table, view, computed, run } = notes(url);
  let made = false;
  let meanwhile = 0;
  class Shouting extends Shout {
    override async compute(inputs: readonly string[]) {
      made = true;
      return super.compute(inputs);
    }
  }
  const other = new Shout();

  const heard = view('heard', 'SELECT id FROM marts.shouted');
  const later = [computed('shouted', table, other), heard];
  const left = async () => ({
    rules: (
      await sql.unsafe<{ rule: string }[]>(
        'SELECT DISTINCT rule FROM marts.shouted',
      )
    ).map(({ rule }) => rule),
    status: (await readDerivedStatus(url, { of: ['marts.shouted'] })).datasets,
    lineage: await traced(url, 'marts.heard'),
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

test('a store that an older elt made and the host upgraded with its rows computes no input again, and its first run gives each fingerprint that it had', async () => {
  await using database = await databases.database();
  const url = database.connectionString;
  await using sql = postgres(url, { max: 1 });
  const { table, view, computed, run } = notes(url);
  let computes = 0;
  class Counted extends Shout {
    override async compute(inputs: readonly string[]) {
      computes += inputs.length;
      return super.compute(inputs);
    }
  }
  const derived = [
    computed('shouted', table, new Counted()),
    view('heard', 'SELECT id FROM marts.shouted'),
  ];
  await run(derived);
  const before = await traced(url, 'marts.heard');
  // The declaration before the lineage had definition and claim.
  const former = new PostgresDeclaration(
    warehouse.statements.map((statement) =>
      statement
        .replace('definition text, claim text,', '')
        .replace(/,\s+CHECK \(claim IS NOT NULL OR \S+ IS NULL\)/, ''),
    ),
    { name: '@eltjs/elt-postgresql/warehouse', ledgerSchema: '_warehouse' },
  );
  await former.apply(postgresSession(sql), { rows: 'keep' });
  await warehouse.apply(postgresSession(sql), { rows: 'keep' });
  const kept = await traced(url, 'marts.heard');
  const claims = [
    ...(await sql`SELECT DISTINCT claim FROM _warehouse.derived_lineage`),
  ];

  computes = 0;
  await run(derived);

  assert.deepEqual(claims, [{ claim: null }]);
  assert.deepEqual(kept, before);
  assert.equal(computes, 0);
  assert.equal(before.complete, true);
  assert.deepEqual(await traced(url, 'marts.heard'), before);
});

// The destination of url, whose lineage calls moment after each read and each
// change of it: before and after a dataset refreshes.
function watched(url: string, moment: () => Promise<void>) {
  class Watched extends PostgresLineage {
    override async open(signal: AbortSignal | undefined) {
      const open = await super.open(signal);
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
  return new (class extends PostgresDestination {
    override lineage() {
      return new Watched(url);
    }
  })({ url });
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
  into?: PostgresDestination,
  moment?: () => Promise<void>,
) => [
  computed('below', table, new Versioned('below-1', moment), into),
  computed('said', table, new Versioned(version, moment), into),
  view(
    'heard',
    `SELECT id FROM marts.said WHERE '${version}'::text <> ''`,
    into,
  ),
];

const takenError = (error: unknown) =>
  error instanceof DerivedDatasetError && error.cause instanceof TakenError;

// All that the refreshes of said and heard leave in the database.
const leftIn = async (url: string) => ({
  rows: await storedRows(url, 'SELECT * FROM _warehouse.raw_said ORDER BY id'),
  view: await storedRows(
    url,
    "SELECT pg_get_viewdef(to_regclass('marts.heard')) AS sql",
  ),
  status: await storedRows(
    url,
    "SELECT * FROM _warehouse.derived_status WHERE dataset IN ('marts.said', 'marts.heard') ORDER BY dataset",
  ),
  position: await storedRows(
    url,
    "SELECT stream, version, position FROM _warehouse.zukhruf_checkpoints WHERE consumer_group = 'said' ORDER BY stream",
  ),
  fingerprints: (await traced(url, 'marts.heard')).fingerprints,
});

const starts = [
  ['unchanged', 'said-1'],
  ['of a new definition', 'said-0'],
] as const;

// What run ended with, where each dataset that failed was taken; undefined when
// it succeeded.
async function takenEnd(run: Promise<unknown>, where: () => string) {
  const end = await run.then(
    () => undefined,
    (error: unknown) => error,
  );
  if (end === undefined) return undefined;
  const errors: unknown[] = end instanceof AggregateError ? end.errors : [end];
  for (const error of errors) {
    assert.ok(
      error instanceof DerivedDatasetError,
      `${where()}: ${String(error)}`,
    );
    assert.ok(
      error.cause instanceof TakenError,
      `${where()}: ${error.message}`,
    );
  }
  return end;
}

void test.each(starts, ([start, stored]) =>
  test(`a run ${start} that a run of another definition takes over at any moment rejects and leaves all as the later run left it, and before its own claim it makes all of its own definition`, async () => {
    await using reference = await databases.database();
    const alone = notes(reference.connectionString);
    await alone.run(versioned(alone, 'said-1'));
    const own = await leftIn(reference.connectionString);
    const ends: string[] = [];

    for (let calls = Infinity, at = 1; at <= calls; at += 1) {
      await using database = await databases.database();
      const url = database.connectionString;
      const file = notes(url);
      await file.run(versioned(file, stored));
      let called = 0;
      let taken: Awaited<ReturnType<typeof leftIn>> | undefined;
      const moment = async () => {
        called += 1;
        if (called !== at) return;
        await file.run(versioned(file, 'said-2'));
        taken = await leftIn(url);
      };
      const where = () => `taken over at moment ${at} of ${called}`;

      const end = await takenEnd(
        file.run(versioned(file, 'said-1', watched(url, moment), moment)),
        where,
      );

      const left = await leftIn(url);
      assert.notEqual(taken, undefined, where());
      if (end === undefined && called > at) {
        ends.push('made');
        assert.deepEqual(
          { view: left.view, fingerprints: left.fingerprints },
          { view: own.view, fingerprints: own.fingerprints },
          where(),
        );
        assert.deepEqual(
          left.rows.map(({ rule, loud }) => [rule, loud]),
          own.rows.map(({ rule, loud }) => [rule, loud]),
          where(),
        );
      } else {
        ends.push('left');
        assert.deepEqual(left, taken, where());
        // After its last call it has nothing left to write.
        if (called > at) assert.notEqual(end, undefined, where());
      }
      calls = called;
    }

    // It loses from its first claim on, and never before.
    assert.ok(ends.includes('made'));
    assert.deepEqual(ends, ends.toSorted().toReversed());
  }),
);

void test.each(starts, ([start, stored]) =>
  test(`a run ${start} succeeds when a run of its own definition runs from start to end at any moment, and the datasets are complete`, async () => {
    await using reference = await databases.database();
    const alone = notes(reference.connectionString);
    await alone.run(versioned(alone, 'said-1'));
    const { fingerprints } = await leftIn(reference.connectionString);

    for (let calls = Infinity, at = 1; at <= calls; at += 1) {
      await using database = await databases.database();
      const url = database.connectionString;
      const file = notes(url);
      await file.run(versioned(file, stored));
      let called = 0;
      const moment = async () => {
        called += 1;
        if (called === at) await file.run(versioned(file, 'said-1'));
      };

      await file.run(versioned(file, 'said-1', watched(url, moment), moment));

      assert.ok(called >= at);
      assert.deepEqual((await leftIn(url)).fingerprints, fingerprints);
      assert.equal((await traced(url, 'marts.heard')).complete, true);
      calls = called;
    }
  }),
);

// The statements that wait for a lock which the session of pid has.
// pg_blocking_pids tells of a later moment than query, so without wait_event_type
// a session that only just began to wait would come with its statement before.
const waiting = async (url: string, pid: number) =>
  (
    await storedRows(
      url,
      `SELECT pid, query FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND ${pid} = ANY (pg_blocking_pids(pid))`,
    )
  ).map(({ pid, query }) => ({ pid: Number(pid), query: String(query) }));

void test.each(starts, ([start, stored]) =>
  test(`a run ${start} waits for a claim of another definition that is under way at any moment, and writes nothing more once that claim is committed`, async (t) => {
    const ends: string[] = [];

    for (let calls = Infinity, at = 1; at <= calls; at += 1) {
      await using database = await databases.database();
      const url = database.connectionString;
      const file = notes(url);
      await file.run(versioned(file, stored));
      await using other = postgres(url, { max: 1 });
      const [{ pid } = { pid: 0 }] = await other<
        { pid: number }[]
      >`SELECT pg_backend_pid() AS pid`;
      const all = async () => {
        const { fingerprints: _, ...rest } = await leftIn(url);
        return rest;
      };
      let ended = false;
      let called = 0;
      let before: Awaited<ReturnType<typeof all>> | undefined;
      let claiming: Promise<boolean> | undefined;
      const moment = async () => {
        called += 1;
        if (called !== at) return;
        const claimed = new Latch();
        claiming = other.begin(async (transaction) => {
          await transaction`UPDATE _warehouse.derived_lineage SET definition = 'other', claim = 'other', fingerprint = NULL WHERE dataset = 'marts.said'`;
          before = await all();
          claimed.open();
          let waited = false;
          await waitFor(
            async () => {
              waited = (await waiting(url, pid)).length > 0;
              assert.ok(waited || ended);
            },
            { signal: t.signal, interval: 5 },
          );
          return waited;
        });
        await Promise.race([claimed.wait(), claiming]);
      };
      const where = () => `a claim under way at moment ${at} of ${called}`;

      const end = await takenEnd(
        file
          .run(versioned(file, 'said-1', watched(url, moment), moment))
          .finally(() => {
            ended = true;
          }),
        where,
      );
      const waited = await claiming;

      if (end === undefined && waited === true) ends.push('made');
      else {
        ends.push('left');
        assert.deepEqual(await all(), before, where());
      }
      calls = called;
    }

    // A run that claims nothing waits first at its load, and loses.
    assert.equal(ends.includes('made'), start !== 'unchanged');
    assert.ok(ends.includes('left'));
    assert.deepEqual(ends, ends.toSorted().toReversed());
  }),
);

test('a run of another definition waits for a commit of the older run that is under way, and the next commit of the older run is refused', async (t) => {
  await using database = await databases.database();
  const url = database.connectionString;
  const { table, computed, run } = notes(url);
  await run([computed('said', table, new Versioned('said-0'))]);
  const rows = () =>
    storedRows(url, 'SELECT id, rule FROM marts.said ORDER BY id');
  await using sql = postgres(url, { max: 1 });
  // A commit of the older run stops here, in its transaction.
  await sql.unsafe(
    `CREATE FUNCTION hold() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.rule = 'said-1' THEN PERFORM pg_advisory_xact_lock(1); END IF; RETURN NEW; END $$; CREATE TRIGGER hold BEFORE INSERT OR UPDATE ON _warehouse.raw_said FOR EACH ROW EXECUTE FUNCTION hold()`,
  );
  const [{ pid } = { pid: 0 }] = await sql<
    { pid: number }[]
  >`SELECT pg_backend_pid() AS pid, pg_advisory_lock(1)`;
  const taken = new Latch();
  const ended = new Latch();
  class Older extends Versioned {
    override readonly batch = 1;
    override async compute(inputs: readonly string[]) {
      if (inputs.includes('b')) await taken.wait();
      return super.compute(inputs);
    }
  }
  class Later extends Versioned {
    override async compute(inputs: readonly string[]) {
      taken.open();
      await ended.wait();
      return super.compute(inputs);
    }
  }
  const blocked = async (by: number) => {
    let found: Awaited<ReturnType<typeof waiting>> = [];
    await waitFor(
      async () => {
        found = await waiting(url, by);
        assert.equal(found.length, 1);
      },
      { signal: t.signal, interval: 5 },
    );
    return found[0] ?? assert.fail();
  };

  const older = run([computed('said', table, new Older('said-1'))]);
  older.catch(() => {}).finally(() => ended.open());
  let later: Promise<unknown> | undefined;
  try {
    const commit = await blocked(pid);
    later = run([computed('said', table, new Later('said-2'))]);
    later.catch(() => {}).finally(() => taken.open());
    const claim = await blocked(commit.pid);
    const during = await rows();
    await sql`SELECT pg_advisory_unlock(1)`;

    await assert.rejects(older, takenError);
    assert.match(claim.query, /derived_lineage/);
    assert.deepEqual(during, [
      { id: 'a', rule: 'said-0' },
      { id: 'b', rule: 'said-0' },
    ]);
  } finally {
    await sql`SELECT pg_advisory_unlock_all()`;
    await Promise.allSettled([older, later]);
  }

  await later;
  assert.deepEqual(await rows(), [
    { id: 'a', rule: 'said-2' },
    { id: 'b', rule: 'said-2' },
  ]);
});

test('a run that a run of another definition took a dataset from ends while another process prepares that dataset, and does not wait for it', async (t) => {
  await using database = await databases.database();
  const url = database.connectionString;
  const { table, computed, run } = notes(url);
  await using sql = postgres(url, { max: 1 });
  const [{ pid } = { pid: 0 }] = await sql<
    { pid: number }[]
  >`SELECT pg_backend_pid() AS pid`;
  let held = false;
  // The first moment after the refresh of said opened its load.
  const older = run([
    computed(
      'said',
      table,
      new Versioned('said-1', async () => {
        if (held) return;
        const open =
          await sql`SELECT 1 FROM _warehouse._elt_loads WHERE dataset = 'said' AND closed_at IS NULL`;
        if (open.length === 0) return;
        held = true;
        await run([computed('said', table, new Versioned('said-2'))]);
        // As a prepare of another process holds it.
        await sql`SELECT pg_advisory_lock(hashtextextended('elt:marts.said', 0))`;
      }),
    ),
  ]);
  const end = older.then(
    () => undefined,
    (error: unknown) => error,
  );
  const watch = new AbortController();
  try {
    const first = await Promise.race([
      end,
      waitFor(async () => assert.equal((await waiting(url, pid)).length, 1), {
        signal: AbortSignal.any([t.signal, watch.signal]),
        interval: 5,
      }).then(() => 'a session waits for the prepare of the other process'),
    ]);

    assert.ok(takenError(first), String(first));
  } finally {
    watch.abort();
    await sql`SELECT pg_advisory_unlock_all()`;
    await end;
  }

  assert.equal(held, true);
});

test('a run that a run of another definition took a dataset from, once it wrote all but the position of its refresh, keeps no position', async (t) => {
  await using database = await databases.database();
  const url = database.connectionString;
  const { table, computed, run } = notes(url);
  await using other = postgres(url, { max: 1 });
  const [{ pid } = { pid: 0 }] = await other<
    { pid: number }[]
  >`SELECT pg_backend_pid() AS pid`;
  const position = () =>
    storedRows(
      url,
      "SELECT version, position FROM _warehouse.zukhruf_checkpoints WHERE consumer_group = 'said'",
    );
  let before: Awaited<ReturnType<typeof position>> | undefined;
  let claiming: Promise<unknown> | undefined;
  const claimed = new Latch();
  // The commit of the position waits for the row of its checkpoint.
  class Older extends Versioned {
    override async compute(inputs: readonly string[]) {
      claiming ??= other.begin(async (transaction) => {
        await transaction`SELECT 1 FROM _warehouse.zukhruf_checkpoints WHERE consumer_group = 'said' FOR UPDATE`;
        before = await position();
        claimed.open();
        await waitFor(
          async () => assert.equal((await waiting(url, pid)).length, 1),
          { signal: t.signal, interval: 5 },
        );
        await transaction`UPDATE _warehouse.derived_lineage SET definition = 'other', claim = 'other', fingerprint = NULL WHERE dataset = 'marts.said'`;
      });
      await Promise.race([claimed.wait(), claiming]);
      return super.compute(inputs);
    }
  }

  await assert.rejects(
    run([computed('said', table, new Older('said-1'))]),
    takenError,
  );
  await claiming;

  assert.equal(before?.length, 1);
  assert.deepEqual(await position(), before);
  assert.deepEqual(
    await storedRows(url, 'SELECT DISTINCT rule FROM marts.said'),
    [{ rule: 'said-1' }],
  );
});

void test.each(
  [
    ['before it opens its load', 'has opened its load'],
    ['before it makes its tables', 'only claimed the dataset'],
    ['before it commits its rows', 'only claimed the dataset'],
  ] as const,
  ([when, far]) =>
    test(`a run writes nothing more ${when} once a later run ${far}, and that run then succeeds and computes no input twice`, async () => {
      await using database = await databases.database();
      const url = database.connectionString;
      const { table, computed, run } = notes(url);
      const opens = when === 'before it opens its load';
      await run([
        computed('said', table, opens ? new Versioned('said-1') : new Whole()),
      ]);
      const stored = async () => ({
        columns: await storedRows(
          url,
          "SELECT table_name, column_name, data_type FROM information_schema.columns WHERE table_schema IN ('marts', '_warehouse') ORDER BY table_name, ordinal_position",
        ),
        rows: await storedRows(url, 'SELECT * FROM _warehouse.raw_said'),
        status: await storedRows(
          url,
          'SELECT * FROM _warehouse.derived_status',
        ),
        loads: await storedRows(
          url,
          'SELECT * FROM _warehouse._elt_loads WHERE dataset IS NOT NULL ORDER BY id',
        ),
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
      const claimed = watched(url, async () => {
        calls += 1;
        if (!opens && calls === 2) await pause();
      });
      let later: Promise<unknown> | undefined;
      let before: Awaited<ReturnType<typeof stored>> | undefined;
      const takeOver = async () => {
        if (later !== undefined) return;
        later = run([computed('said', table, new Later('said-2'), claimed)]);
        await Promise.race([paused.wait(), later]);
        before = await stored();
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
              opens ? watched(url, takeOver) : undefined,
            ),
          ]),
          takenError,
        );
        assert.notEqual(before, undefined);
        const after = await stored();
        assert.deepEqual(
          { ...after, loads: opens ? after.loads : before?.loads },
          before,
        );
      } finally {
        resume.open();
        await later;
      }

      assert.deepEqual(computes, ['a', 'b']);
      assert.deepEqual(
        await storedRows(url, 'SELECT DISTINCT rule FROM marts.said'),
        [{ rule: 'said-2' }],
      );
      assert.equal((await traced(url, 'marts.said')).complete, true);
    }),
);

test('a view that a later run took keeps the SQL of that run when a relation of the older SQL is gone', async () => {
  await using database = await databases.database();
  const url = database.connectionString;
  const { table, view, computed, run } = notes(url);
  const said = computed('said', table, new Versioned('said-1'));
  await run([said, view('heard', 'SELECT id FROM marts.said')]);
  let reads = 0;
  const into = watched(url, async () => {
    reads += 1;
    if (reads !== 1) return;
    await run([view('heard', 'SELECT id FROM notes')]);
    await using sql = postgres(url, { max: 1 });
    await sql`DROP VIEW marts.said`;
  });

  await assert.rejects(
    run([said, view('heard', 'SELECT id FROM marts.said', into)]),
    takenError,
  );

  assert.ok(reads >= 1);
  assert.deepEqual(
    await storedRows(url, 'SELECT id FROM marts.heard ORDER BY id'),
    [{ id: 'a' }, { id: 'b' }],
  );
});

test('a run that a later run took a dataset from writes neither its own failure nor a skip into the status of that run', async () => {
  await using database = await databases.database();
  const url = database.connectionString;
  const { table, view, computed, run } = notes(url);
  const beside = new Shout();
  const over = (version: string) =>
    view(
      'heard',
      `SELECT s.id FROM marts.beside b JOIN marts.said s USING (id) WHERE '${version}'::text <> ''`,
    );
  const status = () =>
    storedRows(
      url,
      "SELECT * FROM _warehouse.derived_status WHERE dataset IN ('marts.said', 'marts.heard') ORDER BY dataset",
    );
  let taken: Awaited<ReturnType<typeof status>> | undefined;
  class Failing extends Versioned {
    override async compute(inputs: readonly string[]) {
      if (this.version !== 'said-1b') return super.compute(inputs);
      await run([
        computed('beside', table, new Shout()),
        computed('said', table, new Versioned('said-2')),
        over('said-2'),
      ]);
      taken = await status();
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

  await assert.rejects(
    run([
      computed('said', table, said),
      computed('beside', table, beside),
      over('said-1'),
      computed('last', table, new Last()),
    ]),
    /Derived dataset beside failed: the model is unreachable/,
  );

  assert.equal(made, true);
  assert.notEqual(taken, undefined);
  assert.deepEqual(await status(), taken);
});

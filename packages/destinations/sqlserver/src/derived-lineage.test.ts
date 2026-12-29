import assert from 'node:assert/strict';
import { once } from 'node:events';
import { connect, createServer } from 'node:net';
import { test } from 'node:test';

import { SemaphoreSlim } from '@zukhruf/async';
import { SqlServer } from '@zukhruf/testing/sqlserver';

import {
  Connection,
  Copy,
  type DerivedDataset,
  DerivedDatasetError,
  IterableSource,
  type LoadedRow,
  Pipeline,
  type Reads,
  type RuleColumns,
  UniformRule,
  UniformTableRule,
} from '@eltjs/elt';
import { SqlServerDatabase } from '@eltjs/sdk-microsoft-sql-server';

import {
  ComputedDataset,
  SqlServerDestination,
  type SqlServerLogin,
  SqlServerSyncHistory,
  type SqlServerTable,
  View,
  readDerivedStatus,
  warehouse,
} from './index.ts';

const sqlServer = new SqlServer({
  environment: process.env,
});

const emulation = await SqlServer.emulation({ environment: process.env });

// A database of its own for one test, where the host applied the warehouse,
// with a session of an administrator.
async function scratch() {
  const database = await sqlServer.database();
  const login: SqlServerLogin = {
    ...database.config,
    trustServerCertificate: true,
  };
  const admin = new SqlServerDatabase(login).dataSource();
  await admin.query(
    `ALTER DATABASE [${database.database}] SET ALLOW_SNAPSHOT_ISOLATION ON; ALTER DATABASE [${database.database}] SET READ_COMMITTED_SNAPSHOT ON WITH ROLLBACK IMMEDIATE`,
    {},
  );
  await warehouse.apply(admin, { rows: 'keep' });
  return {
    login,
    admin,
    async [Symbol.asyncDispose]() {
      await admin[Symbol.asyncDispose]();
      await database[Symbol.asyncDispose]();
    },
  };
}

const loud = { loud: { type: 'text', description: 'The id, loud.' } } as const;

// A rule that the test versions, that finds each input in gone gone, and that
// throws, as a store that is lost, while down.
class Shout extends UniformRule<string, typeof loud, readonly ['id']> {
  version = 'shout-1';
  down = false;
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
function notes(login: SqlServerLogin) {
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
  const into = new SqlServerDestination({ login });
  const table = into.table('notes');
  return {
    into,
    table,
    view: (name: string, sql: string) =>
      new View({
        into,
        name,
        description: 'Some notes.',
        columns: { id: 'Note id.' },
        sql,
      }),
    computed: (
      name: string,
      from: SqlServerTable | View,
      compute: Shout | Whole,
      destination = into,
    ) => {
      const made = {
        into: destination,
        name,
        description: 'Something of each note.',
        from: [from],
      };
      return compute instanceof Whole
        ? new ComputedDataset({ ...made, compute })
        : new ComputedDataset({ ...made, compute });
    },
    run: (derived: readonly DerivedDataset<SqlServerTable>[]) =>
      new Pipeline({
        clock: globalThis,
        history: new SqlServerSyncHistory({ login }),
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
  '_warehouse._elt_history_4df6839324e431fcb95617738fb4ba0d8e792452',
  '_warehouse.raw_notes',
];

// The datasets that readDerivedStatus gives of names, by name.
async function traced(login: SqlServerLogin, ...names: string[]) {
  const { datasets, ...rest } = await readDerivedStatus(login, { of: names });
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

test(
  'readDerivedStatus with of gives the named dataset and all that it reads at any depth, and a rule that changes moves only what is above it',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const { login } = database;

    const { table, view, computed, run } = notes(login);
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
    const before = await traced(login, 'marts.heard', 'marts.over_beside');

    left.version = 'shout-2';
    await run(derived);

    const after = await traced(login, 'marts.heard', 'marts.over_beside');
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
    assert.deepEqual(
      Object.keys((await traced(login, 'marts.shouted')).reads),
      ['marts.chosen', 'marts.shouted'],
    );
  },
);

test(
  'a run in which no dataset is made from anything else writes no lineage',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const { login } = database;

    const { table, view, computed, run } = notes(login);
    const shout = new Shout();
    const derived = [
      computed('shouted', table, shout),
      view('heard', 'SELECT id FROM marts.shouted'),
    ];
    await run(derived);
    await database.admin.query(
      `CREATE TRIGGER [_warehouse].[refuse] ON [_warehouse].[derived_lineage] AFTER INSERT, UPDATE, DELETE AS THROW 50000, N'the lineage was written', 1`,
      {},
    );

    await run(derived);

    shout.version = 'shout-2';
    await assert.rejects(run(derived), /the lineage was written/);
  },
);

test(
  'a dataset more in a run in which nothing changed costs three data sources: one for each of its two refreshes and one for its question',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const { login } = database;
    let sessions = 0;
    await using proxy = createServer((client) => {
      sessions += 1;
      const upstream = connect(login.port ?? 1433, login.server);
      client.pipe(upstream).pipe(client);
      client.on('error', () => {
        upstream.destroy();
      });
      upstream.on('error', () => {
        client.destroy();
      });
    }).listen(0, '127.0.0.1');
    await once(proxy, 'listening');
    const address = proxy.address();
    if (address === null || typeof address === 'string')
      throw new Error('The proxy has no port');
    const { view, run } = notes({
      ...login,
      server: address.address,
      port: address.port,
    });
    const views = ['one', 'two', 'three', 'four'].map((name) =>
      view(name, 'SELECT id FROM marts.notes'),
    );
    await run(views);

    sessions = 0;
    await run(views.slice(0, 2));
    const two = sessions;
    sessions = 0;
    await run(views);

    // mssql logs in twice for each data source: once to try the login, and once
    // for its pool. Two rounds that follow each other at once share the data
    // source of the lineage, so one run can have one more than the other.
    const more = (sessions - two) / 2;
    assert.ok(Math.abs(more - 2 * 3) <= 1, `${more} data sources more`);
  },
);

test(
  'a dataset that cannot tell what it reads is not known, nor is the fingerprint of one above it, and a view over the history of elt is known',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const { login } = database;

    const { into, view, run } = notes(login);

    const asked = new (class extends View {
      override async reads(): Promise<Reads<SqlServerTable>> {
        return { kind: 'unknown' };
      }
    })({
      into,
      name: 'asked',
      description: 'Some notes.',
      columns: { id: 'Note id.' },
      sql: 'SELECT id FROM notes',
    });

    await run([
      asked,
      view('top', 'SELECT id FROM marts.asked'),
      view('fresh', 'SELECT dataset AS id FROM marts.derived_status'),
    ]);

    assert.deepEqual(await traced(login, 'marts.top'), {
      complete: false,
      missing: [],
      reads: { 'marts.asked': null, 'marts.top': ['marts.asked'] },
      fingerprints: { 'marts.asked': null, 'marts.top': null },
    });
    const fresh = await traced(login, 'marts.fresh');
    assert.deepEqual(
      { complete: fresh.complete, reads: fresh.reads },
      { complete: true, reads: { 'marts.fresh': ['marts.derived_status'] } },
    );
  },
);

test(
  'a dataset that the pipeline does not declare is followed by each relation that it makes, and a rule of it that changes moves what reads it',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const { login } = database;

    const { table, view, computed, run } = notes(login);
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
    const before = await traced(login, ...names);

    shout.version = 'shout-2';
    whole.version = 'whole-2';
    await run(below);
    const between = await traced(login, ...names);
    await run(above);
    const after = await traced(login, ...names);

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
  },
);

test(
  'a computed dataset over a view of another database is not known, also when its own database has a dataset with the name of that view',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const { login } = database;

    await using there = await scratch();
    const other = notes(there.login);
    const { view, computed, run } = notes(login);
    const heard = view('heard', 'SELECT id FROM notes');
    await other.run([other.view('heard', 'SELECT id FROM notes')]);

    await run([heard, computed('echoed', heard, new Shout(), other.into)]);

    assert.deepEqual(await traced(there.login, 'marts.echoed'), {
      complete: false,
      missing: [],
      reads: { 'marts.echoed': null },
      fingerprints: { 'marts.echoed': null },
    });
  },
);

test(
  'a refresh that throws after the rule changed leaves its dataset and each one above it not known, until a refresh succeeds, and a name that no refresh knows is missing',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const { login } = database;

    const { table, view, computed, run } = notes(login);
    const shout = new Shout();
    const derived = [
      computed('shouted', table, shout),
      view('heard', 'SELECT id FROM marts.shouted'),
    ];
    await run(derived);

    shout.version = 'shout-2';
    shout.down = true;
    await assert.rejects(run(derived), DerivedDatasetError);
    const failed = await traced(login, 'marts.heard', 'marts.never');
    shout.down = false;
    await run(derived);

    assert.deepEqual(failed, {
      complete: false,
      missing: ['marts.never'],
      reads: { 'marts.heard': ['marts.shouted'], 'marts.shouted': null },
      fingerprints: { 'marts.heard': null, 'marts.shouted': null },
    });
    assert.equal((await traced(login, 'marts.heard')).complete, true);
  },
);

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

test(
  'a computed dataset moves its fingerprint with its rows when its rule reads another column, when its inputs change their order and when its column has another name, while the version of the rule stays',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const { login } = database;

    const { into, run } = notes(login);
    const wide = (name: string, swapped = false) =>
      new View({
        into,
        name,
        description: 'The notes with two texts.',
        columns: { id: 'Note id.', title: 'A text.', body: 'A text.' },
        sql: swapped
          ? 'SELECT id, body AS title, title AS body FROM marts.wide'
          : "SELECT id, CONCAT(N't', id) AS title, CONCAT(N'b', id) AS body FROM notes",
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
      const { complete, fingerprints } = await traced(login, 'marts.made');
      assert.equal(complete, true);
      return {
        fingerprint: fingerprints['marts.made'],
        rows: (
          await database.admin.query('SELECT * FROM marts.made ORDER BY id', {})
        ).map((row) => row.loud),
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
  },
);

test(
  'a view over the parts of a dataset that only an older elt refreshed has no fingerprint until the pipeline of that dataset ran, and a view over a table of the host has one',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const { login } = database;

    const { table, view, computed, run } = notes(login);
    const below = [computed('pieces', table, new Whole())];
    const above = [
      view('by_parts', 'SELECT id FROM marts.pieces_parts'),
      view('by_host', 'SELECT id FROM marts.notes'),
    ];
    await run(below);
    await database.admin.query('DELETE FROM _warehouse.derived_lineage', {});

    await run(above);
    const former = await traced(login, 'marts.by_parts');
    const host = await traced(login, 'marts.by_host');
    await run(below);
    await run(above);

    assert.deepEqual(former, {
      complete: false,
      missing: [],
      reads: { 'marts.by_parts': ['marts.pieces'], 'marts.pieces': null },
      fingerprints: { 'marts.by_parts': null, 'marts.pieces': null },
    });
    assert.equal(host.complete, true);
    assert.equal((await traced(login, 'marts.by_parts')).complete, true);
  },
);

test(
  'a dataset that another pipeline declares again in another case is the same one, so a new rule of it moves the view above it',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const { login } = database;

    const { table, view, computed, run } = notes(login);
    const heard = view('heard', 'SELECT id FROM marts.shouted');
    await run([computed('shouted', table, new Shout())]);
    await run([heard]);
    const before = await traced(login, 'marts.heard');
    const next = new Shout();
    next.version = 'shout-2';

    await run([computed('Shouted', table, next)]);
    const between = await traced(login, 'marts.heard');
    await run([heard]);
    const after = await traced(login, 'marts.HEARD');

    assert.equal(before.complete, true);
    assert.deepEqual(between.missing, []);
    assert.equal(between.fingerprints['marts.heard'], null);
    assert.equal(after.complete, true);
    assert.notEqual(
      after.fingerprints['marts.heard'],
      before.fingerprints['marts.heard'],
    );
    assert.equal(Object.keys(after.reads).length, 2);
  },
);

test(
  'a view that another pipeline recorded while a run computes has no fingerprint once that run makes the dataset below it of a new rule',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const { login } = database;

    const { table, view, computed, run } = notes(login);
    await run([computed('shouted', table, new Shout())]);
    const heard = view('heard', 'SELECT id FROM marts.shouted');
    const next = new Shout();
    next.version = 'shout-2';
    const recorded: (string | null | undefined)[] = [];
    class Slow extends Shout {
      override async compute(inputs: readonly string[]) {
        await run([heard]);
        recorded.push(
          (await traced(login, 'marts.heard')).fingerprints['marts.heard'],
        );
        return super.compute(inputs);
      }
    }

    await run([
      computed('slow', table, new Slow()),
      computed('shouted', table, next),
    ]);

    const { fingerprints } = await traced(login, 'marts.heard');
    assert.equal(typeof recorded[0], 'string');
    assert.equal(fingerprints['marts.heard'], null);
    assert.equal(typeof fingerprints['marts.shouted'], 'string');
  },
);

test(
  'a view that reads a view which the pipeline does not declare has the lineage that it had while the pipeline declared both',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const { login } = database;

    const { table, view, computed, run } = notes(login);
    const shouted = computed('shouted', table, new Shout());
    const top = view('top', 'SELECT id FROM marts.middle');
    await run([shouted, view('middle', 'SELECT id FROM marts.shouted'), top]);
    const together = await traced(login, 'marts.top');

    await run([top]);
    const alone = await traced(login, 'marts.top');
    await run([shouted, top]);

    assert.deepEqual(together.reads['marts.top'], ['marts.middle']);
    assert.deepEqual(alone, together);
    assert.deepEqual(await traced(login, 'marts.top'), together);
  },
);

test(
  'a dataset has no fingerprint, nor has the one above it, while an input that is gone for its new rule keeps the row of the rule before, until a refresh makes that row',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const { login } = database;

    const { table, view, computed, run } = notes(login);
    const shout = new Shout();
    const derived = [
      computed('shouted', table, shout),
      view('heard', 'SELECT id FROM marts.shouted'),
    ];
    await run(derived);
    const before = await traced(login, 'marts.heard');

    shout.version = 'shout-2';
    shout.gone.add('a');
    await run(derived);
    const during = await traced(login, 'marts.heard');
    shout.gone.clear();
    await run(derived);
    const after = await traced(login, 'marts.heard');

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
  },
);

import assert from 'node:assert/strict';
import { once } from 'node:events';
import { connect, createServer } from 'node:net';
import { setImmediate } from 'node:timers/promises';

import { Latch, SemaphoreSlim } from '@zukhruf/async';
import { test } from '@zukhruf/parameterized-test';
import { SqlServerDeclaration } from '@zukhruf/schema-drift/sqlserver';
import { waitFor } from '@zukhruf/testing/async';
import { SqlServer } from '@zukhruf/testing/sqlserver';

import {
  Claim,
  Connection,
  Copy,
  type DerivedDataset,
  DerivedDatasetError,
  IterableSource,
  type LoadedRow,
  Pipeline,
  type Reads,
  type RuleColumns,
  TakenError,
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
  holdClaim,
  readDerivedStatus,
  warehouse,
} from './index.ts';
import { takeLock } from './sql-server-connection.ts';
import { SqlServerLineage } from './sql-server-lineage.ts';
import { marts } from './sql-server-schemas.ts';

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
function notes(
  login: SqlServerLogin,
  snapshot = () => [{ id: 'a' }, { id: 'b' }],
) {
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
        snapshot,
      },
    },
  });
  const into = new SqlServerDestination({ login });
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

test(
  'a run ends with an error that names the dataset when a run of another definition took it between its two refreshes, and the rows, the status and the fingerprints are of the later run',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const { login } = database;
    const { table, view, computed, run } = notes(login);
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
        await database.admin.query(
          'SELECT DISTINCT [rule] FROM marts.shouted',
          {},
        )
      ).map(({ rule }) => rule),
      status: (await readDerivedStatus(login, { of: ['marts.shouted'] }))
        .datasets,
      lineage: await traced(login, 'marts.heard'),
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
  },
);

test(
  'two runs of one definition, one from start to end between the two refreshes of the other, both succeed and leave the dataset complete',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const { login } = database;
    const { table, view, computed, run } = notes(login);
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
        await database.admin.query(
          'SELECT DISTINCT [rule] FROM marts.shouted',
          {},
        )
      ).map(({ rule }) => rule),
      status: (await readDerivedStatus(login, { of: ['marts.shouted'] }))
        .datasets,
      lineage: await traced(login, 'marts.heard'),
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
  },
);

test(
  'a store that an older elt made and the host upgraded with its rows computes no input again, and its first run gives each fingerprint that it had',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const { login } = database;
    const { table, view, computed, run } = notes(login);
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
    const before = await traced(login, 'marts.heard');
    // The declaration before the lineage had definition and claim.
    const former = new SqlServerDeclaration(
      warehouse.statements.map((statement) =>
        statement
          .replace('[definition] char(64) NULL, [claim] char(36) NULL,', '')
          .replace(/,\s+CHECK \(\[claim\] IS NOT NULL OR \S+ IS NULL\)/, ''),
      ),
      { name: '@eltjs/elt-sqlserver/warehouse', ledgerSchema: '_warehouse' },
    );
    await former.apply(database.admin, { rows: 'keep' });
    await warehouse.apply(database.admin, { rows: 'keep' });
    const kept = await traced(login, 'marts.heard');
    const claims = await database.admin.query(
      'SELECT DISTINCT [claim] FROM _warehouse.derived_lineage',
      {},
    );

    computes = 0;
    await run(derived);

    assert.deepEqual(claims, [{ claim: null }]);
    assert.deepEqual(kept, before);
    assert.equal(computes, 0);
    assert.equal(before.complete, true);
    assert.deepEqual(await traced(login, 'marts.heard'), before);
  },
);

// The destination of login, whose lineage calls moment after each read and each
// change of it: before and after a dataset refreshes.
function watched(login: SqlServerLogin, moment: () => Promise<void>) {
  class Watched extends SqlServerLineage {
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
  return new (class extends SqlServerDestination {
    override lineage() {
      return new Watched(() => new SqlServerDatabase(login).dataSource());
    }
  })({ login });
}

// Makes each row of its version.
class Versioned extends Shout {
  constructor(version: string) {
    super();
    this.version = version;
  }
  override async compute(inputs: readonly string[]) {
    return inputs.map((id) => ({ value: { loud: `${this.version} ${id}` } }));
  }
}

type Scratch = Awaited<ReturnType<typeof scratch>>;

const takenError = (error: unknown) =>
  error instanceof DerivedDatasetError && error.cause instanceof TakenError;

// What the refresh of a dataset does next, by the kind of the write.
type Moment =
  | 'claims'
  | 'opens_its_load'
  | 'prepares_or_tells_its_status'
  | 'commits_rows'
  | 'records'
  | 'publishes_a_view';

// A dataset of version with the name of moment, which calls reached in its
// refreshes.
function reaching(
  { into, table }: ReturnType<typeof notes>,
  moment: Moment,
  version: string,
  reached: (now: Moment) => Promise<void> = async () => {},
) {
  if (moment === 'publishes_a_view')
    return new (class extends View {
      override async refresh(...refresh: Parameters<View['refresh']>) {
        await reached('publishes_a_view');
        await super.refresh(...refresh);
      }
    })({
      into,
      name: moment,
      description: 'Some notes.',
      columns: { id: 'Note id.', loud: 'The version.' },
      sql: `SELECT id, N'${version}' AS loud FROM marts.notes`,
    });
  let refreshing = false;
  class Rule extends Versioned {
    override async madeBy() {
      // The pipeline asks for the definition before the refresh.
      if (refreshing) await reached('prepares_or_tells_its_status');
      return super.madeBy();
    }
    override async compute(inputs: readonly string[]) {
      await reached('commits_rows');
      return super.compute(inputs);
    }
  }
  return new (class extends ComputedDataset<string> {
    override async reads(
      ...asked: Parameters<ComputedDataset<string>['reads']>
    ) {
      await reached('claims');
      return super.reads(...asked);
    }
    override async refresh(
      ...refresh: Parameters<ComputedDataset<string>['refresh']>
    ) {
      await reached('opens_its_load');
      refreshing = true;
      await super.refresh(...refresh);
      refreshing = false;
      await reached('records');
    }
  })({
    into,
    name: moment,
    description: 'Something of each note.',
    from: [table],
    compute: new Rule(version),
  });
}

// All that the refreshes of the dataset called name leave in the database.
async function leftIn({ admin, login }: Scratch, name: string) {
  const rows = async (sql: string) =>
    (await admin.query(sql, {})).map((row) => ({ ...row }));
  return {
    rows: await rows(`SELECT * FROM marts.${name} ORDER BY [id]`),
    sql: await rows(
      `SELECT OBJECT_DEFINITION(OBJECT_ID(N'marts.${name}')) AS [sql]`,
    ),
    status: await rows(
      `SELECT * FROM _warehouse.derived_status WHERE [dataset] = N'marts.${name}'`,
    ),
    loads: await rows(
      `SELECT [id] FROM _warehouse._elt_loads WHERE [dataset] = N'${name}' ORDER BY [id]`,
    ),
    position: await rows(
      `SELECT [stream], [version], [position] FROM _warehouse.zukhruf_checkpoints WHERE [consumer_group] = N'${name}' ORDER BY [stream]`,
    ),
    lineage: await traced(login, `marts.${name}`),
  };
}

// The errors of one run of said-1 over a store of the version stored, with a
// dataset for each of moments, which calls meanwhile once, when the refresh of
// that dataset first gets there.
async function failuresOf(
  file: ReturnType<typeof notes>,
  moments: readonly Moment[],
  stored: string,
  meanwhile: (moment: Moment) => Promise<void>,
): Promise<unknown[]> {
  await file.run(moments.map((moment) => reaching(file, moment, stored)));
  const reached = new Set<Moment>();
  const run = file.run(
    moments.map((moment) =>
      reaching(file, moment, 'said-1', async (now) => {
        if (now !== moment || reached.has(moment)) return;
        reached.add(moment);
        await meanwhile(moment);
      }),
    ),
  );
  const errors = await run.then(
    () => [],
    (error: unknown) => {
      const failed: unknown[] =
        error instanceof AggregateError ? error.errors : [error];
      return failed;
    },
  );
  assert.deepEqual([...reached], moments);
  return errors;
}

void test.each(
  [
    [
      'unchanged',
      'said-1',
      ['opens_its_load', 'prepares_or_tells_its_status', 'publishes_a_view'],
    ],
    [
      'of a new definition',
      'said-0',
      [
        'opens_its_load',
        'prepares_or_tells_its_status',
        'commits_rows',
        'records',
        'publishes_a_view',
      ],
    ],
  ] as const,
  ([start, stored, writes]) =>
    test(
      `a run ${start} writes nothing more to a dataset that another definition took before a write of each kind and rejects, and it makes a dataset taken before its own claim`,
      { skip: emulation },
      async () => {
        await using database = await scratch();
        const { login, admin } = database;
        const taken = new Map<string, Awaited<ReturnType<typeof leftIn>>>();

        const errors = await failuresOf(
          notes(login),
          ['claims', ...writes],
          stored,
          async (moment) => {
            await admin.query(
              `UPDATE _warehouse.derived_lineage SET [definition] = REPLICATE('0', 64), [claim] = 'another', [fingerprint] = NULL WHERE [dataset] = N'marts.${moment}'`,
              {},
            );
            taken.set(moment, await leftIn(database, moment));
          },
        );

        for (const moment of writes)
          assert.deepEqual(
            await leftIn(database, moment),
            taken.get(moment),
            moment,
          );
        assert.deepEqual(
          errors.map((error) =>
            takenError(error) && error instanceof DerivedDatasetError
              ? error.dataset
              : error,
          ),
          writes,
        );
        const own = await leftIn(database, 'claims');
        assert.equal(taken.get('claims')?.lineage.complete, false);
        assert.equal(own.lineage.complete, true);
        assert.deepEqual(
          own.rows.map(({ loud }) => loud),
          ['said-1 a', 'said-1 b'],
        );
      },
    ),
);

void test.each(
  [
    'claims',
    'opens_its_load',
    'prepares_or_tells_its_status',
    'commits_rows',
    'records',
    'publishes_a_view',
  ] as const,
  (moment) =>
    test(
      `a run of a new definition succeeds when a run of its own definition runs from start to end before it ${moment.replaceAll('_', ' ')}, and the dataset is complete`,
      { skip: emulation },
      async () => {
        await using database = await scratch();
        const { login, admin } = database;
        const file = notes(login);
        let later: Awaited<ReturnType<typeof traced>> | undefined;

        const errors = await failuresOf(file, [moment], 'said-0', async () => {
          await file.run([reaching(file, moment, 'said-1')]);
          later = await traced(login, `marts.${moment}`);
        });

        const left = await traced(login, `marts.${moment}`);
        assert.deepEqual(errors, []);
        assert.equal(left.complete, true);
        assert.deepEqual(left, later);
        assert.deepEqual(
          (
            await admin.query(
              `SELECT DISTINCT LEFT([loud], 6) AS [version] FROM marts.${moment}`,
              {},
            )
          ).map(({ version }) => version),
          ['said-1'],
        );
      },
    ),
);

void test.each(
  [
    ['before it opens its load', 'has opened its load'],
    ['before it makes its tables', 'only claimed the dataset'],
    ['before it commits its rows', 'only claimed the dataset'],
  ] as const,
  ([when, far]) =>
    test(
      `a run writes nothing more ${when} once a later run ${far}, and that run then succeeds and computes no input twice`,
      { skip: emulation },
      async () => {
        await using database = await scratch();
        const { login, admin } = database;
        const { table, computed, run } = notes(login);
        const opens = when === 'before it opens its load';
        await run([
          computed(
            'said',
            table,
            opens ? new Versioned('said-1') : new Whole(),
          ),
        ]);
        const rows = async (sql: string) =>
          (await admin.query(sql, {})).map((row) => ({ ...row }));
        const stored = async () => ({
          objects: await rows(
            "SELECT [name], [object_id] FROM sys.objects WHERE SCHEMA_NAME([schema_id]) IN (N'marts', N'_warehouse') ORDER BY [object_id]",
          ),
          rows: await rows('SELECT * FROM _warehouse.raw_said ORDER BY [id]'),
          status: await rows('SELECT * FROM _warehouse.derived_status'),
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
        const claimed = watched(login, async () => {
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
                opens ? watched(login, takeOver) : undefined,
              ),
            ]),
            takenError,
          );
          assert.notEqual(before, undefined);
          assert.deepEqual(await stored(), before);
        } finally {
          resume.open();
          await later;
        }

        assert.deepEqual(computes, ['a', 'b']);
        assert.deepEqual(await rows('SELECT DISTINCT [rule] FROM marts.said'), [
          { rule: 'said-2' },
        ]);
        assert.equal((await traced(login, 'marts.said')).complete, true);
      },
    ),
);

test(
  'a run that a later run took a dataset from writes neither its own failure nor a skip into the status of that run, and warns of neither',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const { login, admin } = database;
    const { table, view, computed, run } = notes(login);
    const beside = new Shout();
    const over = (version: string) =>
      view(
        'heard',
        `SELECT s.id FROM marts.beside b JOIN marts.said s ON s.id = b.id WHERE N'${version}' <> N''`,
      );
    const status = async () =>
      (
        await admin.query(
          "SELECT * FROM _warehouse.derived_status WHERE [dataset] IN (N'marts.said', N'marts.heard') ORDER BY [dataset]",
          {},
        )
      ).map((row) => ({ ...row }));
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
    // Its turn comes last, so all of the first refresh was made before it.
    class Last extends Shout {
      override async compute(inputs: readonly string[]) {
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

    assert.notEqual(taken, undefined);
    assert.deepEqual(await status(), taken);
    assert.deepEqual(unrecorded, []);
  },
);

// How many sessions of the database wait for a lock.
const waiting = async (admin: Scratch['admin']) =>
  (
    await admin.query(
      "SELECT 1 AS [waits] FROM sys.dm_exec_requests WHERE [database_id] = DB_ID() AND [wait_type] LIKE N'LCK%'",
      {},
    )
  ).length;

const claimOf = (dataset: string, held: Readonly<Record<string, string>>) =>
  new Claim({
    dataset,
    held: Object.entries(held).map(([name, definition]) => ({
      name,
      dataset: `marts.${name}`,
      definitions: [definition],
    })),
  });

test(
  'a run of another definition cannot claim a dataset while a transaction that checked its claim is open, and the next one is refused, also when it spells the name in another case',
  { skip: emulation },
  async (t) => {
    await using database = await scratch();
    const { login, admin } = database;
    const { table, computed, run } = notes(login);
    await run([computed('said', table, new Versioned('said-1'))]);
    const definition = async () =>
      String(
        (
          await admin.query(
            'SELECT [definition] FROM _warehouse.derived_lineage',
            {},
          )
        )[0]?.definition,
      );
    const own = await definition();
    const claim = claimOf('SAID', { SAID: own });
    await using session = new SqlServerDatabase(login).dataSource();
    let later: Promise<unknown> | undefined;

    try {
      await session.transaction(async (transaction) => {
        await holdClaim(transaction, claim, 'marts.SAID');
        later = run([computed('said', table, new Versioned('said-2'))]);
        await waitFor(async () => assert.equal(await waiting(admin), 1), {
          signal: t.signal,
          interval: 20,
        });
        assert.equal(await definition(), own);
      });
    } finally {
      await later;
    }

    assert.notEqual(await definition(), own);
    await assert.rejects(
      session.transaction((transaction) =>
        holdClaim(transaction, claim, 'marts.SAID'),
      ),
      TakenError,
    );
  },
);

test(
  'a transaction that waited for the claim of a dataset below is refused, as it reads what that claim wrote',
  { skip: emulation },
  async (t) => {
    await using database = await scratch();
    const { login, admin } = database;
    const one = '1'.repeat(64);
    const two = '2'.repeat(64);
    const three = '3'.repeat(64);
    await admin.query(
      `INSERT INTO _warehouse.derived_lineage ([dataset], [relations], [reads], [fingerprint], [definition], [claim])
       VALUES (N'marts.one', N'["marts.one"]', N'[]', '${one}', '${one}', 'a'), (N'marts.two', N'["marts.two"]', N'["marts.one"]', '${two}', '${two}', 'b')`,
      {},
    );
    await using session = new SqlServerDatabase(login).dataSource();
    const claim = claimOf('two', { two, one });
    let checked: Promise<unknown> | undefined;

    // As a claim of one does: its own row, and no fingerprint of the one above.
    await admin.transaction(async (transaction) => {
      await transaction.query(
        `UPDATE _warehouse.derived_lineage SET [definition] = '${three}', [claim] = 'c', [reads] = NULL, [fingerprint] = NULL WHERE [dataset] = N'marts.one';
         UPDATE _warehouse.derived_lineage SET [fingerprint] = NULL WHERE [dataset] = N'marts.two'`,
        {},
      );
      checked = session
        .transaction((inside) => holdClaim(inside, claim, 'marts.two'))
        .catch((error: unknown) => error);
      await waitFor(async () => assert.equal(await waiting(admin), 1), {
        signal: t.signal,
        interval: 20,
      });
    });

    const refused = await checked;
    assert.ok(refused instanceof TakenError, String(refused));
    assert.match(refused.message, /^It reads one, or can read it, /);
  },
);

test(
  'a run that a run of another definition took a dataset from, once it wrote all but the position of its refresh, keeps no position',
  { skip: emulation },
  async (t) => {
    await using database = await scratch();
    const { login, admin } = database;
    const { table, computed, run } = notes(login);
    const position = async () =>
      (
        await admin.query(
          "SELECT [version], [position] FROM _warehouse.zukhruf_checkpoints WHERE [consumer_group] = N'said'",
          {},
        )
      ).map((row) => ({ ...row }));
    await using other = new SqlServerDatabase(login).dataSource();
    let before: Awaited<ReturnType<typeof position>> | undefined;
    let claiming: Promise<unknown> | undefined;
    const claimed = new Latch();
    // The commit of the position waits for the row of its checkpoint.
    class Older extends Versioned {
      override async compute(inputs: readonly string[]) {
        claiming ??= other.transaction(async (transaction) => {
          await transaction.query(
            "SELECT 1 AS [held] FROM _warehouse.zukhruf_checkpoints WITH (UPDLOCK, HOLDLOCK) WHERE [consumer_group] = N'said'",
            {},
          );
          before = await position();
          claimed.open();
          await waitFor(async () => assert.equal(await waiting(admin), 1), {
            signal: t.signal,
            interval: 20,
          });
          await transaction.query(
            "UPDATE _warehouse.derived_lineage SET [definition] = REPLICATE('0', 64), [claim] = 'another', [fingerprint] = NULL WHERE [dataset] = N'marts.said'",
            {},
          );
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
      (await admin.query('SELECT DISTINCT [rule] FROM marts.said', {})).map(
        ({ rule }) => rule,
      ),
      ['said-1'],
    );
  },
);

test(
  'a run that waits to withdraw a view does not drop the view that a later run published before it, once that run took the dataset below',
  { skip: emulation },
  async (t) => {
    await using database = await scratch();
    const { login, admin } = database;
    const { into, view, run } = notes(login, () => {
      throw new Error('the source is down');
    });
    await using ahead = new SqlServerDatabase(login).dataSource();
    await using later = new SqlServerDatabase(login).dataSource();
    const waiters = (count: number) =>
      waitFor(async () => assert.equal(await waiting(admin), count), {
        signal: t.signal,
        interval: 20,
      });
    // The lock of marts goes to those that ask for it in their order: the older
    // run that finds no said, then the later run, then the older run that
    // withdraws heard.
    const held = new Latch();
    const takeOver = async () => {
      const first = ahead.transaction(async (transaction) => {
        await takeLock(transaction, marts);
        held.open();
        await waiters(2);
      });
      const second = later.transaction(async (transaction) => {
        await held.wait();
        await waiters(1);
        await takeLock(transaction, marts);
        await waiters(1);
        for (const sql of [
          "CREATE VIEW marts.said AS SELECT N'a' AS id",
          'CREATE VIEW marts.heard AS SELECT id FROM marts.said',
          "UPDATE _warehouse.derived_lineage SET [definition] = REPLICATE('0', 64), [claim] = 'another' WHERE [dataset] = N'marts.said'",
        ])
          await transaction.query(sql, {});
      });
      await Promise.all([first, second]);
    };
    let taking: Promise<unknown> | undefined;
    class Heard extends View {
      override async refresh(...refresh: Parameters<View['refresh']>) {
        taking ??= takeOver();
        await held.wait();
        await super.refresh(...refresh);
      }
    }

    await assert.rejects(
      run([
        view('said', 'SELECT id FROM marts.notes'),
        new Heard({
          into,
          name: 'heard',
          description: 'Some notes.',
          columns: { id: 'Note id.' },
          sql: 'SELECT id FROM marts.said',
        }),
      ]),
      /the source is down/,
    );
    await taking;

    assert.deepEqual(
      (await admin.query('SELECT id FROM marts.heard', {})).map(({ id }) => id),
      ['a'],
    );
  },
);

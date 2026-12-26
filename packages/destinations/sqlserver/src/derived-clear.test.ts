import assert from 'node:assert/strict';

import { SemaphoreSlim } from '@zukhruf/async';
import { test } from '@zukhruf/parameterized-test';
import { SqlServer } from '@zukhruf/testing/sqlserver';

import {
  Connection,
  Copy,
  DerivedDatasetError,
  IterableSource,
  type LoadedRow,
  Pipeline,
  type RuleColumns,
  type RuleValues,
  TableRule,
  type TableRuleResult,
  UniformRule,
} from '@eltjs/elt';
import { SqlServerDatabase } from '@eltjs/sdk-microsoft-sql-server';

import {
  ComputedDataset,
  SqlServerDestination,
  type SqlServerLogin,
  SqlServerSyncHistory,
  View,
  warehouse,
} from './index.ts';

const sqlServer = new SqlServer({ environment: process.env });
const emulation = await SqlServer.emulation({ environment: process.env });

// A database of its own for one test, which keeps row versions for readers,
// with the warehouse that a host applies before the first load.
async function scratch() {
  const database = await sqlServer.database();
  const login: SqlServerLogin = {
    ...database.config,
    trustServerCertificate: true,
  };
  await using admin = new SqlServerDatabase(login).dataSource();
  await admin.query(
    `ALTER DATABASE [${database.database}] SET ALLOW_SNAPSHOT_ISOLATION ON; ALTER DATABASE [${database.database}] SET READ_COMMITTED_SNAPSHOT ON WITH ROLLBACK IMMEDIATE`,
    {},
  );
  await warehouse.apply(admin, { rows: 'keep' });
  return {
    login,
    [Symbol.asyncDispose]: () => database[Symbol.asyncDispose](),
  };
}

type Note = { readonly id: string; readonly text: string };

const noteSchema = {
  description: 'One note.',
  type: 'object',
  properties: {
    id: { description: 'Id of the note.', type: 'string' },
    text: { description: 'Text of the note.', type: 'string' },
  },
  required: ['id', 'text'],
} as const;

const key = { name: 'id', description: 'Note id.' };
const reads = ['id', 'text'] as const;
const read = (row: LoadedRow<'id' | 'text'>) => ({
  key: String(row.id),
  input: String(row.text),
});

// Each text in capitals. It notes each text it is asked for.
class Loud extends UniformRule<
  string,
  { loud: { type: 'text'; description: string } },
  typeof reads
> {
  readonly key = key;
  readonly output = {
    loud: { type: 'text', description: 'The text in capitals.' },
  } as const;
  readonly batch = 10;
  readonly concurrency = 1;
  readonly reads = reads;
  readonly read = read;
  readonly asked: string[];
  constructor(asked: string[]) {
    super();
    this.asked = asked;
  }
  async madeBy() {
    return 'loud-v1';
  }
  async compute(texts: readonly string[]) {
    this.asked.push(...texts);
    return texts.map((text) => ({ value: { loud: text.toUpperCase() } }));
  }
}

// The words of each text, one part a word.
class Words extends TableRule<string, RuleColumns, RuleColumns, typeof reads> {
  readonly key = key;
  readonly output: RuleColumns = {
    word: { type: 'text', description: 'A word.' },
  };
  readonly place: RuleColumns = {};
  readonly batch = 10;
  readonly concurrency = 1;
  readonly reads = reads;
  readonly read = read;
  readonly asked: string[];
  constructor(asked: string[]) {
    super();
    this.asked = asked;
  }
  async identity() {
    return 'words-v1';
  }
  async fingerprint() {
    return 'words-v1';
  }
  async compute(
    texts: readonly string[],
  ): Promise<readonly TableRuleResult<RuleValues<RuleColumns>>[]> {
    this.asked.push(...texts);
    return texts.map((text) => {
      const [first = '', ...rest] = text.split(' ');
      return { parts: [{ word: first }, ...rest.map((word) => ({ word }))] };
    });
  }
}

// Private and shared notes in one database. loud and words read both tables, and
// loud_threads reads a view whose text holds a private note beside a shared
// one.
function notes(login: SqlServerLogin) {
  const rows: { secret: readonly Note[]; shared: readonly Note[] } = {
    secret: [{ id: 's1', text: 'my secret words' }],
    shared: [{ id: 'k1', text: 'open words' }],
  };
  const source = new IterableSource({
    identity: 'notes',
    streams: {
      secret: {
        description: 'Private notes.',
        jsonSchema: noteSchema,
        primaryKey: ['id'],
        snapshot: () => rows.secret,
      },
      shared: {
        description: 'Shared notes.',
        jsonSchema: noteSchema,
        primaryKey: ['id'],
        snapshot: () => rows.shared,
      },
    },
  });
  const into = new SqlServerDestination({ login });
  const secret = into.table('secret');
  const shared = into.table('shared');
  const threads = new View({
    into,
    name: 'threads',
    description: 'Each shared note with the private notes.',
    columns: { id: 'Note id.', text: 'The texts.' },
    sql: `SELECT id, text + N' ' + COALESCE((SELECT STRING_AGG(text, N' ') FROM secret), N'') AS text FROM shared`,
  });
  const asked: string[] = [];
  const steps = {
    secret: new Copy(source.streams.secret, secret),
    shared: new Copy(source.streams.shared, shared),
  };
  const dataset = {
    into,
    description: 'Made of the notes.',
  };
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SqlServerSyncHistory({ login }),
    connections: [
      new Connection({
        name: 'notes',
        source,
        destination: into,
        steps: [steps.secret, steps.shared],
      }),
    ],
    derived: [
      threads,
      new ComputedDataset({
        ...dataset,
        name: 'loud',
        from: [secret, shared],
        compute: new Loud(asked),
      }),
      new ComputedDataset({
        ...dataset,
        name: 'words',
        from: [secret, shared],
        compute: new Words(asked),
      }),
      new ComputedDataset({
        ...dataset,
        name: 'loud_threads',
        from: [threads],
        compute: new Loud(asked),
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
  return { rows, steps, asked, pipeline };
}

// Each table of the database with a row that holds a private text.
async function secretTables(login: SqlServerLogin): Promise<string[]> {
  await using connection = new SqlServerDatabase(login).dataSource();
  const tables = await connection.query(
    `SELECT SCHEMA_NAME(schema_id) + N'.' + name AS name FROM sys.tables ORDER BY 1`,
    {},
  );
  const found: string[] = [];
  for (const { name } of tables) {
    const [row] = await connection.query(
      `SELECT (SELECT * FROM ${String(name)} FOR JSON PATH) AS held`,
      {},
    );
    if (/(?:my|older) secret/i.test(String(row?.held)))
      found.push(String(name));
  }
  return found;
}

async function all(login: SqlServerLogin, query: string) {
  await using connection = new SqlServerDatabase(login).dataSource();
  return (await connection.query(query, {})).map((row) => ({ ...row }));
}

async function execute(login: SqlServerLogin, statement: string) {
  await using connection = new SqlServerDatabase(login).dataSource();
  await connection.query(statement, {});
}

test(
  'a clear of every copy leaves nothing made of its rows, in no table and no history, and asks no rule',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const { login } = database;
    const { rows, asked, pipeline } = notes(login);
    rows.secret = [{ id: 's1', text: 'older secret words' }];
    await pipeline.run();
    rows.secret = [{ id: 's1', text: 'my secret words' }];
    await pipeline.run();
    assert.notDeepEqual(await secretTables(login), []);
    asked.length = 0;

    await pipeline.clear();

    assert.deepEqual(
      {
        left: await secretTables(login),
        loud: await all(login, 'SELECT id FROM marts.loud'),
        words: await all(login, 'SELECT id FROM marts.words_parts'),
        threads: await all(login, 'SELECT id FROM marts.loud_threads'),
        asked,
      },
      { left: [], loud: [], words: [], threads: [], asked: [] },
    );
  },
);

test(
  'a clear of one copy keeps what was made of the other one, removes a row whose input held both, and the next run makes it again',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const { login } = database;
    const { rows, steps, asked, pipeline } = notes(login);
    await pipeline.run();
    asked.length = 0;

    await pipeline.clear([steps.secret]);

    const cleared = {
      left: await secretTables(login),
      loud: await all(login, 'SELECT id, loud FROM marts.loud'),
      words: await all(
        login,
        'SELECT id, word FROM marts.words_parts ORDER BY seq',
      ),
      threads: await all(login, 'SELECT id FROM marts.loud_threads'),
      asked: [...asked],
      status: await all(
        login,
        'SELECT dataset, state, CAST(pending AS int) AS pending FROM marts.derived_status ORDER BY dataset',
      ),
    };
    rows.secret = [];
    await pipeline.run();
    assert.deepEqual(cleared, {
      left: [],
      loud: [{ id: 'k1', loud: 'OPEN WORDS' }],
      words: [
        { id: 'k1', word: 'open' },
        { id: 'k1', word: 'words' },
      ],
      threads: [],
      asked: [],
      status: [
        { dataset: 'marts.loud', state: 'current', pending: 0 },
        { dataset: 'marts.loud_threads', state: 'current', pending: 1 },
        { dataset: 'marts.threads', state: 'current', pending: null },
        { dataset: 'marts.words', state: 'current', pending: 0 },
      ],
    });
    assert.deepEqual(
      await all(login, 'SELECT id, loud FROM marts.loud_threads'),
      [{ id: 'k1', loud: 'OPEN WORDS ' }],
    );
  },
);

test(
  'a clear forgets what a refresh before it moved into the history of a dataset',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const { login } = database;
    const { rows, pipeline } = notes(login);
    await pipeline.run();
    rows.secret = [];
    await pipeline.run();
    assert.notDeepEqual(await secretTables(login), []);

    await pipeline.clear();

    assert.deepEqual(await secretTables(login), []);
  },
);

test(
  'a dataset that a clear could not empty rejects the clear, the others are emptied, and the clear again empties it',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const { login } = database;
    const { pipeline } = notes(login);
    await pipeline.run();
    await execute(
      login,
      `CREATE TRIGGER _warehouse.refuse ON _warehouse.raw_loud INSTEAD OF DELETE AS THROW 50000, N'refused', 1`,
    );

    await assert.rejects(
      pipeline.clear(),
      (error) =>
        error instanceof DerivedDatasetError && error.dataset === 'loud',
    );
    const refused = await secretTables(login);
    await execute(login, 'DROP TRIGGER _warehouse.refuse');
    await pipeline.clear();

    assert.deepEqual(
      { refused, left: await secretTables(login) },
      { refused: ['_warehouse.raw_loud'], left: [] },
    );
  },
);

test(
  'a clear before the first run makes no dataset',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const { login } = database;
    const { asked, pipeline } = notes(login);

    await pipeline.clear();

    assert.deepEqual(
      {
        made: await all(
          login,
          `SELECT name FROM sys.objects WHERE name LIKE '%loud%' OR name LIKE '%words%'`,
        ),
        asked,
      },
      { made: [], asked: [] },
    );
  },
);

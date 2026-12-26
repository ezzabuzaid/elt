import assert from 'node:assert/strict';

import { SemaphoreSlim } from '@zukhruf/async';
import { test } from '@zukhruf/parameterized-test';
import { Postgres } from '@zukhruf/testing/postgres';
import postgres from 'postgres';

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

import {
  ComputedDataset,
  PostgresDestination,
  PostgresSyncHistory,
  View,
} from './index.ts';
import { warehouseDatabases } from './testing/warehouse-databases.ts';

const databases = warehouseDatabases(
  new Postgres({ environment: process.env }),
);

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
function notes(url: string) {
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
  const into = new PostgresDestination({ url });
  const secret = into.table('secret');
  const shared = into.table('shared');
  const threads = new View({
    into,
    name: 'threads',
    description: 'Each shared note with the private notes.',
    columns: { id: 'Note id.', text: 'The texts.' },
    sql: `SELECT id, text || ' ' || coalesce((SELECT string_agg(text, ' ') FROM secret), '') AS text FROM shared`,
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
    history: new PostgresSyncHistory({ url }),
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
async function secretTables(url: string): Promise<string[]> {
  await using sql = postgres(url, { max: 1, onnotice: () => {} });
  const tables = await sql<{ name: string }[]>`
    SELECT format('%I.%I', table_schema, table_name) AS name
    FROM information_schema.tables
    WHERE table_type = 'BASE TABLE' AND table_schema IN ('_warehouse', 'marts')
    ORDER BY 1`;
  const found: string[] = [];
  for (const { name } of tables) {
    const [row] = await sql.unsafe(
      `SELECT 1 FROM ${name} AS t WHERE t::text ~* '(my|older) secret' LIMIT 1`,
    );
    if (row !== undefined) found.push(name);
  }
  return found;
}

async function all(url: string, query: string) {
  await using sql = postgres(url, { max: 1, onnotice: () => {} });
  return [...(await sql.unsafe(query))];
}

async function execute(url: string, statement: string) {
  await using sql = postgres(url, { max: 1, onnotice: () => {} });
  await sql.unsafe(statement);
}

test('a clear of every copy leaves nothing made of its rows, in no table and no history, and asks no rule', async () => {
  await using database = await databases.database();
  const url = database.connectionString;
  const { rows, asked, pipeline } = notes(url);
  rows.secret = [{ id: 's1', text: 'older secret words' }];
  await pipeline.run();
  rows.secret = [{ id: 's1', text: 'my secret words' }];
  await pipeline.run();
  assert.notDeepEqual(await secretTables(url), []);
  asked.length = 0;

  await pipeline.clear();

  assert.deepEqual(
    {
      left: await secretTables(url),
      loud: await all(url, 'SELECT id FROM marts.loud'),
      words: await all(url, 'SELECT id FROM marts.words_parts'),
      threads: await all(url, 'SELECT id FROM marts.loud_threads'),
      asked,
    },
    { left: [], loud: [], words: [], threads: [], asked: [] },
  );
});

test('a clear of one copy keeps what was made of the other one, removes a row whose input held both, and the next run makes it again', async () => {
  await using database = await databases.database();
  const url = database.connectionString;
  const { rows, steps, asked, pipeline } = notes(url);
  await pipeline.run();
  asked.length = 0;

  await pipeline.clear([steps.secret]);

  const cleared = {
    left: await secretTables(url),
    loud: await all(url, 'SELECT id, loud FROM marts.loud'),
    words: await all(
      url,
      'SELECT id, word FROM marts.words_parts ORDER BY seq',
    ),
    threads: await all(url, 'SELECT id FROM marts.loud_threads'),
    asked: [...asked],
    status: await all(
      url,
      'SELECT dataset, state, pending::int FROM marts.derived_status ORDER BY dataset',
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
  assert.deepEqual(await all(url, 'SELECT id, loud FROM marts.loud_threads'), [
    { id: 'k1', loud: 'OPEN WORDS ' },
  ]);
});

test('a clear forgets what a refresh before it moved into the history of a dataset', async () => {
  await using database = await databases.database();
  const url = database.connectionString;
  const { rows, pipeline } = notes(url);
  await pipeline.run();
  rows.secret = [];
  await pipeline.run();
  assert.notDeepEqual(await secretTables(url), []);

  await pipeline.clear();

  assert.deepEqual(await secretTables(url), []);
});

test('a dataset that a clear could not empty rejects the clear, the others are emptied, and the clear again empties it', async () => {
  await using database = await databases.database();
  const url = database.connectionString;
  const { pipeline } = notes(url);
  await pipeline.run();
  await execute(
    url,
    `CREATE FUNCTION refuse() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN RAISE EXCEPTION 'refused'; END$$;
    CREATE TRIGGER refuse BEFORE DELETE ON _warehouse.raw_loud FOR EACH ROW EXECUTE FUNCTION refuse()`,
  );

  await assert.rejects(
    pipeline.clear(),
    (error) => error instanceof DerivedDatasetError && error.dataset === 'loud',
  );
  const refused = await secretTables(url);
  await execute(url, 'DROP TRIGGER refuse ON _warehouse.raw_loud');
  await pipeline.clear();

  assert.deepEqual(
    { refused, left: await secretTables(url) },
    { refused: ['_warehouse.raw_loud'], left: [] },
  );
});

test('a clear before the first run makes no dataset', async () => {
  await using database = await databases.database();
  const url = database.connectionString;
  const { asked, pipeline } = notes(url);

  await pipeline.clear();

  assert.deepEqual(
    {
      made: await all(
        url,
        `SELECT relname FROM pg_class WHERE relname LIKE '%loud%' OR relname LIKE '%words%'`,
      ),
      asked,
    },
    { made: [], asked: [] },
  );
});

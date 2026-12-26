import assert from 'node:assert/strict';
import { join } from 'node:path';

import { Latch, SemaphoreSlim } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { test } from '@zukhruf/parameterized-test';
import { open } from '@zukhruf/sqlite-open';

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
  SQLiteDestination,
  SQLiteSyncHistory,
  View,
} from './index.ts';
import { withWarehouse } from './testing/warehouse.ts';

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

// Each text in capitals. It notes each text it is asked for, and answers a call
// only once held opens, while the test sets it.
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
  held: { readonly asked: Latch; readonly answer: Latch } | undefined;
  async compute(texts: readonly string[]) {
    this.asked.push(...texts);
    this.held?.asked.open();
    await this.held?.answer.wait();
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

// Private and shared notes in one file. loud and words read both tables, and
// loud_threads reads a view whose text holds a private note beside a shared
// one. The three are in the file of the notes, or in elsewhere.
function notes(directory: string, elsewhere?: SQLiteDestination) {
  const path = join(directory, 'data.sqlite');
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
  const into = withWarehouse(new SQLiteDestination({ path }));
  const secret = into.table('secret');
  const shared = into.table('shared');
  const threads = new View({
    into,
    name: 'threads',
    description: 'Each shared note with the private notes.',
    columns: { id: 'Note id.', text: 'The texts.' },
    sql: `SELECT id, text || ' ' || coalesce((SELECT group_concat(text) FROM secret), '') AS text FROM shared`,
  });
  const asked: string[] = [];
  const loud = new Loud(asked);
  const steps = {
    secret: new Copy(source.streams.secret, secret),
    shared: new Copy(source.streams.shared, shared),
  };
  const dataset = {
    into: elsewhere ?? into,
    description: 'Made of the notes.',
  };
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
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
        compute: loud,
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
  return { path, rows, steps, asked, loud, pipeline };
}

// Each table of the file with a row that holds the word secret.
function secretTables(path: string): string[] {
  using database = open(path, { readOnly: true });
  return database
    .prepare(`SELECT "name" FROM sqlite_schema WHERE "type" = 'table'`)
    .all()
    .map(({ name }) => String(name))
    .filter((name) =>
      database
        .prepare(`SELECT * FROM "${name}"`)
        .all()
        .some((row) =>
          Object.entries(row).some(
            ([column, value]) =>
              !['target', 'stream', 'streams'].includes(column) &&
              /(?:my|older) secret/i.test(String(value)),
          ),
        ),
    );
}

function all(path: string, sql: string) {
  using database = open(path, { readOnly: true });
  return database
    .prepare(sql)
    .all()
    .map((row) => ({ ...row }));
}

test('a clear of every copy leaves nothing made of its rows, in no table and no history, and asks no rule', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-clear-');
  const { path, rows, asked, pipeline } = notes(scratch.path);
  rows.secret = [{ id: 's1', text: 'older secret words' }];
  await pipeline.run();
  rows.secret = [{ id: 's1', text: 'my secret words' }];
  await pipeline.run();
  assert.notDeepEqual(secretTables(path), []);
  asked.length = 0;

  await pipeline.clear();

  assert.deepEqual(
    {
      left: secretTables(path),
      loud: all(path, 'SELECT id FROM loud'),
      words: all(path, 'SELECT id FROM words_parts'),
      threads: all(path, 'SELECT id FROM loud_threads'),
      asked,
    },
    { left: [], loud: [], words: [], threads: [], asked: [] },
  );
});

test('a clear of one copy keeps what was made of the other one, removes a row whose input held both, and the next run makes it again', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-clear-');
  const { path, rows, steps, asked, pipeline } = notes(scratch.path);
  await pipeline.run();
  asked.length = 0;

  await pipeline.clear([steps.secret]);

  const cleared = {
    left: secretTables(path),
    loud: all(path, 'SELECT id, loud FROM loud'),
    words: all(path, 'SELECT id, word FROM words_parts ORDER BY seq'),
    threads: all(path, 'SELECT id FROM loud_threads'),
    asked: [...asked],
    status: all(
      path,
      'SELECT dataset, state, pending FROM derived_status ORDER BY dataset',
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
      { dataset: 'loud', state: 'current', pending: 0 },
      { dataset: 'loud_threads', state: 'current', pending: 1 },
      { dataset: 'threads', state: 'current', pending: null },
      { dataset: 'words', state: 'current', pending: 0 },
    ],
  });
  assert.deepEqual(all(path, 'SELECT id, loud FROM loud_threads'), [
    { id: 'k1', loud: 'OPEN WORDS ' },
  ]);
});

test('a clear forgets what a refresh before it moved into the history of a dataset, also in another file than the copies', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-clear-');
  // Its commits have a numbering of their own, which the clear of a copy in
  // another file does not expire.
  const elsewhere = withWarehouse(
    new SQLiteDestination({ path: join(scratch.path, 'elsewhere.sqlite') }),
  );
  const { rows, pipeline } = notes(scratch.path, elsewhere);
  await pipeline.run();
  rows.secret = [];
  await pipeline.run();
  assert.notDeepEqual(secretTables(elsewhere.path), []);

  await pipeline.clear();

  assert.deepEqual(secretTables(elsewhere.path), []);
});

test('a dataset that a clear could not empty rejects the clear, the others are emptied, and the clear again empties it', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-clear-');
  const { path, pipeline } = notes(scratch.path);
  await pipeline.run();
  {
    using database = open(path);
    database.exec(
      `CREATE TRIGGER refuse BEFORE DELETE ON raw_loud BEGIN SELECT raise(ABORT, 'refused'); END`,
    );
  }

  await assert.rejects(
    pipeline.clear(),
    (error) => error instanceof DerivedDatasetError && error.dataset === 'loud',
  );
  const refused = secretTables(path);
  {
    using database = open(path);
    database.exec('DROP TRIGGER refuse');
  }
  await pipeline.clear();

  assert.deepEqual(
    { refused, left: secretTables(path) },
    { refused: ['raw_loud'], left: [] },
  );
});

test('a clear before the first run makes no dataset', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-clear-');
  const { path, asked, pipeline } = notes(scratch.path);

  await pipeline.clear();

  assert.deepEqual(
    {
      made: all(
        path,
        `SELECT name FROM sqlite_schema WHERE name LIKE '%loud%' OR name LIKE '%words%'`,
      ),
      asked,
    },
    { made: [], asked: [] },
  );
});

test('a clear during a run whose rule still computes a cleared text leaves nothing of it once the rule answers', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-clear-');
  const { path, loud, pipeline } = notes(scratch.path);
  const held = { asked: new Latch(), answer: new Latch() };
  loud.held = held;
  const run = pipeline.run().then(
    () => 'done',
    (error: unknown) => error,
  );
  await held.asked.wait();

  await pipeline.clear();
  held.answer.open();
  const ended = await run;

  assert.deepEqual(
    { ended, left: secretTables(path) },
    { ended: 'done', left: [] },
  );
});

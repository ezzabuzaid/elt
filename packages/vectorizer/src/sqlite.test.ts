// The vectorizer through a real Pipeline and a real SQLite file, read back
// through the store and the retrievers of @zukhruf/retrieval, as a host reads
// it. The embedding model is the one stand-in (LetterModel).
import assert from 'node:assert/strict';
import { AsyncLocalStorage } from 'node:async_hooks';
import { mkdir, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { setImmediate } from 'node:timers/promises';

import { Latch, SemaphoreSlim } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { test } from '@zukhruf/parameterized-test';
import {
  ContextWindow,
  FusionRetriever,
  type Metadata,
  type Retriever,
} from '@zukhruf/retrieval';
import {
  AndMatch,
  OrMatch,
  SqliteBM25Retriever,
  SqliteEmbeddingRetriever,
  SqliteExactSearch,
  SqliteKeywordIndex,
  type SqliteMatch,
  SqlitePassageStore,
  SqlitePassageVectors,
} from '@zukhruf/retrieval/sqlite';
import { SqliteDeclaration } from '@zukhruf/schema-drift/sqlite';
import { open } from '@zukhruf/sqlite-open';
import { waitFor } from '@zukhruf/testing/async';
import { install } from '@zukhruf/vectors/sqlite';
import { customProvider } from 'ai';
import { countTokens } from 'gpt-tokenizer/encoding/cl100k_base';

import type { Tokenizer } from '@eltjs/chunking';
import {
  Catalog,
  Connection,
  Copy,
  type CopyConfiguration,
  DerivedDatasetError,
  DocumentParser,
  Gauge,
  IterableSource,
  LocalFiles,
  Pipeline,
  PipelineError,
  Source,
  Stream,
  TakenError,
  TextDocumentParser,
  type Upstream,
} from '@eltjs/elt';
import {
  SQLiteDestination,
  SQLiteSyncHistory,
  type SQLiteTable,
  View,
  readDerivedStatus,
  warehouse,
} from '@eltjs/elt-sqlite';

import { type ChunkingOptions, Vectorizer } from './sqlite.ts';
import { LetterModel } from './testing/letter-model.ts';

// The destination, with the warehouse declaration applied to its file, as a
// host applies it before the first load.
function withWarehouse(destination: SQLiteDestination): SQLiteDestination {
  using database = open(destination.path);
  warehouse.apply(database, { rows: 'keep' });
  return destination;
}

// The vocabulary of OpenAI's text-embedding-3-small.
const cl100k: Tokenizer = { name: 'cl100k_base', count: countTokens };

type Task = {
  readonly name: string;
  readonly title: string;
  readonly body: string;
  readonly category: string;
};

const tasksSchema = {
  type: 'object',
  description: 'A task.',
  properties: {
    name: { type: 'string', description: 'Name of the task.' },
    title: { type: 'string', description: 'Title of the task.' },
    body: { type: 'string', description: 'What the task asks.' },
    category: { type: 'string', description: 'Kind of task.' },
  },
  required: ['name', 'title', 'body', 'category'],
} as const;

const sizes = (maxTokens = 200, overlapTokens = 0): ChunkingOptions => ({
  tokenizer: cl100k,
  maxTokens,
  overlapTokens,
});

// A pipeline that copies the tasks the host holds into one SQLite file, and a
// vectorizer named docs over them; derived lists what comes before and after
// the vectorizer.
function tasksPipeline({
  directory,
  rows,
  model = new LetterModel(),
  chunking = sizes(),
  metadata = ['category'],
  key = 'name',
  columns = ['title', 'body'],
  closedWorld = false,
  incremental = false,
  keywords,
  after = () => [],
  moment = async () => {},
}: {
  readonly directory: string;
  readonly rows: () => readonly Task[];
  readonly model?: LetterModel | string;
  readonly chunking?: ChunkingOptions;
  readonly metadata?: readonly string[];
  readonly key?: string;
  readonly columns?: readonly [string, ...string[]];
  readonly closedWorld?: boolean;
  // An incremental copy with append_dedup, in place of a full refresh with
  // overwrite_dedup.
  readonly incremental?: boolean;
  readonly keywords?: { readonly tokenize: string };
  readonly after?: (
    destination: SQLiteDestination,
  ) => readonly (View | Vectorizer)[];
  // Called after each read and each change of the lineage: before and after a
  // member refreshes.
  readonly moment?: () => Promise<void>;
}) {
  const path = join(directory, 'tasks.sqlite');
  const source = new IterableSource({
    identity: 'tasks',
    streams: {
      tasks: {
        description: 'The tasks that the test gives.',
        jsonSchema: tasksSchema,
        primaryKey: ['name'],
        ...(closedWorld ? { deletions: 'closed-world' as const } : {}),
        snapshot: () => rows(),
      },
    },
  });
  class Watched extends SQLiteDestination {
    override lineage() {
      return new Proxy(super.lineage(), {
        get: (store, member) =>
          member === 'open'
            ? async () => {
                const open = await store.open();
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
            : (name: string) => store.key(name),
      });
    }
  }
  const destination = withWarehouse(new Watched({ path }));
  const target = destination.table('tasks');
  const vectorizer = new Vectorizer({
    into: destination,
    from: target,
    name: 'docs',
    description: 'The tasks.',
    key,
    loading: { columns },
    chunking,
    embedding: { model, dimensions: 26, clock: globalThis },
    metadata,
    keywords,
  });
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name: 'tasks',
        source,
        destination,
        steps: [
          new Copy(
            source.streams.tasks,
            target,
            incremental
              ? {
                  id: 'tasks',
                  syncMode: 'incremental',
                  destinationSyncMode: 'append_dedup',
                }
              : {
                  syncMode: 'full_refresh',
                  destinationSyncMode: 'overwrite_dedup',
                },
          ),
        ],
      }),
    ],
    derived: [vectorizer, ...after(destination)],
    admission: new SemaphoreSlim(1),
  });
  return { path, pipeline, vectorizer, destination, target };
}

// The retrievers of @zukhruf/retrieval over the contract, on a read-only
// connection that can compute vec_distance_cosine and that allows extensions,
// so SqliteKeywordIndex can load its native scoring (zukhruf #7499).
function retrieval(path: string, vectorizer: Vectorizer, model: LetterModel) {
  const database = open(path, { readOnly: true, allowExtension: true });
  install(database);
  const store = new SqlitePassageStore({
    database,
    passages: vectorizer.contract.passages,
    metadata: (columns) => columns,
  });
  return {
    database,
    store,
    embedding: new SqliteEmbeddingRetriever({
      model,
      search: new SqliteExactSearch(
        new SqlitePassageVectors({ store, table: vectorizer.contract.vectors }),
      ),
    }),
    keywords: (
      Match: new (
        index: SqliteKeywordIndex,
      ) => SqliteMatch<Metadata> = AndMatch,
    ) =>
      new SqliteBM25Retriever({
        matching: new Match(
          new SqliteKeywordIndex({ store, table: vectorizer.contract.index }),
        ),
      }),
    [Symbol.dispose]: () => database.close(),
  };
}

function rowsOf(path: string, sql: string) {
  using database = open(path, { readOnly: true });
  return database.prepare(sql).all();
}

// FTS5's own check of an external-content index against its content table.
function integrityCheck(path: string): void {
  using database = open(path);
  database
    .prepare(
      `INSERT INTO "docs_passages_fts" ("docs_passages_fts") VALUES ('integrity-check')`,
    )
    .run();
}

const task = (name: string, title: string, body = '', category = 'easy') => ({
  name,
  title,
  body,
  category,
});

test('a member that the store refuses fails only the vectorizer: the run rejects naming the vectorizer and the member, the members after it are skipped by it, the copy and a later view still refresh, and the index keeps the rows of the pass before', async () => {
  await using scratch = await new TemporaryFiles().directory('vectorizer-');
  let rows = [task('a', 'fix git history'), task('c', 'boom stays')];
  const model = new LetterModel();
  const tasks = tasksPipeline({
    directory: scratch.path,
    rows: () => rows,
    model,
    after: (destination) => [
      new View({
        into: destination,
        name: 'task_names',
        description: 'The name of each task.',
        columns: { name: 'Name of the task.' },
        sql: 'SELECT "name" FROM "tasks"',
      }),
    ],
  });
  await tasks.pipeline.run();
  {
    // The store refuses to remove the keywords of c, after the refresh
    // already wrote the new text of a: a table that the vectorizer does not
    // declare refers to them. A trigger on docs_keywords would not refuse,
    // since the refresh drops each trigger on its table that the index does
    // not make (vectorizer ADR 0002).
    using database = open(tasks.path);
    database.exec(
      `CREATE TABLE "pins" ("keyword" TEXT NOT NULL REFERENCES "docs_keywords" ("id")) STRICT`,
    );
    database.exec(`INSERT INTO "pins" ("keyword") VALUES ('c:0')`);
  }
  const refreshedAt = () =>
    rowsOf(
      tasks.path,
      `SELECT "refreshed_at" FROM "derived_status" WHERE "dataset" = 'task_names'`,
    )[0]?.refreshed_at;
  const before = refreshedAt();
  rows = [task('a', 'fix git branches')];

  const error = await tasks.pipeline.run().then(
    () => assert.fail('the refused member should fail the run'),
    (failure: unknown) => failure,
  );

  assert.ok(error instanceof DerivedDatasetError);
  assert.equal(error.dataset, 'docs');
  assert.ok(error.cause instanceof DerivedDatasetError);
  assert.equal(error.cause.dataset, 'docs_keywords');
  assert.deepEqual(
    rowsOf(tasks.path, 'SELECT "name" FROM "tasks" ORDER BY "name"').map(
      ({ name }) => name,
    ),
    ['a'],
  );
  assert.ok(String(refreshedAt()) > String(before));
  assert.deepEqual(
    rowsOf(
      tasks.path,
      `SELECT "dataset", "state" FROM "derived_status" WHERE "dataset" IN ('task_names', 'docs_keywords') ORDER BY "dataset"`,
    ).map(({ dataset, state }) => ({ dataset, state })),
    [
      { dataset: 'docs_keywords', state: 'failed' },
      { dataset: 'task_names', state: 'current' },
    ],
  );
  assert.deepEqual(
    rowsOf(
      tasks.path,
      `SELECT "dataset" FROM "derived_status" WHERE "state" = 'skipped' AND "skipped_by" = 'docs_keywords' ORDER BY "dataset"`,
    ).map(({ dataset }) => dataset),
    [
      'docs_embeddings',
      'docs_passage_texts',
      'docs_passage_vectors',
      'docs_passages',
      'docs_status',
    ],
  );
  assert.equal(
    rowsOf(tasks.path, 'SELECT "state" FROM "docs_status"')[0]?.state,
    'failed',
  );
  assert.deepEqual(
    rowsOf(
      tasks.path,
      'SELECT "id", "text" FROM "docs_keywords" ORDER BY "id"',
    ).map((row) => ({ ...row })),
    [
      { id: 'a:0', text: 'fix git history' },
      { id: 'c:0', text: 'boom stays' },
    ],
  );
  assert.equal(model.embedded.includes('fix git branches'), false);
  integrityCheck(tasks.path);

  {
    using database = open(tasks.path);
    database.exec('DROP TABLE "pins"');
  }
  await tasks.pipeline.run();
  using search = retrieval(tasks.path, tasks.vectorizer, model);
  assert.deepEqual(
    (await search.keywords().retrieve('branches')).passages.map(
      ({ passage }) => passage.id,
    ),
    ['a:0'],
  );
  assert.deepEqual(
    rowsOf(tasks.path, 'SELECT "id" FROM "docs_keywords"').map(({ id }) => id),
    ['a:0'],
  );
});

void test.each(['docs', 'docs_passages'], (name) =>
  test(`the name of the vectorizer and the names of its members count in the check of distinct names: a view named ${name} stops the run before any pass`, async () => {
    await using scratch = await new TemporaryFiles().directory('vectorizer-');
    const tasks = tasksPipeline({
      directory: scratch.path,
      rows: () => [task('a', 'one')],
      after: (destination) => [
        new View({
          into: destination,
          name,
          description: 'A host view.',
          columns: { name: 'Name.' },
          sql: 'SELECT "name" FROM "tasks"',
        }),
      ],
    });

    await assert.rejects(tasks.pipeline.run(), {
      name: 'TypeError',
      message: 'Pipeline derived dataset names must be distinct',
    });
    // The file holds only the tables of the warehouse that the host applied.
    const applied = withWarehouse(
      new SQLiteDestination({ path: join(scratch.path, 'applied.sqlite') }),
    );
    const tables =
      "SELECT name FROM sqlite_schema WHERE type = 'table' ORDER BY name";
    assert.deepEqual(rowsOf(tasks.path, tables), rowsOf(applied.path, tables));
  }),
);

// A pipeline over the tasks with a vectorizer named docs that reads them
// through the view task_texts, whose title column is the SQL title.
function belowView({
  directory,
  rows,
  model,
  title,
}: {
  readonly directory: string;
  readonly rows: () => readonly Task[];
  readonly model: LetterModel;
  readonly title: string;
}) {
  const path = join(directory, 'tasks.sqlite');
  const source = new IterableSource({
    identity: 'tasks',
    streams: {
      tasks: {
        description: 'The tasks that the test gives.',
        jsonSchema: tasksSchema,
        primaryKey: ['name'],
        snapshot: () => rows(),
      },
    },
  });
  const destination = withWarehouse(new SQLiteDestination({ path }));
  const texts = new View({
    into: destination,
    name: 'task_texts',
    description: 'The title of each task.',
    columns: { name: 'Name of the task.', title: 'Title of the task.' },
    sql: `SELECT "name", ${title} AS "title" FROM "tasks"`,
  });
  const vectorizer = new Vectorizer({
    from: texts,
    name: 'docs',
    description: 'The tasks.',
    key: 'name',
    loading: { columns: ['title'] },
    chunking: sizes(),
    embedding: { model, dimensions: 26, clock: globalThis },
  });
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name: 'tasks',
        source,
        destination,
        steps: [
          new Copy(source.streams.tasks, destination.table('tasks'), {
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite_dedup',
          }),
        ],
      }),
    ],
    derived: [texts, vectorizer],
    admission: new SemaphoreSlim(1),
  });
  return { path, pipeline };
}

test('a vectorizer below a view that fails is skipped by it with no call to the model, and its status view says skipped, also at the first run; it is up to date after the run that recovers the view', async () => {
  await using scratch = await new TemporaryFiles().directory('vectorizer-');
  const model = new LetterModel();
  let rows = [task('a', 'fix git history')];
  const below = (title: string) =>
    belowView({ directory: scratch.path, rows: () => rows, model, title });
  const failing = below('no_such_column("title")');
  const right = below('"title"');
  const refused = { name: 'DerivedDatasetError', dataset: 'task_texts' };
  const read = () => ({
    status: rowsOf(right.path, 'SELECT "state" FROM "docs_status"')[0]?.state,
    skipped: rowsOf(
      right.path,
      `SELECT "dataset" FROM "derived_status" WHERE "state" = 'skipped' AND "skipped_by" = 'task_texts' ORDER BY "dataset"`,
    ).map(({ dataset }) => dataset),
    embedded: [...model.embedded],
  });

  await assert.rejects(failing.pipeline.run(), refused);
  const first = read();
  await right.pipeline.run();
  const made = read();
  rows = [task('a', 'fix git branches')];
  await assert.rejects(failing.pipeline.run(), refused);
  const later = read();
  await right.pipeline.run();

  const skipped = [
    'docs_chunks',
    'docs_embeddings',
    'docs_keywords',
    'docs_passage_texts',
    'docs_passage_vectors',
    'docs_passages',
  ];
  assert.deepEqual(first, { status: 'skipped', skipped, embedded: [] });
  assert.deepEqual(made, {
    status: 'current',
    skipped: [],
    embedded: ['fix git history'],
  });
  assert.deepEqual(later, {
    status: 'skipped',
    skipped,
    embedded: ['fix git history'],
  });
  assert.deepEqual(read(), {
    status: 'current',
    skipped: [],
    embedded: ['fix git history', 'fix git branches'],
  });
});

test('a view after the vectorizer that reads its passages waits while the passages wait', async () => {
  await using scratch = await new TemporaryFiles().directory('vectorizer-');
  const tasks = tasksPipeline({
    directory: scratch.path,
    rows: () => {
      throw new Error('the host cannot give its rows');
    },
    after: (destination) => [
      new View({
        into: destination,
        name: 'passage_ids',
        description: 'The id of each passage.',
        columns: { id: 'Id of the passage.' },
        sql: 'SELECT "id" FROM "docs_passages"',
      }),
    ],
  });

  await assert.rejects(tasks.pipeline.run(), PipelineError);
  assert.equal(
    rowsOf(
      tasks.path,
      `SELECT "state" FROM "derived_status" WHERE "dataset" = 'passage_ids'`,
    )[0]?.state,
    'waiting',
  );
});

test('a view after the vectorizer that reads its FTS5 index alone waits while the index waits', async () => {
  await using scratch = await new TemporaryFiles().directory('vectorizer-');
  const tasks = tasksPipeline({
    directory: scratch.path,
    rows: () => {
      throw new Error('the host cannot give its rows');
    },
    after: (destination) => [
      new View({
        into: destination,
        name: 'indexed_texts',
        description: 'The text of each indexed passage.',
        columns: { text: 'Text of the passage.' },
        sql: 'SELECT "text" FROM "docs_passages_fts"',
      }),
    ],
  });

  await assert.rejects(tasks.pipeline.run(), PipelineError);
  assert.equal(
    rowsOf(
      tasks.path,
      `SELECT "state" FROM "derived_status" WHERE "dataset" = 'indexed_texts'`,
    )[0]?.state,
    'waiting',
  );
});

test('a vector search through the contract gives the passage with its id, source, seq, offsets, text and metadata, and each member keeps its own derived status', async () => {
  await using scratch = await new TemporaryFiles().directory('vectorizer-');
  const model = new LetterModel();
  const tasks = tasksPipeline({
    directory: scratch.path,
    rows: () => [
      task('a', 'red car', 'drives fast', 'cars'),
      task('b', 'blue bike', 'rides slow', 'bikes'),
    ],
    model,
  });

  await tasks.pipeline.run();

  using search = retrieval(tasks.path, tasks.vectorizer, model);
  const {
    passages: [best],
  } = await search.embedding.retrieve('red car drives fast', {
    topK: 1,
  });
  assert.deepEqual(best?.passage, {
    id: 'a:0',
    source: 'a',
    seq: 0,
    start: 0,
    end: Array.from('red car\ndrives fast').length,
    text: 'red car\ndrives fast',
    metadata: { category: 'cars' },
  });
  assert.deepEqual(
    rowsOf(
      tasks.path,
      `SELECT "dataset", "kind", "state" FROM "derived_status" WHERE "dataset" LIKE 'docs%' ORDER BY "dataset"`,
    ).map((row) => ({ ...row })),
    [
      { dataset: 'docs_chunks', kind: 'computed', state: 'current' },
      { dataset: 'docs_embeddings', kind: 'computed', state: 'current' },
      { dataset: 'docs_keywords', kind: 'computed', state: 'current' },
      { dataset: 'docs_passage_texts', kind: 'view', state: 'current' },
      { dataset: 'docs_passage_vectors', kind: 'view', state: 'current' },
      { dataset: 'docs_passages', kind: 'view', state: 'current' },
      { dataset: 'docs_status', kind: 'view', state: 'current' },
    ],
  );
});

test('a keyword search finds the passages that hold every word, and with OR the passages that hold any word', async () => {
  await using scratch = await new TemporaryFiles().directory('vectorizer-');
  const model = new LetterModel();
  const tasks = tasksPipeline({
    directory: scratch.path,
    rows: () => [
      task('a', 'merge git branches'),
      task('b', 'rebase git history'),
      task('c', 'paint the fence'),
    ],
    model,
  });

  await tasks.pipeline.run();

  using search = retrieval(tasks.path, tasks.vectorizer, model);
  assert.deepEqual(
    (await search.keywords().retrieve('git history')).passages.map(
      ({ passage }) => passage.id,
    ),
    ['b:0'],
  );
  assert.deepEqual(
    (await search.keywords(OrMatch).retrieve('history fence')).passages
      .map(({ passage }) => passage.id)
      .toSorted(),
    ['b:0', 'c:0'],
  );
});

test('a keyword index with the tokenize porter unicode61 finds the passage that holds variants for the query variant', async () => {
  await using scratch = await new TemporaryFiles().directory('vectorizer-');
  const model = new LetterModel();
  const tasks = tasksPipeline({
    directory: scratch.path,
    rows: () => [task('a', 'merge the variants'), task('b', 'paint the fence')],
    model,
    keywords: { tokenize: 'porter unicode61' },
  });

  await tasks.pipeline.run();

  integrityCheck(tasks.path);
  using search = retrieval(tasks.path, tasks.vectorizer, model);
  assert.deepEqual(
    (await search.keywords().retrieve('variant')).passages.map(
      ({ passage }) => passage.id,
    ),
    ['a:0'],
  );
});

test('a keyword index with the tokenize unicode61 finds no passage that holds variants for the query variant', async () => {
  await using scratch = await new TemporaryFiles().directory('vectorizer-');
  const model = new LetterModel();
  const tasks = tasksPipeline({
    directory: scratch.path,
    rows: () => [task('a', 'merge the variants'), task('b', 'paint the fence')],
    model,
    keywords: { tokenize: 'unicode61' },
  });

  await tasks.pipeline.run();

  using search = retrieval(tasks.path, tasks.vectorizer, model);
  assert.deepEqual(
    (await search.keywords().retrieve('variant')).passages.map(
      ({ passage }) => passage.id,
    ),
    [],
  );
});

test('a keyword index with the tokenize trigram finds the passage that holds a part of a word', async () => {
  await using scratch = await new TemporaryFiles().directory('vectorizer-');
  const model = new LetterModel();
  const tasks = tasksPipeline({
    directory: scratch.path,
    rows: () => [task('a', 'rebase git history'), task('b', 'paint the fence')],
    model,
    keywords: { tokenize: 'trigram' },
  });

  await tasks.pipeline.run();

  integrityCheck(tasks.path);
  using search = retrieval(tasks.path, tasks.vectorizer, model);
  assert.deepEqual(
    (await search.keywords().retrieve('ebas')).passages.map(
      ({ passage }) => passage.id,
    ),
    ['a:0'],
  );
});

test('a run rejects with the error of a keyword index whose tokenizer SQLite does not have, not of the status, when derived_status cannot record it, and a warning says why it could not', async () => {
  await using scratch = await new TemporaryFiles().directory('vectorizer-');
  const tasks = tasksPipeline({
    directory: scratch.path,
    rows: () => [task('a', 'paint the fence')],
    keywords: { tokenize: 'nosuchtokenizer' },
  });
  {
    using database = open(tasks.path);
    database.exec(
      `CREATE TRIGGER refuse BEFORE INSERT ON "_elt_derived_status" WHEN NEW."state" = 'failed' BEGIN SELECT RAISE(ABORT, 'the status is refused'); END`,
    );
  }

  const refused = new Set<string | undefined>();
  const warned = (warning: Error & { code?: string; detail?: string }) => {
    if (warning.code === 'ELT_UNRECORDED_REFRESH') refused.add(warning.detail);
  };
  process.on('warning', warned);

  try {
    await assert.rejects(tasks.pipeline.run(), {
      name: DerivedDatasetError.name,
      message: /no such tokenizer: nosuchtokenizer$/,
    });
    // Node emits a warning on the tick after it.
    await setImmediate();
  } finally {
    process.off('warning', warned);
  }

  assert.deepEqual([...refused], ['the status is refused']);
});

test("a tokenize with a quote, unicode61 tokenchars '-', is one SQL text, and the index keeps a word with a hyphen whole, so the query follow finds only the passage that holds follow alone", async () => {
  await using scratch = await new TemporaryFiles().directory('vectorizer-');
  const model = new LetterModel();
  const tasks = tasksPipeline({
    directory: scratch.path,
    rows: () => [task('a', 'follow the path'), task('b', 'fix the follow-up')],
    model,
    keywords: { tokenize: "unicode61 tokenchars '-'" },
  });

  await tasks.pipeline.run();

  integrityCheck(tasks.path);
  using search = retrieval(tasks.path, tasks.vectorizer, model);
  assert.deepEqual(
    (await search.keywords().retrieve('follow')).passages.map(
      ({ passage }) => passage.id,
    ),
    ['a:0'],
  );
});

test('a changed tokenize on a file that holds the keyword index makes the index again, and a keyword search reads the new tokenizer', async () => {
  await using scratch = await new TemporaryFiles().directory('vectorizer-');
  const model = new LetterModel();
  const rows = () => [
    task('a', 'merge the variants'),
    task('b', 'paint the fence'),
  ];
  await tasksPipeline({ directory: scratch.path, rows, model }).pipeline.run();
  const tasks = tasksPipeline({
    directory: scratch.path,
    rows,
    model,
    keywords: { tokenize: 'porter unicode61' },
  });

  await tasks.pipeline.run();

  integrityCheck(tasks.path);
  assert.match(
    String(
      rowsOf(
        tasks.path,
        `SELECT "sql" FROM "sqlite_schema" WHERE "name" = 'docs_passages_fts'`,
      )[0]?.sql,
    ),
    /tokenize = 'porter unicode61'/,
  );
  using search = retrieval(tasks.path, tasks.vectorizer, model);
  assert.deepEqual(
    (await search.keywords().retrieve('variant')).passages.map(
      ({ passage }) => passage.id,
    ),
    ['a:0'],
  );
});

test('a fusion of the vector and keyword searches ranks first the passage that both rank second, above the first of each', async () => {
  await using scratch = await new TemporaryFiles().directory('vectorizer-');
  const model = new LetterModel();
  const tasks = tasksPipeline({
    directory: scratch.path,
    rows: () => [
      // The words of the query, often: the first of the keyword search.
      task('a', 'zebra zone zebra zone mmmm kkkk'),
      task('b', 'zebra zone t'),
      // The letters of the query, with none of its words: the first of the
      // vector search.
      task('c', 'bonze raze'),
      task('d', 'zebrazonett'),
    ],
    model,
  });

  await tasks.pipeline.run();

  using search = retrieval(tasks.path, tasks.vectorizer, model);
  const first = async (retriever: Retriever) =>
    (await retriever.retrieve('zebra zone')).passages[0]?.passage.id;
  assert.equal(await first(search.embedding), 'c:0');
  assert.equal(await first(search.keywords()), 'a:0');
  assert.equal(
    await first(
      new FusionRetriever({
        retrievers: {
          meaning: { retriever: search.embedding },
          keywords: { retriever: search.keywords() },
        },
      }),
    ),
    'b:0',
  );
});

test('a passage whose vector the model failed never reaches a vector search, and still reaches a keyword search', async () => {
  await using scratch = await new TemporaryFiles().directory('vectorizer-');
  const model = new LetterModel();
  model.answers.set(
    'broken text',
    Array.from({ length: 26 }, () => 0),
  );
  const tasks = tasksPipeline({
    directory: scratch.path,
    rows: () => [task('a', 'broken text'), task('b', 'brown fox')],
    model,
  });

  await tasks.pipeline.run();

  using search = retrieval(tasks.path, tasks.vectorizer, model);
  assert.deepEqual(
    (await search.embedding.retrieve('brown fox')).passages.map(
      ({ passage }) => passage.id,
    ),
    ['b:0'],
  );
  assert.deepEqual(
    (await search.keywords().retrieve('broken')).passages.map(
      ({ passage }) => passage.id,
    ),
    ['a:0'],
  );
});

test('the status view counts the passages whose vectors the model refused, each passage of a shared text too, and the next refresh with a model that answers counts none', async () => {
  await using scratch = await new TemporaryFiles().directory('vectorizer-');
  const rows = () => [
    task('a', 'red fox'),
    task('b', 'brown dog'),
    task('c', 'brown dog'),
  ];
  const refusing = new (class extends LetterModel {
    override async doEmbed(): Promise<never> {
      throw new Error('the model is down');
    }
  })();
  const status = () =>
    rowsOf(
      join(scratch.path, 'tasks.sqlite'),
      'SELECT "state", "pending_sources", "pending_vectors", "failed_sources", "failed_vectors" FROM "docs_status"',
    ).map((row) => ({ ...row }));

  await tasksPipeline({
    directory: scratch.path,
    rows,
    model: refusing,
  }).pipeline.run();

  assert.deepEqual(status(), [
    {
      state: 'current',
      pending_sources: 0,
      pending_vectors: 0,
      failed_sources: 0,
      failed_vectors: 3,
    },
  ]);

  await tasksPipeline({ directory: scratch.path, rows }).pipeline.run();

  assert.deepEqual(status(), [
    {
      state: 'current',
      pending_sources: 0,
      pending_vectors: 0,
      failed_sources: 0,
      failed_vectors: 0,
    },
  ]);
});

test('the status view counts the source rows whose passages failed, and the next refresh that cuts them counts none', async () => {
  await using scratch = await new TemporaryFiles().directory('vectorizer-');
  const rows = () => [task('a', 'red fox'), task('b', 'brown dog')];
  const refusing: Tokenizer = {
    name: cl100k.name,
    count: () => {
      throw new Error('the tokenizer refuses');
    },
  };
  const status = () =>
    rowsOf(
      join(scratch.path, 'tasks.sqlite'),
      'SELECT "state", "failed_sources", "failed_vectors", "pending_files", "failed_files" FROM "docs_status"',
    ).map((row) => ({ ...row }));

  await tasksPipeline({
    directory: scratch.path,
    rows,
    chunking: { tokenizer: refusing, maxTokens: 200, overlapTokens: 0 },
  }).pipeline.run();

  // A vectorizer that loads columns reads no file, so it counts none.
  assert.deepEqual(status(), [
    {
      state: 'current',
      failed_sources: 2,
      failed_vectors: 0,
      pending_files: 0,
      failed_files: 0,
    },
  ]);

  await tasksPipeline({ directory: scratch.path, rows }).pipeline.run();

  assert.deepEqual(status(), [
    {
      state: 'current',
      failed_sources: 0,
      failed_vectors: 0,
      pending_files: 0,
      failed_files: 0,
    },
  ]);
});

test('the context window of a passage of a source cut into many chunks gives the exact text of the source, with no gap', async () => {
  await using scratch = await new TemporaryFiles().directory('vectorizer-');
  const body = [
    'The farm loses a fifth of its fruit each summer.\r\nThe barn is too warm.',
    'A cold store keeps the fruit cold 🍎 until the trucks come.',
    'Each   truck   takes the fruit to the market in town, and needle sits here.',
  ].join('\n\n');
  const model = new LetterModel();
  const tasks = tasksPipeline({
    directory: scratch.path,
    rows: () => [task('a', 'Cold store', body)],
    model,
    chunking: sizes(12, 4),
  });

  await tasks.pipeline.run();

  using search = retrieval(tasks.path, tasks.vectorizer, model);
  const found = await search.keywords().retrieve('needle');
  const [widened] = await new ContextWindow({
    store: search.store,
    windowSize: 99,
  }).postprocess(found.passages, 'needle');
  const text = `Cold store\n${body}`;
  assert.ok(
    Number(
      rowsOf(tasks.path, 'SELECT count(*) AS "n" FROM "docs_passages"')[0]?.n,
    ) > 2,
  );
  assert.equal(widened?.passage.text, text);
  assert.equal(widened.passage.start, 0);
  assert.equal(widened.passage.end, Array.from(text).length);
});

test('with no chunking each row is one passage whose end counts code points', async () => {
  await using scratch = await new TemporaryFiles().directory('vectorizer-');
  const model = new LetterModel();
  const tasks = tasksPipeline({
    directory: scratch.path,
    rows: () => [task('a', 'apple 🍎', 'pie')],
    model,
    chunking: 'none',
  });

  await tasks.pipeline.run();

  assert.deepEqual(
    rowsOf(
      tasks.path,
      'SELECT "id", "seq", "start", "end", "text" FROM "docs_passages"',
    ).map((row) => ({ ...row })),
    [{ id: 'a:0', seq: 0, start: 0, end: 11, text: 'apple 🍎\npie' }],
  );
});

test('a key of two columns gives the JSON array of their values as the source, and the metadata of that row', async () => {
  await using scratch = await new TemporaryFiles().directory('vectorizer-');
  const path = join(scratch.path, 'pages.sqlite');
  const source = new IterableSource({
    identity: 'pages',
    streams: {
      pages: {
        description: 'Pages of sites.',
        jsonSchema: {
          type: 'object',
          description: 'A page.',
          properties: {
            site: { type: 'string', description: 'Site.' },
            id: { type: 'integer', description: 'Page id.' },
            text: { type: 'string', description: 'Text.' },
            owner: { type: 'string', description: 'Owner.' },
          },
          required: ['site', 'id', 'text', 'owner'],
        },
        primaryKey: ['site', 'id'],
        snapshot: () => [
          { site: 's1', id: 7, text: 'seven of one', owner: 'ann' },
          { site: 's2', id: 7, text: 'seven of two', owner: 'bob' },
        ],
      },
    },
  });
  const destination = withWarehouse(new SQLiteDestination({ path }));
  const target = destination.table('pages');
  const vectorizer = new Vectorizer({
    into: destination,
    from: target,
    name: 'docs',
    description: 'The pages.',
    key: ['site', 'id'],
    loading: { columns: ['text'] },
    chunking: 'none',
    embedding: { model: new LetterModel(), dimensions: 26, clock: globalThis },
    metadata: ['owner'],
  });
  await new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name: 'pages',
        source,
        destination,
        steps: [
          new Copy(source.streams.pages, target, {
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite_dedup',
          }),
        ],
      }),
    ],
    derived: [vectorizer],
    admission: new SemaphoreSlim(1),
  }).run();

  assert.deepEqual(
    rowsOf(
      path,
      'SELECT "id", "source", "owner" FROM "docs_passages" ORDER BY "id"',
    ).map((row) => ({ ...row })),
    [
      { id: '["s1",7]:0', source: '["s1",7]', owner: 'ann' },
      { id: '["s2",7]:0', source: '["s2",7]', owner: 'bob' },
    ],
  );
});

test('a key of one integer column gives its plain value as the source, and joins the row it comes from', async () => {
  await using scratch = await new TemporaryFiles().directory('vectorizer-');
  const path = join(scratch.path, 'pages.sqlite');
  const source = new IterableSource({
    identity: 'pages',
    streams: {
      pages: {
        description: 'Pages.',
        jsonSchema: {
          type: 'object',
          description: 'A page.',
          properties: {
            id: { type: 'integer', description: 'Page id.' },
            text: { type: 'string', description: 'Text.' },
            owner: { type: 'string', description: 'Owner.' },
          },
          required: ['id', 'text', 'owner'],
        },
        primaryKey: ['id'],
        snapshot: () => [
          { id: 7, text: 'page seven', owner: 'ann' },
          { id: 12, text: 'page twelve', owner: 'bob' },
        ],
      },
    },
  });
  const destination = withWarehouse(new SQLiteDestination({ path }));
  const target = destination.table('pages');
  await new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name: 'pages',
        source,
        destination,
        steps: [
          new Copy(source.streams.pages, target, {
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite_dedup',
          }),
        ],
      }),
    ],
    derived: [
      new Vectorizer({
        into: destination,
        from: target,
        name: 'docs',
        description: 'The pages.',
        key: 'id',
        loading: { columns: ['text'] },
        chunking: 'none',
        embedding: {
          model: new LetterModel(),
          dimensions: 26,
          clock: globalThis,
        },
        metadata: ['owner'],
      }),
    ],
    admission: new SemaphoreSlim(1),
  }).run();

  assert.deepEqual(
    rowsOf(
      path,
      'SELECT "id", "source", "owner" FROM "docs_passages" ORDER BY "id"',
    ).map((row) => ({ ...row })),
    [
      { id: '12:0', source: '12', owner: 'bob' },
      { id: '7:0', source: '7', owner: 'ann' },
    ],
  );
});

void test.each([false, true], (incremental) =>
  test(`a row that the host stops giving leaves the passages, the keywords, the vectors and the embeddings, and the vector of a row that shared its text stays (${incremental ? 'incremental with append_dedup' : 'full refresh with overwrite_dedup'})`, async () => {
    await using scratch = await new TemporaryFiles().directory('vectorizer-');
    let rows = [
      task('a', 'same text'),
      task('b', 'same text'),
      task('c', 'lonely text'),
    ];
    const tasks = tasksPipeline({
      directory: scratch.path,
      rows: () => rows,
      closedWorld: true,
      incremental,
    });
    await tasks.pipeline.run();

    rows = [task('b', 'same text')];
    await tasks.pipeline.run();

    assert.deepEqual(
      rowsOf(tasks.path, 'SELECT "name" FROM "tasks"').map(({ name }) => name),
      ['b'],
    );
    assert.deepEqual(
      rowsOf(tasks.path, 'SELECT "source" FROM "docs_chunks_parts"').map(
        ({ source }) => source,
      ),
      ['b'],
    );
    const relations = [
      'docs_passages',
      'docs_keywords',
      'docs_passage_vectors',
      'docs_embeddings',
    ];
    assert.deepEqual(
      Object.fromEntries(
        relations.map((relation) => [
          relation,
          rowsOf(tasks.path, `SELECT "id" FROM "${relation}"`).map(
            ({ id }) => id,
          ),
        ]),
      ),
      Object.fromEntries(relations.map((relation) => [relation, ['b:0']])),
    );
  }),
);

test('passages that share a text each have a vector under their own id, and the model embeds the text once', async () => {
  await using scratch = await new TemporaryFiles().directory('vectorizer-');
  const model = new LetterModel();
  const tasks = tasksPipeline({
    directory: scratch.path,
    rows: () => [
      task('a', 'same text'),
      task('b', 'same text'),
      task('c', 'other text'),
    ],
    model,
  });

  await tasks.pipeline.run();

  assert.deepEqual(model.embedded.toSorted(), ['other text', 'same text']);
  using search = retrieval(tasks.path, tasks.vectorizer, model);
  assert.deepEqual(
    (await search.embedding.retrieve('same text', { topK: 3 })).passages
      .map(({ passage }) => passage.id)
      .toSorted(),
    ['a:0', 'b:0', 'c:0'],
  );
  assert.deepEqual(
    (await search.embedding.retrieve('other text', { topK: 1 })).passages.map(
      ({ passage }) => passage.id,
    ),
    ['c:0'],
  );
  assert.deepEqual(
    rowsOf(
      tasks.path,
      'SELECT "id", "model" FROM "docs_passage_vectors" ORDER BY "id"',
    ).map((row) => ({ ...row })),
    ['a:0', 'b:0', 'c:0'].map((id) => ({
      id,
      model: 'test/letters (26 dimensions)',
    })),
  );
});

test('a row that a later run adds with a text the vectorizer embedded before gets its vector with no call of the model', async () => {
  await using scratch = await new TemporaryFiles().directory('vectorizer-');
  const model = new LetterModel();
  let rows = [task('a', 'same text')];
  const tasks = tasksPipeline({
    directory: scratch.path,
    rows: () => rows,
    model,
  });
  await tasks.pipeline.run();
  rows = [task('a', 'same text'), task('b', 'same text')];

  await tasks.pipeline.run();

  assert.deepEqual(model.embedded, ['same text']);
  using search = retrieval(tasks.path, tasks.vectorizer, model);
  assert.deepEqual(
    (await search.embedding.retrieve('same text', { topK: 2 })).passages
      .map(({ passage }) => passage.id)
      .toSorted(),
    ['a:0', 'b:0'],
  );
});

test('after a remake of the keyword index its FTS5 index checks and a keyword search finds the passages', async () => {
  await using scratch = await new TemporaryFiles().directory('vectorizer-');
  const model = new LetterModel();
  const tasks = tasksPipeline({
    directory: scratch.path,
    rows: () => [task('a', 'merge git branches'), task('b', 'paint the fence')],
    model,
  });
  await tasks.pipeline.run();
  {
    // A later version declares a trigger in another way, and the index is
    // empty: only a remake and its refill find the passages again.
    using database = open(tasks.path);
    database.exec(
      `DROP TRIGGER "docs_keywords_au"; CREATE TRIGGER "docs_keywords_au" AFTER UPDATE ON "docs_keywords" BEGIN SELECT 1; END; INSERT INTO "docs_passages_fts" ("docs_passages_fts") VALUES ('delete-all')`,
    );
  }

  await tasks.pipeline.run();

  integrityCheck(tasks.path);
  assert.match(
    String(
      rowsOf(
        tasks.path,
        `SELECT "sql" FROM "sqlite_schema" WHERE "name" = 'docs_keywords_au'`,
      )[0]?.sql,
    ),
    /'delete'/,
  );
  using search = retrieval(tasks.path, tasks.vectorizer, model);
  assert.deepEqual(
    (await search.keywords().retrieve('fence')).passages.map(
      ({ passage }) => passage.id,
    ),
    ['b:0'],
  );
});

test('the ledger of @zukhruf/schema-drift names only the warehouse and the checkpoint store after a run of the vectorizer', async () => {
  await using scratch = await new TemporaryFiles().directory('vectorizer-');
  const tasks = tasksPipeline({
    directory: scratch.path,
    rows: () => [task('a', 'merge git branches')],
  });

  await tasks.pipeline.run();

  assert.deepEqual(
    rowsOf(tasks.path, 'SELECT "id" FROM "docs_keywords"').map(({ id }) => id),
    ['a:0'],
  );
  assert.deepEqual(
    rowsOf(
      tasks.path,
      'SELECT DISTINCT "owner" FROM "zukhruf_schema_drift" ORDER BY "owner"',
    ).map(({ owner }) => owner),
    ['@eltjs/elt-sqlite/warehouse', '@zukhruf/checkpoint/sqlite'],
  );
});

test('another model embeds the passages again in place: while it embeds, the status shows the vectors that wait and each model finds only its own vectors', async (t) => {
  await using scratch = await new TemporaryFiles().directory('vectorizer-');
  const rows = Array.from({ length: 70 }, (_, index) =>
    task(`t${String(index).padStart(2, '0')}`, `task number ${index}`),
  );
  const before = new LetterModel('letters-1');
  await tasksPipeline({
    directory: scratch.path,
    rows: () => rows,
    model: before,
  }).pipeline.run();
  const after = new LetterModel('letters-2');
  // Embedding sends 64 texts in a call, so the second call holds the last 6
  // texts, and it hangs until the run stops.
  let calls = 0;
  const hanging = new Latch();
  after.hangs = () => {
    if (++calls !== 2) return false;
    hanging.open();
    return true;
  };
  const tasks = tasksPipeline({
    directory: scratch.path,
    rows: () => rows,
    model: after,
  });
  const controller = new AbortController();

  const running = tasks.pipeline.run({ signal: controller.signal });
  try {
    await Promise.race([
      hanging.wait(),
      running.then(() =>
        assert.fail('the run ended before the new model embedded again'),
      ),
    ]);
    const vectors = (model: string) =>
      Number(
        rowsOf(
          tasks.path,
          `SELECT count(*) AS "n" FROM "docs_passage_vectors" WHERE "model" = 'test/${model} (26 dimensions)'`,
        )[0]?.n,
      );
    await waitFor(() => assert.equal(vectors('letters-2'), 64), {
      signal: t.signal,
    });
    assert.deepEqual(
      rowsOf(
        tasks.path,
        'SELECT "state", "pending_vectors" FROM "docs_status"',
      ).map((row) => ({ ...row })),
      [{ state: 'refreshing', pending_vectors: 6 }],
    );
    {
      using search = retrieval(tasks.path, tasks.vectorizer, after);
      assert.equal(
        (await search.embedding.retrieve('task number', { topK: 70 })).passages
          .length,
        64,
      );
    }
    using search = retrieval(tasks.path, tasks.vectorizer, before);
    assert.equal(
      (await search.embedding.retrieve('task number', { topK: 70 })).passages
        .length,
      6,
    );
  } finally {
    controller.abort();
    await running.catch(() => {});
  }

  await tasksPipeline({
    directory: scratch.path,
    rows: () => rows,
    model: new LetterModel('letters-2'),
  }).pipeline.run();
  assert.deepEqual(
    rowsOf(
      tasks.path,
      'SELECT "state", "pending_vectors" FROM "docs_status"',
    ).map((row) => ({ ...row })),
    [{ state: 'current', pending_vectors: 0 }],
  );
  assert.deepEqual(
    rowsOf(
      tasks.path,
      'SELECT DISTINCT "model" FROM "docs_passage_vectors"',
    ).map(({ model }) => model),
    ['test/letters-2 (26 dimensions)'],
  );
});

// A string model id resolves through AI_SDK_DEFAULT_PROVIDER, one object for
// the whole process, so it is installed once: its embedding models are those
// that the running Act gives with embeddingModels.run.
const embeddingModels = new AsyncLocalStorage<Record<string, LetterModel>>();
globalThis.AI_SDK_DEFAULT_PROVIDER = scopedProvider();

function scopedProvider() {
  return {
    ...customProvider({}),
    embeddingModel: (modelId: string) =>
      customProvider({
        embeddingModels: embeddingModels.getStore() ?? {},
      }).embeddingModel(modelId),
  };
}

test('a string model id and the provider model write one model identity, which a search with the provider model reads', async () => {
  await using scratch = await new TemporaryFiles().directory('vectorizer-');
  const model = new LetterModel('letters');
  const tasks = tasksPipeline({
    directory: scratch.path,
    rows: () => [task('a', 'string model')],
    model: 'test/letters',
  });
  await embeddingModels.run({ 'test/letters': model }, () =>
    tasks.pipeline.run(),
  );

  assert.deepEqual(
    rowsOf(
      tasks.path,
      'SELECT DISTINCT "model" FROM "docs_passage_vectors"',
    ).map(({ model: identity }) => identity),
    ['test/letters (26 dimensions)'],
  );
  using search = retrieval(tasks.path, tasks.vectorizer, model);
  assert.deepEqual(
    (await search.embedding.retrieve('string model')).passages.map(
      ({ passage }) => passage.id,
    ),
    ['a:0'],
  );
});

void test.each(
  [
    [['rowid'], 'rowid'],
    [['ID'], 'ID'],
    [['Source'], 'Source'],
    [['seq'], 'seq'],
    [['start'], 'start'],
    [['END'], 'END'],
    [['text'], 'text'],
    [['category', 'category'], 'category'],
  ] as const,
  ([metadata, named]) =>
    test(`the vectorizer refuses a metadata column that has the name of a passage column and a metadata column listed twice: ${JSON.stringify(metadata)}`, async () => {
      await using scratch = await new TemporaryFiles().directory('vectorizer-');
      assert.throws(
        () =>
          tasksPipeline({
            directory: scratch.path,
            rows: () => [],
            metadata,
          }),
        (error: unknown) =>
          error instanceof TypeError && error.message.includes(named),
      );
    }),
);

void test.each(
  [
    ['name', 'name'],
    ['name', 'Name'],
  ] as const,
  ([first, second]) =>
    test(`the vectorizer refuses a key column listed twice: ${first} and ${second}`, async () => {
      await using scratch = await new TemporaryFiles().directory('vectorizer-');
      const destination = new SQLiteDestination({
        path: join(scratch.path, 'keys.sqlite'),
      });
      assert.throws(
        () =>
          new Vectorizer({
            into: destination,
            from: destination.table('tasks'),
            name: 'docs',
            description: 'The tasks.',
            key: [first, second],
            loading: { columns: ['title'] },
            chunking: 'none',
            embedding: {
              model: new LetterModel(),
              dimensions: 26,
              clock: globalThis,
            },
          }),
        (error: unknown) =>
          error instanceof TypeError &&
          error.message.includes(`key column ${second}`),
      );
    }),
);

void test.each(
  [
    { metadata: ['owner'] },
    { key: 'owner' },
    { columns: ['title', 'owner'] },
  ] as const,
  (declaration) =>
    test(`a run refuses a vectorizer that reads a column the stream does not declare, before it reads: ${JSON.stringify(declaration)}`, async () => {
      await using scratch = await new TemporaryFiles().directory('vectorizer-');
      let read = false;
      const tasks = tasksPipeline({
        directory: scratch.path,
        rows: () => {
          read = true;
          return [];
        },
        ...declaration,
      });

      await assert.rejects(tasks.pipeline.run(), {
        name: 'TypeError',
        message: /the column owner of tasks/,
      });
      assert.equal(read, false);
    }),
);

test('a run refuses a vectorizer whose table no copy of the pipeline loads', async () => {
  await using scratch = await new TemporaryFiles().directory('vectorizer-');
  const { vectorizer } = tasksPipeline({
    directory: scratch.path,
    rows: () => [],
  });
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [],
    derived: [vectorizer],
    admission: new SemaphoreSlim(1),
  });

  await assert.rejects(pipeline.run(), {
    name: 'TypeError',
    message: /reads tasks, which no copy of the pipeline loads/,
  });
});

test('a run whose source cannot describe the stream of a vectorizer fails the copy, not the columns of the vectorizer, which the first run that knows the stream refuses', async () => {
  await using scratch = await new TemporaryFiles().directory('vectorizer-');
  class Tasks extends IterableSource<{ tasks: typeof tasksSchema }> {
    down = true;

    override async discover(options: { readonly signal: AbortSignal }) {
      if (this.down) throw new Error('the store is not there');
      return super.discover(options);
    }
  }
  const { vectorizer, destination, target } = tasksPipeline({
    directory: scratch.path,
    rows: () => [],
    metadata: ['owner'],
  });
  const source = new Tasks({
    identity: 'tasks',
    streams: {
      tasks: {
        description: 'No task.',
        jsonSchema: tasksSchema,
        primaryKey: ['name'],
        snapshot: () => [],
      },
    },
  });
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name: 'tasks',
        source,
        destination,
        steps: [new Copy(source.streams.tasks, target)],
      }),
    ],
    derived: [vectorizer],
    admission: new SemaphoreSlim(1),
  });

  await assert.rejects(pipeline.run(), {
    name: 'PipelineError',
    message: /the store is not there/,
  });
  source.down = false;
  await assert.rejects(pipeline.run(), {
    name: 'TypeError',
    message: /the column owner of tasks/,
  });
});

// Files of a folder, each with the name the test gives it.
class Notes extends Source {
  readonly identity = 'notes';
  rows: readonly { readonly name: string; readonly file: string }[] = [];
  readonly notes = new Stream({
    name: 'notes',
    jsonSchema: {
      type: 'object',
      description: 'A note.',
      properties: { name: { type: 'string', description: 'Name.' } },
      required: ['name'],
    },
    primaryKey: ['name'],
    supportedSyncModes: ['full_refresh'],
    supportsFileTransfer: true,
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
    const gauge = new (class extends Gauge<number> {
      protected async read() {
        return 0;
      }
    })();
    return [{ gauge, streams, interval: 1000, timeout: 1000 }];
  }

  protected override async *extract(configuration: CopyConfiguration) {
    for (const { name, file } of this.rows)
      yield { stream: configuration.stream.name, data: { name }, file };
  }
}

test('two rows that share one stored file give two sources with the text of the file, keyed by the row key', async () => {
  await using scratch = await new TemporaryFiles().directory('vectorizer-');
  const folder = join(scratch.path, 'notes');
  await mkdir(folder);
  const file = join(folder, 'shared.txt');
  await writeFile(file, 'call the cooperative');
  const source = new Notes();
  source.rows = [
    { name: 'first', file },
    { name: 'second', file },
  ];
  const files = new LocalFiles({ directory: join(scratch.path, 'files') });
  const destination = withWarehouse(
    new SQLiteDestination({
      path: join(scratch.path, 'notes.sqlite'),
    }),
  );
  const notes: SQLiteTable = destination.table('notes', (c) => [
    c.text('name').primaryKey(),
    c.text('noteRef').from(source.notes.file.store(files)),
  ]);
  await new Pipeline({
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
    derived: [
      new Vectorizer({
        into: destination,
        from: notes,
        name: 'docs',
        description: 'The notes.',
        key: 'name',
        loading: {
          file: 'noteRef',
          files,
          parser: () => new TextDocumentParser(),
        },
        chunking: 'none',
        embedding: {
          model: new LetterModel(),
          dimensions: 26,
          clock: globalThis,
        },
      }),
    ],
    admission: new SemaphoreSlim(1),
  }).run();

  assert.deepEqual(
    rowsOf(
      join(scratch.path, 'notes.sqlite'),
      'SELECT "id", "source", "text" FROM "docs_passages" ORDER BY "id"',
    ).map((row) => ({ ...row })),
    [
      { id: 'first:0', source: 'first', text: 'call the cooperative' },
      { id: 'second:0', source: 'second', text: 'call the cooperative' },
    ],
  );
});

// A pipeline that copies the notes of a folder and stores each note's file,
// and a vectorizer named docs that reads the text of each file through the
// parser the test gives.
function notesPipeline({
  directory,
  rows,
  parser,
}: {
  readonly directory: string;
  readonly rows: readonly { readonly name: string; readonly file: string }[];
  readonly parser: DocumentParser;
}) {
  const source = new Notes();
  source.rows = rows;
  const files = new LocalFiles({ directory: join(directory, 'files') });
  const destination = withWarehouse(
    new SQLiteDestination({
      path: join(directory, 'notes.sqlite'),
    }),
  );
  const notes: SQLiteTable = destination.table('notes', (c) => [
    c.text('name').primaryKey(),
    c.text('noteRef').from(source.notes.file.store(files)),
  ]);
  return new Pipeline({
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
    derived: [
      new Vectorizer({
        into: destination,
        from: notes,
        name: 'docs',
        description: 'The notes.',
        key: 'name',
        loading: { file: 'noteRef', files, parser: () => parser },
        chunking: 'none',
        embedding: {
          model: new LetterModel(),
          dimensions: 26,
          clock: globalThis,
        },
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
}

test('the status view counts the files whose text the parser failed, and the next refresh with a parser that reads them counts none', async () => {
  await using scratch = await new TemporaryFiles().directory('vectorizer-');
  const folder = join(scratch.path, 'notes');
  await mkdir(folder);
  await writeFile(join(folder, 'good.txt'), 'call the cooperative');
  await writeFile(join(folder, 'bad.txt'), 'renew the lease');
  const rows = [
    { name: 'good', file: join(folder, 'good.txt') },
    { name: 'bad', file: join(folder, 'bad.txt') },
  ];
  const refusing = new (class extends TextDocumentParser {
    override async parse(path: string) {
      const text = await super.parse(path);
      if (text?.includes('lease')) throw new Error('the parser refuses');
      return text;
    }
  })();
  const status = () =>
    rowsOf(
      join(scratch.path, 'notes.sqlite'),
      'SELECT "state", "pending_files", "failed_files", "failed_sources" FROM "docs_status"',
    ).map((row) => ({ ...row }));

  await notesPipeline({
    directory: scratch.path,
    rows,
    parser: refusing,
  }).run();

  assert.deepEqual(status(), [
    { state: 'current', pending_files: 0, failed_files: 1, failed_sources: 0 },
  ]);

  await notesPipeline({
    directory: scratch.path,
    rows,
    parser: new TextDocumentParser(),
  }).run();

  assert.deepEqual(status(), [
    { state: 'current', pending_files: 0, failed_files: 0, failed_sources: 0 },
  ]);
});

test('while the parser reads a file, the status view counts it in pending_files', async (t) => {
  await using scratch = await new TemporaryFiles().directory('vectorizer-');
  const folder = join(scratch.path, 'notes');
  await mkdir(folder);
  await writeFile(join(folder, 'quick.txt'), 'call the cooperative');
  await writeFile(join(folder, 'slow.txt'), 'renew the contract');
  const rows = [
    { name: 'quick', file: join(folder, 'quick.txt') },
    { name: 'slow', file: join(folder, 'slow.txt') },
  ];
  await notesPipeline({
    directory: scratch.path,
    rows,
    parser: new TextDocumentParser(),
  }).run();
  // A new text is a new stored file, which the next refresh reads.
  await writeFile(join(folder, 'slow.txt'), 'renew the lease');
  const reading = new Latch();
  // The parser never ends on the new file, until the run stops.
  const hanging = new (class extends TextDocumentParser {
    override async parse(path: string, signal?: AbortSignal) {
      const text = await super.parse(path);
      if (!text?.includes('lease')) return text;
      reading.open();
      await new Promise<void>((resolve) =>
        signal?.addEventListener('abort', () => resolve()),
      );
      signal?.throwIfAborted();
      return text;
    }
  })();
  const controller = new AbortController();

  const running = notesPipeline({
    directory: scratch.path,
    rows,
    parser: hanging,
  }).run({ signal: controller.signal });
  try {
    await Promise.race([
      reading.wait(),
      running.then(() => assert.fail('the run ended before the parser read')),
    ]);
    await waitFor(
      () =>
        assert.deepEqual(
          rowsOf(
            join(scratch.path, 'notes.sqlite'),
            'SELECT "state", "pending_files", "failed_files" FROM "docs_status"',
          ).map((row) => ({ ...row })),
          [{ state: 'refreshing', pending_files: 1, failed_files: 0 }],
        ),
      { signal: t.signal },
    );
  } finally {
    controller.abort();
    await running.catch(() => {});
  }
});

test('a clear of the copy leaves its text in no table of the vectorizer, nor in the blocks of its keyword index, and calls no model', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-clear-');
  const model = new LetterModel();
  const { path, pipeline } = tasksPipeline({
    directory: scratch.path,
    rows: () => [task('a', 'zebrafish', 'quagmire')],
    model,
  });
  const holding = () =>
    rowsOf(path, `SELECT "name" FROM sqlite_schema WHERE "type" = 'table'`)
      .map(({ name }) => String(name))
      .filter((name) =>
        rowsOf(path, `SELECT * FROM "${name}"`).some((row) =>
          Object.values(row).some((value) =>
            /zebrafish|quagmire/.test(
              value instanceof Uint8Array
                ? Buffer.from(value).toString('latin1')
                : String(value),
            ),
          ),
        ),
      );
  await pipeline.run();
  const before = holding();
  model.embedded.length = 0;

  await pipeline.clear();

  assert.ok(before.includes('docs_passages_fts_data'), before.join());
  assert.deepEqual(
    { left: holding(), embedded: model.embedded },
    { left: [], embedded: [] },
  );
  integrityCheck(path);
});

test('the first run after the host applies a warehouse with the lineage embeds no text again, and names what each member reads', async () => {
  await using scratch = await new TemporaryFiles().directory('vectorizer-');
  const model = new LetterModel();
  const { path, pipeline } = tasksPipeline({
    directory: scratch.path,
    rows: () => [task('a', 'red car'), task('b', 'blue boat')],
    model,
  });
  const former = new SqliteDeclaration(
    warehouse.statements.filter(
      (statement) => !statement.includes('_elt_derived_lineage'),
    ),
    { name: '@eltjs/elt-sqlite/warehouse' },
  );
  await pipeline.run();
  const embedded = model.embedded.length;
  {
    using database = open(path);
    // The position that the elt before kept of the chunks.
    database.exec(
      `UPDATE zukhruf_checkpoints SET version = 2, position = json_remove(json_set(position, '$.fingerprint', (SELECT "rule" FROM "docs_chunks" LIMIT 1)), '$.reads') WHERE consumer_group = 'docs_chunks'`,
    );
    database.exec('DELETE FROM "_elt_derived_lineage"');
    former.apply(database, { rows: 'keep' });
  }
  await assert.rejects(
    pipeline.run(),
    /_elt_derived_lineage \(table\) is missing/,
  );
  {
    using database = open(path);
    warehouse.apply(database, { rows: 'keep' });
  }

  await pipeline.run();

  const { complete, datasets } = readDerivedStatus(path, {
    of: ['docs_passages', 'docs_passage_vectors'],
  });
  assert.equal(embedded, 2);
  assert.equal(model.embedded.length, embedded);
  assert.equal(complete, true);
  assert.deepEqual(
    Object.fromEntries(datasets.map(({ dataset, reads }) => [dataset, reads])),
    {
      docs_keywords: ['docs_chunks'],
      docs_chunks: ['tasks'],
      docs_embeddings: ['docs_passage_texts'],
      docs_passage_texts: ['docs_chunks'],
      docs_passage_vectors: ['docs_embeddings'],
      docs_passages: ['docs_chunks', 'docs_keywords', 'raw_tasks'],
    },
  );
});

test('another tokenizer of the keywords moves the fingerprint of the keyword index and of the passages, and not that of the vectors, and another model moves only that of the vectors', async () => {
  await using scratch = await new TemporaryFiles().directory('vectorizer-');
  const rows = () => [task('a', 'red car')];
  const directory = scratch.path;
  const fingerprints = async (
    options: Pick<
      Parameters<typeof tasksPipeline>[0],
      'keywords' | 'model'
    > = {},
  ) => {
    const { path, pipeline } = tasksPipeline({ directory, rows, ...options });
    await pipeline.run();
    return Object.fromEntries(
      readDerivedStatus(path, {
        of: ['docs_passages', 'docs_passage_vectors'],
      }).datasets.map(({ dataset, fingerprint }) => [dataset, fingerprint]),
    );
  };
  const keywords = { tokenize: 'porter unicode61' };

  const plain = await fingerprints();
  const stemmed = await fingerprints({ keywords });
  const other = await fingerprints({
    keywords,
    model: new LetterModel('other-letters'),
  });

  const names = Object.keys(plain);
  assert.deepEqual(
    names.filter((name) => plain[name] !== stemmed[name]),
    ['docs_keywords', 'docs_passages'],
  );
  assert.deepEqual(
    names.filter((name) => stemmed[name] !== other[name]),
    ['docs_embeddings', 'docs_passage_vectors'],
  );
});

void test.each(
  [
    ['cut by tokens', sizes()],
    ['of one row each', 'none'],
  ] as const,
  ([passagesAre, chunking]) =>
    test(`another key or other columns of the loaded text move the fingerprint of passages ${passagesAre} and of all that is made from them, and make each passage again`, async () => {
      await using scratch = await new TemporaryFiles().directory('vectorizer-');
      const rows = () => [
        { ...task('a', 'red car', 'blue boat'), category: 'things' },
      ];
      const directory = scratch.path;
      const passages = async (
        options: Pick<
          Parameters<typeof tasksPipeline>[0],
          'key' | 'columns' | 'chunking'
        >,
      ) => {
        const { path, pipeline } = tasksPipeline({
          directory,
          rows,
          metadata: [],
          ...options,
        });
        await pipeline.run();
        const { complete, datasets } = readDerivedStatus(path, {
          of: ['docs_passages', 'docs_passage_vectors'],
        });
        return {
          complete,
          rows: rowsOf(
            path,
            'SELECT "source", "text" FROM "docs_passages"',
          ).map(({ source, text }) => [source, text]),
          fingerprints: new Map(
            datasets.map(({ dataset, fingerprint }) => [dataset, fingerprint]),
          ),
        };
      };
      const key = 'name';
      const title = await passages({ chunking, key, columns: ['title'] });
      const changes = [
        await passages({ chunking, key, columns: ['body'] }),
        await passages({ chunking, key, columns: ['title', 'body'] }),
        await passages({ chunking, key: 'title', columns: ['title'] }),
      ];

      assert.deepEqual(
        [title, ...changes].map(({ complete, rows }) => ({ complete, rows })),
        [
          { complete: true, rows: [['a', 'red car']] },
          { complete: true, rows: [['a', 'blue boat']] },
          { complete: true, rows: [['a', 'red car\nblue boat']] },
          { complete: true, rows: [['red car', 'red car']] },
        ],
      );
      for (const dataset of title.fingerprints.keys())
        assert.equal(
          new Set(
            [title, ...changes].map(({ fingerprints }) =>
              fingerprints.get(dataset),
            ),
          ).size,
          4,
          dataset,
        );
    }),
);

test('a view over the index of a vectorizer that only an older elt refreshed has no fingerprint until that vectorizer ran', async () => {
  await using scratch = await new TemporaryFiles().directory('vectorizer-');
  const rows = () => [task('a', 'red car')];
  const { path, pipeline } = tasksPipeline({ directory: scratch.path, rows });
  await pipeline.run();
  {
    using database = open(path);
    database.exec('DELETE FROM "_elt_derived_lineage"');
  }
  const over = () =>
    new Pipeline<SQLiteTable>({
      clock: globalThis,
      history: new SQLiteSyncHistory(),
      connections: [],
      derived: [
        new View({
          into: new SQLiteDestination({ path }),
          name: 'indexed',
          description: 'The indexed texts.',
          columns: { text: 'The text.' },
          sql: 'SELECT "text" FROM "docs_passages_fts"',
        }),
      ],
      admission: new SemaphoreSlim(1),
    }).run();
  const complete = () => readDerivedStatus(path, { of: ['indexed'] }).complete;

  await over();
  const former = complete();
  await pipeline.run();
  await over();

  assert.deepEqual([former, complete()], [false, true]);
});

test('a keyword index that a run with another tokenizer takes over at any moment keeps the tokenizer, the passages and the status of the later run, and the older run rejects', async () => {
  await using scratch = await new TemporaryFiles().directory('vectorizer-');
  const rows = () => [task('a', 'red car')];
  const keywords = { tokenize: 'porter unicode61' };
  const left = (path: string) =>
    [
      `SELECT sql FROM sqlite_schema WHERE name IN ('docs_keywords', 'docs_passages_fts') ORDER BY name`,
      'SELECT * FROM docs_keywords',
      `SELECT * FROM derived_status WHERE dataset IN ('docs_keywords', 'docs_passages') ORDER BY dataset`,
    ].map((sql) => rowsOf(path, sql));
  let rejected = 0;

  for (let calls = Infinity, at = 1; at <= calls; at += 1) {
    const directory = join(scratch.path, String(at));
    await mkdir(directory);
    await tasksPipeline({ directory, rows }).pipeline.run();
    let called = 0;
    let taken: ReturnType<typeof left> | undefined;
    const { path, pipeline } = tasksPipeline({
      directory,
      rows,
      moment: async () => {
        called += 1;
        if (called !== at) return;
        await tasksPipeline({ directory, rows, keywords }).pipeline.run();
        taken = left(path);
      },
    });

    const end = await pipeline.run().then(
      () => undefined,
      (error: unknown) => error,
    );

    assert.notEqual(taken, undefined, `never reached moment ${at}`);
    if (end !== undefined) {
      rejected += 1;
      assert.ok(end instanceof DerivedDatasetError);
      let cause = end.cause;
      while (cause instanceof DerivedDatasetError) cause = cause.cause;
      assert.ok(cause instanceof TakenError, String(cause));
      assert.deepEqual(left(path), taken, `taken over at moment ${at}`);
    }
    calls = called;
  }

  assert.ok(rejected > 0);
});

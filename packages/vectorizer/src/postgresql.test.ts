// The vectorizer through a real Pipeline and a real Postgres with pgvector,
// read back through the store and the retrievers of @zukhruf/retrieval, as a
// host reads it. The embedding model is the one stand-in (LetterModel).
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdir, writeFile } from 'node:fs/promises';
import { join } from 'node:path';

import { Latch, SemaphoreSlim } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { test } from '@zukhruf/parameterized-test';
import {
  ContextWindow,
  FusionRetriever,
  type Retriever,
} from '@zukhruf/retrieval';
import {
  AllWords,
  HnswSearch,
  PgvectorEmbeddingRetriever,
  PgvectorKeywordRetriever,
  PostgresKeywordIndex,
  PostgresPassageStore,
  PostgresPassageVectors,
} from '@zukhruf/retrieval/postgres';
import type { PostgresParameter } from '@zukhruf/sql/postgres';
import { PostgresJsQueryable } from '@zukhruf/sql/postgres-js';
import { waitFor } from '@zukhruf/testing/async';
import { Postgres } from '@zukhruf/testing/postgres';
import { countTokens } from 'gpt-tokenizer/encoding/cl100k_base';
import postgres from 'postgres';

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
  type SnapshotStreamDeclaration,
  Source,
  Stream,
  type StreamSchema,
  TakenError,
  TextDocumentParser,
  type Upstream,
} from '@eltjs/elt';
import {
  type Hnsw,
  PostgresDestination,
  PostgresSyncHistory,
  View,
  warehouse as declaration,
  postgresSession,
  readDerivedStatus,
} from '@eltjs/elt-postgresql';

import { type ChunkingOptions, Vectorizer } from './postgresql.ts';
import { LetterModel } from './testing/letter-model.ts';

// The server of every test: the default image of the fixture has no pgvector.
// Each database is a clone of a template where the warehouse declaration of
// elt-postgresql is applied, as a host applies it before a pass.
const databases = new Postgres({
  environment: process.env,
  image: 'pgvector/pgvector:pg18',
}).template({
  key: declaration.statements.join(';\n'),
  build: async ({ connectionString }) => {
    await using sql = postgres(connectionString, {
      max: 1,
      onnotice: () => {},
    });
    await declaration.apply(postgresSession(sql), { rows: 'replace' });
  },
});

type Task = {
  readonly name: string;
  readonly title: string;
  readonly body: string;
  readonly category: string;
};

const task = (name: string, title: string, body = '', category = 'easy') => ({
  name,
  title,
  body,
  category,
});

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

// A pipeline that copies the rows that the host holds into one Postgres
// database, and a vectorizer, named docs unless the test names it, over them,
// one passage for each row.
function rowsPipeline<Schema extends StreamSchema>({
  url,
  name = 'docs',
  stream,
  key,
  columns,
  metadata,
  model = new LetterModel(),
  incremental = false,
  keywords,
  indexing,
  chunking = 'none',
  before = [],
  from,
  moment = async () => {},
}: {
  readonly url: string;
  readonly name?: string;
  readonly stream: SnapshotStreamDeclaration<Schema>;
  readonly key: string | readonly [string, string, ...string[]];
  readonly columns: readonly [string, ...string[]];
  readonly metadata: readonly string[];
  readonly model?: LetterModel;
  // An incremental copy with append_dedup, in place of a full refresh with
  // overwrite_dedup.
  readonly incremental?: boolean;
  readonly keywords?: { readonly configuration?: string };
  readonly indexing?: { readonly vectors: Hnsw | 'none' };
  readonly chunking?: ChunkingOptions;
  // The views that the list has before the vectorizer.
  readonly before?: readonly View[];
  // Where the vectorizer reads the rows, when not from the copy.
  readonly from?: View;
  // Called after each read and each change of the lineage: before and after a
  // member refreshes.
  readonly moment?: () => Promise<void>;
}) {
  const source = new IterableSource({
    identity: 'rows',
    streams: { rows: stream },
  });
  class Watched extends PostgresDestination {
    override lineage() {
      return new Proxy(super.lineage(), {
        get: (store, member) =>
          member === 'open'
            ? async (signal: AbortSignal | undefined) => {
                const open = await store.open(signal);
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
  const destination = new Watched({ url });
  const target = destination.table('rows');
  const vectorizer = new Vectorizer({
    ...(from === undefined ? { into: destination, from: target } : { from }),
    name,
    description: 'The rows.',
    key,
    loading: { columns },
    chunking,
    embedding: { model, dimensions: 26, clock: globalThis },
    metadata,
    ...(keywords === undefined ? {} : { keywords }),
    ...(indexing === undefined ? {} : { indexing }),
  });
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url }),
    connections: [
      new Connection({
        name: 'rows',
        source,
        destination,
        steps: [
          new Copy(
            source.streams.rows,
            target,
            incremental
              ? {
                  id: 'rows',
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
    derived: [...before, vectorizer],
    admission: new SemaphoreSlim(1),
  });
  return { pipeline, vectorizer };
}

// The tasks that the host holds, keyed by name, with their category as
// metadata.
function tasksPipeline({
  url,
  rows,
  closedWorld = false,
  ...options
}: {
  readonly url: string;
  readonly name?: string;
  readonly rows: () => readonly Task[];
  readonly closedWorld?: boolean;
  readonly model?: LetterModel;
  readonly incremental?: boolean;
  readonly keywords?: { readonly configuration?: string };
  readonly indexing?: { readonly vectors: Hnsw | 'none' };
  readonly chunking?: ChunkingOptions;
  readonly before?: readonly View[];
  readonly from?: View;
  readonly moment?: () => Promise<void>;
}) {
  return rowsPipeline({
    url,
    stream: {
      description: 'The tasks that the test gives.',
      jsonSchema: tasksSchema,
      primaryKey: ['name'],
      ...(closedWorld ? { deletions: 'closed-world' as const } : {}),
      snapshot: () => rows(),
    },
    key: 'name',
    columns: ['title', 'body'],
    metadata: ['category'],
    ...options,
  });
}

// The retrievers of @zukhruf/retrieval over the contract, on a session of
// its own whose run-time parameters are settings.
function retrieval(
  url: string,
  vectorizer: Vectorizer,
  model: LetterModel,
  settings: Readonly<Record<string, string>> = {},
) {
  const sql = postgres(url, {
    max: 1,
    onnotice: () => {},
    connection: settings,
  });
  const queryable = new PostgresJsQueryable(sql);
  let last:
    { text: string; parameters: readonly PostgresParameter[] } | undefined;
  const { contract } = vectorizer;
  const store = new PostgresPassageStore({
    // Keeps the last statement that a retriever sent, which plan explains.
    queryable: {
      query: (text, parameters, options) => {
        last = { text, parameters };
        return queryable.query(text, parameters, options);
      },
    },
    schema: contract.schema,
    passages: contract.passages,
    metadata: (columns) => columns,
  });
  return {
    store,
    // The plan of the last statement that a retriever sent, on its session.
    plan: async () => {
      if (last === undefined) assert.fail('no retriever sent a statement');
      return (
        await queryable.query(
          `EXPLAIN (COSTS OFF) ${last.text}`,
          last.parameters,
        )
      ).map((row) => String(row['QUERY PLAN']));
    },
    // The search that the HNSW index of the vectors serves, as the tests
    // read the order of the index and its iterative scan.
    embedding: new PgvectorEmbeddingRetriever({
      search: new HnswSearch(
        new PostgresPassageVectors({ store, table: contract.vectors }),
      ),
      model,
    }),
    keywords: (
      options: {
        readonly configuration?: string;
      } = {},
    ) =>
      new PgvectorKeywordRetriever({
        // The passages that hold every word of the query.
        matching: new AllWords(
          new PostgresKeywordIndex({
            store,
            ...contract.index,
            ...(options.configuration === undefined
              ? {}
              : { configuration: options.configuration }),
          }),
        ),
      }),
    [Symbol.asyncDispose]: () => sql.end(),
  };
}

async function rowsOf(url: string, query: string) {
  await using sql = postgres(url, { max: 1, onnotice: () => {} });
  return [...(await sql.unsafe<Record<string, unknown>[]>(query))];
}

const ids = ({
  passages,
}: {
  readonly passages: readonly { readonly passage: { readonly id: string } }[];
}) => passages.map(({ passage }) => passage.id);

test('a vector search through the contract gives the passage with its id, source, seq, offsets, text and metadata, and not its keywords, and each member keeps its own derived status', async () => {
  await using database = await databases.database();
  const url = database.connectionString;
  const model = new LetterModel();
  const tasks = tasksPipeline({
    url,
    rows: () => [
      task('a', 'red car', 'drives fast', 'cars'),
      task('b', 'blue bike', 'rides slow', 'bikes'),
    ],
    model,
  });

  await tasks.pipeline.run();

  await using search = retrieval(url, tasks.vectorizer, model);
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
    (
      await rowsOf(
        url,
        `SELECT "dataset", "kind", "state" FROM _warehouse.derived_status WHERE "dataset" LIKE '%docs%' ORDER BY "dataset" COLLATE "C"`,
      )
    ).map((row) => Object.assign({}, row)),
    [
      {
        dataset: '_warehouse.raw_docs_keywords',
        kind: 'computed',
        state: 'current',
      },
      { dataset: 'marts.docs_chunks', kind: 'computed', state: 'current' },
      {
        dataset: 'marts.docs_embeddings',
        kind: 'computed',
        state: 'current',
      },
      { dataset: 'marts.docs_passage_texts', kind: 'view', state: 'current' },
      { dataset: 'marts.docs_passage_vectors', kind: 'view', state: 'current' },
      { dataset: 'marts.docs_passages', kind: 'view', state: 'current' },
      { dataset: 'marts.docs_status', kind: 'view', state: 'current' },
    ],
  );
  assert.deepEqual(
    (
      await rowsOf(
        url,
        'SELECT "state", "as_of" IS NOT NULL AS "as_of", "pending_sources"::int AS "pending_sources", "pending_vectors"::int AS "pending_vectors" FROM marts.docs_status',
      )
    ).map((row) => Object.assign({}, row)),
    [{ state: 'current', as_of: true, pending_sources: 0, pending_vectors: 0 }],
  );
});

test('once a vectorizer was made, each of its members tells what it reads, and a view over its passages that is listed before it refreshes after it', async () => {
  await using database = await databases.database();
  const url = database.connectionString;
  const rows = () => [task('one', 'alpha')];
  await tasksPipeline({ url, rows }).pipeline.run();
  const over = new View({
    into: new PostgresDestination({ url }),
    name: 'passage_count',
    description: 'How many passages there are.',
    columns: { n: 'Number of passages.' },
    sql: 'SELECT count(*)::int AS n FROM docs_passages',
  });
  const { pipeline, vectorizer } = tasksPipeline({
    url,
    rows,
    before: [over],
  });
  const among = [over, ...vectorizer.members];

  await pipeline.run();

  const reads = await Promise.all(
    vectorizer.members.map((member) => member.reads({ among })),
  );
  assert.deepEqual([...new Set(reads.map(({ kind }) => kind))], ['known']);
  assert.deepEqual(await over.reads({ among }), {
    kind: 'known',
    names: ['marts.docs_passages'],
    datasets: vectorizer.members.filter(({ name }) => name === 'docs_passages'),
  });
  const refreshed = await rowsOf(
    url,
    'SELECT dataset FROM marts.derived_status ORDER BY refreshed_at DESC LIMIT 1',
  );
  assert.deepEqual(
    refreshed.map((row) => Object.assign({}, row)),
    [{ dataset: 'marts.passage_count' }],
  );
});

test('a keyword search finds the passages that hold every word', async () => {
  await using database = await databases.database();
  const url = database.connectionString;
  const model = new LetterModel();
  const tasks = tasksPipeline({
    url,
    rows: () => [
      task('a', 'merge git branches'),
      task('b', 'rebase git history'),
      task('c', 'paint the fence'),
    ],
    model,
  });

  await tasks.pipeline.run();

  await using search = retrieval(url, tasks.vectorizer, model);
  assert.deepEqual(ids(await search.keywords().retrieve('git history')), [
    'b:0',
  ]);
  assert.deepEqual(
    (
      await rowsOf(
        url,
        `SELECT pg_get_indexdef(i.indexrelid) AS "definition" FROM pg_index i WHERE i.indrelid = '_warehouse.raw_docs_keywords'::regclass AND NOT i.indisprimary AND NOT i.indisunique`,
      )
    ).map(({ definition }) =>
      String(definition).replace(/^CREATE INDEX \S+ /, 'CREATE INDEX <name> '),
    ),
    [
      'CREATE INDEX <name> ON _warehouse.raw_docs_keywords USING gin (keywords)',
    ],
  );
});

test('a fusion of the vector and keyword searches ranks first the passage that both rank second, above the first of each', async () => {
  await using database = await databases.database();
  const url = database.connectionString;
  const model = new LetterModel();
  const tasks = tasksPipeline({
    url,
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

  await using search = retrieval(url, tasks.vectorizer, model);
  const ranked = async (retriever: Retriever) =>
    ids(await retriever.retrieve('zebra zone')).slice(0, 2);
  const first = async (retriever: Retriever) => (await ranked(retriever))[0];
  assert.deepEqual(await ranked(search.embedding), ['c:0', 'b:0']);
  assert.deepEqual(await ranked(search.keywords()), ['a:0', 'b:0']);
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

test('while another model embeds the passages again, a search with the model of the few vectors made again gives its topK through the HNSW index of the vectors', async (t) => {
  await using database = await databases.database();
  const url = database.connectionString;
  const rows = Array.from({ length: 1000 }, (_, index) =>
    task(`t${String(index).padStart(4, '0')}`, `task ${index}`),
  );
  // Each vector is a direction of its own, from a seeded generator, so the
  // graph of HNSW links the vectors of both models. 64 of 1000 vectors are
  // of the new model, so of the 40 nearest that HNSW gives first
  // (hnsw.ef_search) about 3 are of it, and its filter on the model drops the
  // rest.
  let seed = 7;
  const random = () => {
    seed = (seed * 1_103_515_245 + 12_345) % 2 ** 31;
    return seed / 2 ** 31 - 0.5;
  };
  const direction = () => Array.from({ length: 26 }, random);
  const before = new LetterModel('letters-1');
  const after = new LetterModel('letters-2');
  for (const { title } of rows) {
    before.answers.set(title, direction());
    after.answers.set(title, direction());
  }
  after.answers.set('the query', direction());
  await tasksPipeline({ url, rows: () => rows, model: before }).pipeline.run();
  // Embedding sends 64 texts in a call, so the new model makes the vectors
  // of its first call, and each call of the run after it hangs until the run
  // stops. The search embeds its query with no wait.
  let calls = 0;
  const hanging = new Latch();
  after.hangs = (values) => {
    if (values.includes('the query') || ++calls < 2) return false;
    hanging.open();
    return true;
  };
  const tasks = tasksPipeline({ url, rows: () => rows, model: after });
  const controller = new AbortController();

  const running = tasks.pipeline.run({ signal: controller.signal });
  try {
    await Promise.race([
      hanging.wait(),
      running.then(() =>
        assert.fail('the run ended before the new model embedded again'),
      ),
    ]);
    const vectors = async (identity: string) =>
      Number(
        (
          await rowsOf(
            url,
            `SELECT count(*) AS "n" FROM marts.docs_passage_vectors WHERE "model" = 'test/${identity} (26 dimensions)'`,
          )
        )[0]?.n,
      );
    await waitFor(async () => assert.equal(await vectors('letters-2'), 64), {
      signal: t.signal,
    });
    assert.deepEqual(
      (
        await rowsOf(
          url,
          'SELECT "state", "pending_vectors"::int AS "pending_vectors" FROM marts.docs_status',
        )
      ).map((row) => Object.assign({}, row)),
      [{ state: 'refreshing', pending_vectors: 936 }],
    );
    // A planner that knows how few vectors the new model has reads them in
    // full and sorts them. The reader session forbids the full read and the
    // sort, as on a table whose statistics say that the model passes most
    // rows, so the search goes through HNSW, which the plan shows.
    await using search = retrieval(url, tasks.vectorizer, after, {
      enable_seqscan: 'off',
      enable_sort: 'off',
    });

    const found = await search.embedding.retrieve('the query', { topK: 10 });

    assert.deepEqual(
      {
        found: found.passages.length,
        hnsw: (await search.plan()).some((line) =>
          /Index Scan using ix_elt_[0-9a-f]{16} on raw_docs_embeddings/.test(
            line,
          ),
        ),
      },
      { found: 10, hnsw: true },
    );
  } finally {
    controller.abort();
    await running.catch(() => {});
  }
});

test('a vector search through the vectors view reads the computed embeddings in the order of their HNSW index', async () => {
  await using database = await databases.database();
  const url = database.connectionString;
  const model = new LetterModel();
  const tasks = tasksPipeline({
    url,
    rows: () => [
      task('a', 'red fox'),
      task('b', 'brown dog'),
      task('c', 'broken text'),
    ],
    model,
  });
  model.answers.set(
    'broken text',
    Array.from({ length: 26 }, () => 0),
  );
  await tasks.pipeline.run();
  // On three rows the planner reads every vector and sorts them. The reader
  // session forbids the full read and the sort, as on a table of many rows,
  // so the plan shows whether the view lets the search use the index.
  await using search = retrieval(url, tasks.vectorizer, model, {
    enable_seqscan: 'off',
    enable_sort: 'off',
  });

  const found = await search.embedding.retrieve('red fox', { topK: 3 });

  const plan = await search.plan();
  assert.deepEqual(
    {
      ids: ids(found),
      hnsw: plan.some((line) =>
        /Index Scan using ix_elt_[0-9a-f]{16} on raw_docs_embeddings/.test(
          line,
        ),
      ),
      status: plan.some((line) =>
        /Filter: .*status = 'computed'::text/.test(line),
      ),
    },
    { ids: ['a:0', 'b:0'], hnsw: true, status: true },
  );
});

test('the vectors have an HNSW index with vector_cosine_ops when the vectorizer declares no indexing', async () => {
  await using database = await databases.database();
  const url = database.connectionString;
  const tasks = tasksPipeline({ url, rows: () => [task('a', 'near search')] });

  await tasks.pipeline.run();

  assert.deepEqual(
    (
      await rowsOf(
        url,
        `SELECT pg_get_indexdef(i.indexrelid) AS "definition" FROM pg_index i WHERE i.indrelid = '_warehouse.raw_docs_embeddings'::regclass AND NOT i.indisprimary`,
      )
    ).map(({ definition }) =>
      String(definition).replace(/ix_elt_[0-9a-f]{16}/, 'ix_elt_<hash>'),
    ),
    [
      'CREATE INDEX ix_elt_<hash> ON _warehouse.raw_docs_embeddings USING hnsw (vector vector_cosine_ops)',
    ],
  );
});

test('the keywords of a vectorizer with the longest name its views allow have a GIN index whose name fits in the 63 bytes of a Postgres name', async () => {
  await using database = await databases.database();
  const url = database.connectionString;
  // 47 bytes, the most that the view <name>_passage_vectors leaves: the
  // table raw_<name>_keywords is 60 bytes, so <table>_gin would be 64.
  const name = 'the_tickets_of_the_support_desk_in_any_language';
  const tasks = tasksPipeline({
    url,
    name,
    rows: () => [task('a', 'near search')],
  });

  await tasks.pipeline.run();

  assert.deepEqual(
    (
      await rowsOf(
        url,
        `SELECT octet_length(c.relname) AS "bytes" FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid JOIN pg_am a ON a.oid = c.relam WHERE i.indrelid = '_warehouse.raw_${name}_keywords'::regclass AND a.amname = 'gin'`,
      )
    ).map(({ bytes }) => Number(bytes) <= 63),
    [true],
  );
});

test('with indexing none the vectors have no vector index', async () => {
  await using database = await databases.database();
  const url = database.connectionString;
  const tasks = tasksPipeline({
    url,
    rows: () => [task('a', 'exact search')],
    indexing: { vectors: 'none' },
  });

  await tasks.pipeline.run();

  assert.deepEqual(
    await rowsOf(
      url,
      `SELECT 1 FROM pg_index i WHERE i.indrelid = '_warehouse.raw_docs_embeddings'::regclass AND NOT i.indisprimary`,
    ),
    [],
  );
});

void test.each([false, true], (incremental) =>
  test(`a row that the host stops giving leaves the passages, the keywords, the vectors and the embeddings, and the vector of a row that shared its text stays (${incremental ? 'incremental with append_dedup' : 'full refresh with overwrite_dedup'})`, async () => {
    await using database = await databases.database();
    const url = database.connectionString;
    let rows = [
      task('a', 'same text'),
      task('b', 'same text'),
      task('c', 'lonely text'),
    ];
    const tasks = tasksPipeline({
      url,
      rows: () => rows,
      closedWorld: true,
      incremental,
    });
    await tasks.pipeline.run();

    rows = [task('b', 'same text')];
    await tasks.pipeline.run();

    const column = async (query: string) =>
      (await rowsOf(url, query)).map((row) => Object.values(row)[0]);
    assert.deepEqual(await column('SELECT "name" FROM marts.rows'), ['b']);
    assert.deepEqual(
      await column('SELECT "source" FROM marts.docs_chunks_parts'),
      ['b'],
    );
    const relations = [
      'marts.docs_passages',
      '_warehouse.raw_docs_keywords',
      'marts.docs_passage_vectors',
      'marts.docs_embeddings',
    ];
    assert.deepEqual(
      Object.fromEntries(
        await Promise.all(
          relations.map(async (relation) => [
            relation,
            await column(`SELECT "id" FROM ${relation}`),
          ]),
        ),
      ),
      Object.fromEntries(relations.map((relation) => [relation, ['b:0']])),
    );
  }),
);

test('passages that share a text each have a vector under their own id, and the model embeds the text once', async () => {
  await using database = await databases.database();
  const url = database.connectionString;
  const model = new LetterModel();
  const tasks = tasksPipeline({
    url,
    rows: () => [
      task('a', 'same text'),
      task('b', 'same text'),
      task('c', 'other text'),
    ],
    model,
  });

  await tasks.pipeline.run();

  assert.deepEqual(model.embedded.toSorted(), ['other text', 'same text']);
  await using search = retrieval(url, tasks.vectorizer, model);
  assert.deepEqual(
    ids(await search.embedding.retrieve('same text', { topK: 3 })).toSorted(),
    ['a:0', 'b:0', 'c:0'],
  );
  assert.deepEqual(
    ids(await search.embedding.retrieve('other text', { topK: 1 })),
    ['c:0'],
  );
  assert.deepEqual(
    (
      await rowsOf(
        url,
        'SELECT "id", "model" FROM marts.docs_passage_vectors ORDER BY "id"',
      )
    ).map((row) => Object.assign({}, row)),
    ['a:0', 'b:0', 'c:0'].map((id) => ({
      id,
      model: 'test/letters (26 dimensions)',
    })),
  );
});

test('a row that a later run adds with a text the vectorizer embedded before gets its vector with no call of the model', async () => {
  await using database = await databases.database();
  const url = database.connectionString;
  const model = new LetterModel();
  let rows = [task('a', 'same text')];
  const tasks = tasksPipeline({ url, rows: () => rows, model });
  await tasks.pipeline.run();
  rows = [task('a', 'same text'), task('b', 'same text')];

  await tasks.pipeline.run();

  assert.deepEqual(model.embedded, ['same text']);
  await using search = retrieval(url, tasks.vectorizer, model);
  assert.deepEqual(
    ids(await search.embedding.retrieve('same text', { topK: 2 })).toSorted(),
    ['a:0', 'b:0'],
  );
});

test('a key of one integer column gives its plain value as the source, and joins the row it comes from', async () => {
  await using database = await databases.database();
  const url = database.connectionString;
  const pages = rowsPipeline({
    url,
    stream: {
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
    key: 'id',
    columns: ['text'],
    metadata: ['owner'],
  });

  await pages.pipeline.run();

  assert.deepEqual(
    (
      await rowsOf(
        url,
        'SELECT "id", "source", "owner" FROM marts.docs_passages ORDER BY "id"',
      )
    ).map((row) => Object.assign({}, row)),
    [
      { id: '12:0', source: '12', owner: 'bob' },
      { id: '7:0', source: '7', owner: 'ann' },
    ],
  );
});

test('a key of two columns gives the JSON array of their values as the source, and the metadata of that row', async () => {
  await using database = await databases.database();
  const url = database.connectionString;
  const pages = rowsPipeline({
    url,
    stream: {
      description: 'Pages of sites.',
      jsonSchema: {
        type: 'object',
        description: 'A page of a site.',
        properties: {
          site: { type: 'string', description: 'Site.' },
          id: { type: 'integer', description: 'Page id in the site.' },
          text: { type: 'string', description: 'Text.' },
          owner: { type: 'string', description: 'Owner.' },
        },
        required: ['site', 'id', 'text', 'owner'],
      },
      primaryKey: ['site', 'id'],
      snapshot: () => [
        { site: 's1', id: 7, text: 'first site', owner: 'ann' },
        { site: 's2', id: 7, text: 'second site', owner: 'bob' },
      ],
    },
    key: ['site', 'id'],
    columns: ['text'],
    metadata: ['owner'],
  });

  await pages.pipeline.run();

  // The driver reads a bigint as text, so the id is a string in the array.
  assert.deepEqual(
    (
      await rowsOf(
        url,
        'SELECT "id", "source", "owner" FROM marts.docs_passages ORDER BY "id"',
      )
    ).map((row) => Object.assign({}, row)),
    [
      { id: '["s1","7"]:0', source: '["s1","7"]', owner: 'ann' },
      { id: '["s2","7"]:0', source: '["s2","7"]', owner: 'bob' },
    ],
  );
});

test('another text search configuration makes the keywords again in it, so a search in it finds a word that the one before dropped', async () => {
  await using database = await databases.database();
  const url = database.connectionString;
  const model = new LetterModel();
  const rows = () => [task('a', 'to be or not to be')];
  // No configuration: the keywords are in english.
  const english = tasksPipeline({ url, rows, model });
  await english.pipeline.run();
  const dropped = async () => {
    await using search = retrieval(url, english.vectorizer, model);
    return ids(
      await search.keywords({ configuration: 'simple' }).retrieve('be'),
    );
  };
  const before = await dropped();

  const simple = tasksPipeline({
    url,
    rows,
    model,
    keywords: { configuration: 'simple' },
  });
  await simple.pipeline.run();

  await using search = retrieval(url, simple.vectorizer, model);
  assert.deepEqual(
    {
      before,
      after: ids(await search.keywords().retrieve('be')),
      configurations: [english, simple].map(
        ({ vectorizer }) => vectorizer.contract.index.configuration,
      ),
    },
    { before: [], after: ['a:0'], configurations: ['english', 'simple'] },
  );
});

test('a passage whose vector the model failed never reaches a vector search, and still reaches a keyword search', async () => {
  await using database = await databases.database();
  const url = database.connectionString;
  const model = new LetterModel();
  model.answers.set(
    'broken text',
    Array.from({ length: 26 }, () => 0),
  );
  const tasks = tasksPipeline({
    url,
    rows: () => [task('a', 'broken text'), task('b', 'brown fox')],
    model,
  });

  await tasks.pipeline.run();

  await using search = retrieval(url, tasks.vectorizer, model);
  assert.deepEqual(ids(await search.embedding.retrieve('brown fox')), ['b:0']);
  assert.deepEqual(ids(await search.keywords().retrieve('broken')), ['a:0']);
});

test('the status view counts the passages whose vectors the model refused, each passage of a shared text too, and the next refresh with a model that answers counts none', async () => {
  await using database = await databases.database();
  const url = database.connectionString;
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
      url,
      'SELECT "state", "pending_vectors"::int AS "pending_vectors", "failed_sources"::int AS "failed_sources", "failed_vectors"::int AS "failed_vectors" FROM marts.docs_status',
    );

  await tasksPipeline({ url, rows, model: refusing }).pipeline.run();

  assert.deepEqual(await status(), [
    {
      state: 'current',
      pending_vectors: 0,
      failed_sources: 0,
      failed_vectors: 3,
    },
  ]);

  await tasksPipeline({ url, rows }).pipeline.run();

  assert.deepEqual(await status(), [
    {
      state: 'current',
      pending_vectors: 0,
      failed_sources: 0,
      failed_vectors: 0,
    },
  ]);
});

test('the status view counts the source rows whose passages failed', async () => {
  await using database = await databases.database();
  const url = database.connectionString;
  const tasks = tasksPipeline({
    url,
    rows: () => [task('a', 'red fox'), task('b', 'brown dog')],
    chunking: {
      tokenizer: {
        name: 'cl100k_base',
        count: () => {
          throw new Error('the tokenizer refuses');
        },
      },
      maxTokens: 200,
      overlapTokens: 0,
    },
  });

  await tasks.pipeline.run();

  assert.deepEqual(
    await rowsOf(
      url,
      'SELECT "state", "failed_sources"::int AS "failed_sources", "failed_vectors"::int AS "failed_vectors", "pending_files", "failed_files" FROM marts.docs_status',
    ),
    // A vectorizer that loads columns reads no file, so it counts none,
    // bigint as the other counts, which postgres.js reads as text.
    [
      {
        state: 'current',
        failed_sources: 2,
        failed_vectors: 0,
        pending_files: '0',
        failed_files: '0',
      },
    ],
  );
});

test('with no chunking each row is one passage whose end counts code points', async () => {
  await using database = await databases.database();
  const url = database.connectionString;
  const tasks = tasksPipeline({
    url,
    rows: () => [task('a', 'apple 🍎', 'pie')],
  });

  await tasks.pipeline.run();

  assert.deepEqual(
    (
      await rowsOf(
        url,
        'SELECT "id", "seq", "start"::int AS "start", "end"::int AS "end", "text" FROM marts.docs_passages',
      )
    ).map((row) => Object.assign({}, row)),
    [{ id: 'a:0', seq: 0, start: 0, end: 11, text: 'apple 🍎\npie' }],
  );
});

test('the context window of a passage of a source cut into many chunks gives the exact text of the source, with no gap', async () => {
  await using database = await databases.database();
  const url = database.connectionString;
  const body = [
    'The farm loses a fifth of its fruit each summer.\r\nThe barn is too warm.',
    'A cold store keeps the fruit cold 🍎 until the trucks come.',
    'Each   truck   takes the fruit to the market in town, and needle sits here.',
  ].join('\n\n');
  const model = new LetterModel();
  const tasks = tasksPipeline({
    url,
    rows: () => [task('a', 'Cold store', body)],
    model,
    chunking: {
      tokenizer: { name: 'cl100k_base', count: countTokens },
      maxTokens: 12,
      overlapTokens: 4,
    },
  });

  await tasks.pipeline.run();

  await using search = retrieval(url, tasks.vectorizer, model);
  const found = await search.keywords().retrieve('needle');
  const [widened] = await new ContextWindow({
    store: search.store,
    windowSize: 99,
  }).postprocess(found.passages, 'needle');
  const text = `Cold store\n${body}`;
  assert.notStrictEqual(ids(found)[0], 'a:0', ids(found).join());
  assert.deepEqual(
    {
      text: widened?.passage.text,
      start: widened?.passage.start,
      end: widened?.passage.end,
    },
    { text, start: 0, end: Array.from(text).length },
  );
});

test('a reader that may only read marts searches the passages by meaning and by words', async () => {
  await using database = await databases.database();
  const url = database.connectionString;
  const model = new LetterModel();
  const tasks = tasksPipeline({
    url,
    rows: () => [task('a', 'red car'), task('b', 'blue bike')],
    model,
  });
  await tasks.pipeline.run();
  // A role is of the whole server, which the databases of the tests share.
  const role = `reader_${randomUUID().replaceAll('-', '')}`;
  await rowsOf(
    url,
    `CREATE ROLE "${role}" LOGIN PASSWORD 'reader'; GRANT USAGE ON SCHEMA marts TO "${role}"; GRANT SELECT ON ALL TABLES IN SCHEMA marts TO "${role}"`,
  );
  try {
    const reader = new URL(url);
    reader.username = role;
    reader.password = 'reader';

    await using search = retrieval(reader.href, tasks.vectorizer, model);

    assert.deepEqual(
      {
        meaning: ids(await search.embedding.retrieve('red car', { topK: 1 })),
        words: ids(await search.keywords().retrieve('bike')),
        warehouse: await rowsOf(
          reader.href,
          'SELECT 1 FROM _warehouse.raw_docs_keywords',
        ).then(
          () => 'read',
          (error: unknown) =>
            error instanceof postgres.PostgresError ? error.code : error,
        ),
      },
      { meaning: ['a:0'], words: ['b:0'], warehouse: '42501' },
    );
  } finally {
    await rowsOf(url, `DROP OWNED BY "${role}"; DROP ROLE "${role}"`);
  }
});

test('the vectorizer refuses a metadata column named keywords, the tsvector column of the passages', () => {
  const destination = new PostgresDestination({
    url: 'postgres://localhost/none',
  });
  assert.throws(
    () =>
      new Vectorizer({
        into: destination,
        from: destination.table('rows'),
        name: 'docs',
        description: 'The rows.',
        key: 'name',
        loading: { columns: ['title'] },
        chunking: 'none',
        embedding: {
          model: new LetterModel(),
          dimensions: 26,
          clock: globalThis,
        },
        metadata: ['keywords'],
      }),
    {
      name: 'TypeError',
      message:
        /^Vectorizer docs cannot give the metadata column keywords: the passages have a column of that name/,
    },
  );
});

// Copied from src/sqlite.test.ts (docs/copied-test-helpers.md): files of a
// folder, each with the name the test gives it.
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

test('the status view counts the files whose text the parser failed, and the next refresh with a parser that reads them counts none', async () => {
  await using database = await databases.database();
  await using scratch = await new TemporaryFiles().directory('vectorizer-');
  const url = database.connectionString;
  const folder = join(scratch.path, 'notes');
  await mkdir(folder);
  await writeFile(join(folder, 'good.txt'), 'call the cooperative');
  await writeFile(join(folder, 'bad.txt'), 'renew the lease');
  const refusing = new (class extends TextDocumentParser {
    override async parse(path: string) {
      const text = await super.parse(path);
      if (text?.includes('lease')) throw new Error('the parser refuses');
      return text;
    }
  })();
  const run = (parser: DocumentParser) => {
    const source = new Notes();
    source.rows = [
      { name: 'good', file: join(folder, 'good.txt') },
      { name: 'bad', file: join(folder, 'bad.txt') },
    ];
    const files = new LocalFiles({ directory: join(scratch.path, 'files') });
    const destination = new PostgresDestination({ url });
    const notes = destination.table('notes', (c) => [
      c.text('name').primaryKey(),
      c.text('noteRef').from(source.notes.file.store(files)),
    ]);
    return new Pipeline({
      clock: globalThis,
      history: new PostgresSyncHistory({ url }),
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
    }).run();
  };
  const status = () =>
    rowsOf(
      url,
      'SELECT "state", "pending_files"::int AS "pending_files", "failed_files"::int AS "failed_files", "failed_sources"::int AS "failed_sources" FROM marts.docs_status',
    );

  await run(refusing);

  assert.deepEqual(await status(), [
    { state: 'current', pending_files: 0, failed_files: 1, failed_sources: 0 },
  ]);

  await run(new TextDocumentParser());

  assert.deepEqual(await status(), [
    { state: 'current', pending_files: 0, failed_files: 0, failed_sources: 0 },
  ]);
});

test('a vectorizer below a view that fails is skipped by it with no call to the model, and its status view says skipped, also at the first run; it is up to date after the run that recovers the view', async () => {
  await using database = await databases.database();
  const url = database.connectionString;
  const query = (sql: string) => rowsOf(url, sql);
  const model = new LetterModel();
  let held = [task('a', 'fix git history')];
  const below = (title: string) => {
    const from = new View({
      into: new PostgresDestination({ url }),
      name: 'task_texts',
      description: 'The text of each task.',
      columns: {
        name: 'Name of the task.',
        title: 'Title of the task.',
        body: 'What the task asks.',
        category: 'Kind of task.',
      },
      sql: `SELECT name, ${title} AS title, body, category FROM rows`,
    });
    return tasksPipeline({
      url,
      rows: () => held,
      model,
      from,
      before: [from],
    }).pipeline;
  };
  const refused = { name: 'DerivedDatasetError', dataset: 'task_texts' };
  const read = async () => ({
    status: (await query('SELECT state FROM marts.docs_status')).map(
      ({ state }) => state,
    ),
    skipped: (
      await query(
        `SELECT dataset FROM marts.derived_status WHERE state = 'skipped' AND skipped_by = 'task_texts'`,
      )
    )
      .map(({ dataset }) => String(dataset))
      .toSorted(),
    embedded: [...model.embedded],
  });

  await assert.rejects(below('no_such_column').run(), refused);
  const first = await read();
  await below('title').run();
  const made = await read();
  held = [task('a', 'fix git branches')];
  await assert.rejects(below('no_such_column').run(), refused);
  const later = await read();
  await below('title').run();

  const skipped = [
    '_warehouse.raw_docs_keywords',
    'marts.docs_chunks',
    'marts.docs_embeddings',
    'marts.docs_passage_texts',
    'marts.docs_passage_vectors',
    'marts.docs_passages',
  ];
  assert.deepEqual(first, { status: ['skipped'], skipped, embedded: [] });
  assert.deepEqual(made, {
    status: ['current'],
    skipped: [],
    embedded: ['fix git history'],
  });
  assert.deepEqual(later, {
    status: ['skipped'],
    skipped,
    embedded: ['fix git history'],
  });
  assert.deepEqual(await read(), {
    status: ['current'],
    skipped: [],
    embedded: ['fix git history', 'fix git branches'],
  });
});

test('a clear of the copy leaves its text in no table of the vectorizer and calls no model', async () => {
  await using database = await databases.database();
  const url = database.connectionString;
  await using sql = postgres(url, { max: 1, onnotice: () => {} });
  const model = new LetterModel();
  const { pipeline } = tasksPipeline({
    url,
    rows: () => [task('a', 'zebrafish', 'quagmire')],
    model,
  });
  const holding = async () => {
    const held: string[] = [];
    for (const { name } of await sql<{ name: string }[]>`
      SELECT format('%I.%I', table_schema, table_name) AS name
      FROM information_schema.tables
      WHERE table_type = 'BASE TABLE' AND table_schema IN ('_warehouse', 'marts')`) {
      const [row] = await sql.unsafe(
        `SELECT 1 FROM ${name} AS t WHERE t::text ~ 'zebrafish|quagmire' LIMIT 1`,
      );
      if (row !== undefined) held.push(name);
    }
    return held;
  };
  await pipeline.run();
  const before = await holding();
  model.embedded.length = 0;

  await pipeline.clear();

  assert.notDeepEqual(before, []);
  assert.deepEqual(
    { left: await holding(), embedded: model.embedded },
    { left: [], embedded: [] },
  );
});

test('readDerivedStatus with of names what each member of a vectorizer reads', async () => {
  await using database = await databases.database();
  const url = database.connectionString;
  const { pipeline } = tasksPipeline({
    url,
    rows: () => [task('a', 'red car')],
  });

  await pipeline.run();

  const { complete, datasets } = await readDerivedStatus(url, {
    of: ['marts.docs_passages', 'marts.docs_passage_vectors'],
  });
  assert.equal(complete, true);
  assert.deepEqual(
    Object.fromEntries(datasets.map(({ dataset, reads }) => [dataset, reads])),
    {
      '_warehouse.raw_docs_keywords': ['marts.docs_chunks'],
      'marts.docs_chunks': ['marts.rows'],
      'marts.docs_embeddings': ['marts.docs_passage_texts'],
      'marts.docs_passage_texts': ['marts.docs_chunks'],
      'marts.docs_passage_vectors': ['marts.docs_embeddings'],
      'marts.docs_passages': [
        '_warehouse.raw_docs_keywords',
        '_warehouse.raw_rows',
        'marts.docs_chunks',
      ],
    },
  );
});

test('a keyword index that a run with another configuration takes over at any moment keeps the configuration, the passages and the status of the later run, and the older run rejects', async () => {
  const rows = () => [task('a', 'red cars')];
  const keywords = { configuration: 'simple' };
  const left = async (url: string) => [
    await rowsOf(
      url,
      "SELECT obj_description(to_regclass('_warehouse.raw_docs_keywords'), 'pg_class') AS declared",
    ),
    await rowsOf(url, 'SELECT * FROM _warehouse.raw_docs_keywords ORDER BY id'),
    await rowsOf(
      url,
      "SELECT * FROM _warehouse.derived_status WHERE dataset IN ('_warehouse.raw_docs_keywords', 'marts.docs_passages') ORDER BY dataset",
    ),
  ];
  let rejected = 0;

  for (let calls = Infinity, at = 1; at <= calls; at += 1) {
    await using database = await databases.database();
    const url = database.connectionString;
    await tasksPipeline({ url, rows }).pipeline.run();
    let called = 0;
    let taken: Awaited<ReturnType<typeof left>> | undefined;
    const { pipeline } = tasksPipeline({
      url,
      rows,
      moment: async () => {
        called += 1;
        if (called !== at) return;
        await tasksPipeline({ url, rows, keywords }).pipeline.run();
        taken = await left(url);
      },
    });

    const end = await pipeline.run().then(
      () => undefined,
      (error: unknown) => error,
    );

    assert.deepEqual(
      taken?.map((found) => found.length),
      [1, 1, 2],
      `moment ${at}`,
    );
    if (end !== undefined) {
      rejected += 1;
      assert.ok(end instanceof DerivedDatasetError);
      let cause = end.cause;
      while (cause instanceof DerivedDatasetError) cause = cause.cause;
      assert.ok(cause instanceof TakenError, String(cause));
      assert.deepEqual(await left(url), taken, `taken over at moment ${at}`);
    }
    calls = called;
  }

  assert.ok(rejected > 0);
});

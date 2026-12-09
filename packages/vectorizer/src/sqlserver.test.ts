// The vectorizer through a real Pipeline and a real SQL Server 2025 database,
// read back through the store and the retrievers of @zukhruf/retrieval, as a
// host reads it. The embedding model is the one stand-in (LetterModel).
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';

import { SemaphoreSlim } from '@zukhruf/async';
import { test } from '@zukhruf/parameterized-test';
import { FusionRetriever, type Metadata } from '@zukhruf/retrieval';
import {
  ContainsAll,
  ContainsAny,
  ExactSearch,
  SqlServerEmbeddingRetriever,
  SqlServerKeywordIndex,
  SqlServerKeywordRetriever,
  type SqlServerMatch,
  SqlServerPassageStore,
  SqlServerPassageVectors,
  type SqlServerSession,
} from '@zukhruf/retrieval/sqlserver';
import { SqlServer } from '@zukhruf/testing/sqlserver';
import { countTokens } from 'gpt-tokenizer/encoding/cl100k_base';
import mssql from 'mssql';

import { Chunking } from '@eltjs/chunking';
import {
  Connection,
  Copy,
  DerivedDatasetError,
  IterableSource,
  Pipeline,
} from '@eltjs/elt';
import {
  ComputedDataset,
  type DiskAnn,
  SqlServerDestination,
  type SqlServerLogin,
  SqlServerSetupError,
  SqlServerSyncHistory,
  View,
  connectDestination,
  diskAnn,
  sqlServerSession,
  warehouse,
} from '@eltjs/elt-sqlserver';

import { type ChunkingOptions, Vectorizer } from './sqlserver.ts';
import { LetterModel } from './testing/letter-model.ts';

const image = 'mcr.microsoft.com/mssql/server:2025-latest';

// The server of the tests, with Full-Text Search, which the keyword index
// needs.
const fullText = new SqlServer({
  environment: process.env,
  image,
  fullTextSearch: true,
});

// SQL Server 2025 crashes at start about once in 41 starts when an arm64
// engine emulates amd64 (#5469), so a test that runs it runs only where the
// engine runs amd64 natively, as on CI.
const emulation = await SqlServer.emulation({ environment: process.env });

// A database of its own for one test on server, which keeps row versions for
// readers (elt-sqlserver README), and a pool of it for the reads of the
// test.
async function scratch(server: SqlServer) {
  const database = await server.database();
  const login: SqlServerLogin = {
    server: database.host,
    port: database.port,
    database: database.database,
    user: database.user,
    password: database.password,
    trustServerCertificate: true,
  };
  // ROLLBACK IMMEDIATE ends every other session of the database, so the
  // change runs on a session of its own, before the pool of the test opens.
  const admin = new mssql.ConnectionPool({
    server: database.host,
    port: database.port,
    database: database.database,
    user: database.user,
    password: database.password,
    pool: { min: 1, max: 1 },
    options: { trustServerCertificate: true },
  });
  try {
    await admin.connect();
    await admin
      .request()
      .batch(
        `ALTER DATABASE [${database.database}] SET ALLOW_SNAPSHOT_ISOLATION ON; ALTER DATABASE [${database.database}] SET READ_COMMITTED_SNAPSHOT ON WITH ROLLBACK IMMEDIATE`,
      );
  } finally {
    await admin.close();
  }
  // The warehouse, which a host applies before the first load.
  {
    await using host = await connectDestination(
      new SqlServerDestination({ login }),
      globalThis,
    );
    await warehouse.apply(sqlServerSession(host), { rows: 'keep' });
  }
  const pool = await database.pool();
  return {
    login,
    pool,
    async rows(sql: string): Promise<Record<string, unknown>[]> {
      return (await pool.request().query(sql)).recordset;
    },
    async [Symbol.asyncDispose]() {
      await database[Symbol.asyncDispose]();
    },
  };
}

// The session a host writes over mssql, as the README of
// @zukhruf/retrieval shows.
const session = (pool: mssql.ConnectionPool): SqlServerSession => ({
  query: async (sql, parameters) => {
    const request = pool.request();
    for (const [name, value] of Object.entries(parameters))
      request.input(name, value);
    return (await request.query(sql)).recordset ?? [];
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

// The vocabulary of OpenAI's text-embedding-3-small, with chunks large
// enough that each task is one passage.
const sizes: ChunkingOptions = {
  tokenizer: { name: 'cl100k_base', count: countTokens },
  maxTokens: 200,
  overlapTokens: 0,
};

// A pipeline that copies the tasks the host holds into one database, and a
// vectorizer named docs over them.
function tasksPipeline({
  login,
  rows,
  model = new LetterModel(),
  language,
  vectors = 'none',
}: {
  readonly login: SqlServerLogin;
  readonly rows: () => readonly Task[];
  readonly model?: LetterModel;
  readonly language?: number;
  readonly vectors?: DiskAnn | 'none';
}) {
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
  const destination = new SqlServerDestination({ login });
  const target = destination.table('tasks');
  const vectorizer = new Vectorizer({
    into: destination,
    from: target,
    name: 'docs',
    description: 'The tasks.',
    key: 'name',
    loading: { columns: ['title', 'body'] },
    chunking: sizes,
    embedding: { model, dimensions: 26, clock: globalThis },
    metadata: ['category'],
    ...(language === undefined ? {} : { keywords: { language } }),
    indexing: { vectors },
  });
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SqlServerSyncHistory({ login }),
    connections: [
      new Connection({
        name: 'tasks',
        source,
        destination,
        steps: [
          new Copy(source.streams.tasks, target, {
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite_dedup',
          }),
        ],
      }),
    ],
    derived: [vectorizer],
    admission: new SemaphoreSlim(1),
  });
  return { pipeline, vectorizer, destination };
}

// The store and the retrievers of @zukhruf/retrieval over the contract.
function retrieval(
  pool: mssql.ConnectionPool,
  vectorizer: Vectorizer,
  model: LetterModel,
) {
  const store = new SqlServerPassageStore({
    session: session(pool),
    schema: vectorizer.contract.schema,
    passages: vectorizer.contract.passages,
    metadata: (columns) => columns,
  });
  return {
    store,
    meaning: new SqlServerEmbeddingRetriever({
      model,
      search: new ExactSearch(
        new SqlServerPassageVectors({
          store,
          table: vectorizer.contract.vectors,
        }),
      ),
    }),
    words: (
      Match: new (
        index: SqlServerKeywordIndex,
      ) => SqlServerMatch<Metadata> = ContainsAll,
    ) =>
      new SqlServerKeywordRetriever({
        matching: new Match(
          new SqlServerKeywordIndex({ store, ...vectorizer.contract.index }),
        ),
      }),
  };
}

const ids = ({
  passages,
}: {
  readonly passages: readonly { readonly passage: { readonly id: string } }[];
}) => passages.map(({ passage }) => passage.id);

const deploy = task(
  'a',
  'Deploy git branches',
  'Push to main deploys the site',
  'ops',
);
const build = task('b', 'Fix a broken build', 'A package is missing', 'dev');
const notes = task(
  'c',
  'Write the release notes',
  'Notes for the git tag',
  'docs',
);

test(
  'a vector search, a keyword search and their fusion through @zukhruf/retrieval/sqlserver give the passages of the contract, with their id, source, seq, offsets, text and metadata',
  { skip: emulation },
  async () => {
    await using database = await scratch(fullText);
    const model = new LetterModel();
    const { pipeline, vectorizer } = tasksPipeline({
      login: database.login,
      rows: () => [deploy, build, notes],
      model,
    });

    await pipeline.run();

    const { store, meaning, words } = retrieval(
      database.pool,
      vectorizer,
      model,
    );
    const text = 'Deploy git branches\nPush to main deploys the site';
    const {
      passages: [best],
    } = await meaning.retrieve(text, { topK: 1 });
    const fused = await new FusionRetriever({
      retrievers: {
        meaning: { retriever: meaning },
        words: { retriever: words() },
      },
    }).retrieve('git notes tag');
    assert.deepEqual(
      {
        best: best?.passage,
        all: ids(await words().retrieve('git')).toSorted(),
        any: ids(
          await words(ContainsAny).retrieve('broken release'),
        ).toSorted(),
        first: ids(fused)[0],
        fused: ids(fused).toSorted(),
        metadata: [...(await store.get(['a:0', 'b:0', 'c:0'])).values()]
          .map(({ id, metadata }) => [id, metadata['category']])
          .toSorted(),
      },
      {
        best: {
          id: 'a:0',
          source: 'a',
          seq: 0,
          start: 0,
          end: [...text].length,
          text,
          metadata: { category: 'ops' },
        },
        all: ['a:0', 'c:0'],
        any: ['b:0', 'c:0'],
        // Only c holds every word, so it leads; one id in both relations
        // merges the two lists into the three passages.
        first: 'c:0',
        fused: ['a:0', 'b:0', 'c:0'],
        metadata: [
          ['a:0', 'ops'],
          ['b:0', 'dev'],
          ['c:0', 'docs'],
        ],
      },
    );
  },
);

test(
  'a reader that may only SELECT on the schema marts searches by keywords and by vectors, and may not read the tables of _warehouse',
  { skip: emulation },
  async () => {
    await using database = await scratch(fullText);
    const model = new LetterModel();
    const { pipeline, vectorizer } = tasksPipeline({
      login: database.login,
      rows: () => [deploy, build, notes],
      model,
    });
    await pipeline.run();
    // Logins belong to the whole server, which other tests share.
    const name = `reader_${randomUUID().replaceAll('-', '')}`;
    const password = `${randomUUID()}A!`;
    await database.pool
      .request()
      .batch(
        `CREATE LOGIN [${name}] WITH PASSWORD = '${password}', CHECK_POLICY = OFF; CREATE USER [${name}] FOR LOGIN [${name}]; GRANT SELECT ON SCHEMA::marts TO [${name}];`,
      );
    const reader = new mssql.ConnectionPool({
      server: database.login.server,
      port: database.login.port,
      database: database.login.database,
      user: name,
      password,
      options: { trustServerCertificate: true },
    });
    try {
      await reader.connect();

      const { meaning, words } = retrieval(reader, vectorizer, model);
      const text = 'Write the release notes\nNotes for the git tag';
      const {
        passages: [best],
      } = await meaning.retrieve(text, { topK: 1 });
      const denied = await reader
        .request()
        .query('SELECT COUNT(*) AS [rows] FROM _warehouse.raw_tasks')
        .then(
          () => undefined,
          (error: unknown) =>
            Error.isError(error) && 'number' in error ? error.number : error,
        );

      assert.deepEqual(
        {
          words: ids(await words().retrieve('git')).toSorted(),
          best: best?.passage.id,
          denied,
        },
        { words: ['a:0', 'c:0'], best: 'c:0', denied: 229 },
      );
    } finally {
      await reader.close();
      await database.pool
        .request()
        .batch(`DROP USER [${name}]; DROP LOGIN [${name}];`);
    }
  },
);

test(
  'the sources a and A are two source rows, so a:0 and A:0 are two passages, each with its own text and metadata, under the case-insensitive collation of the database',
  { skip: emulation },
  async () => {
    await using database = await scratch(fullText);
    const model = new LetterModel();
    const { pipeline, vectorizer } = tasksPipeline({
      login: database.login,
      rows: () => [
        task('a', 'alpha words', '', 'lower'),
        task('A', 'bravo words', '', 'upper'),
      ],
      model,
    });

    await pipeline.run();

    const { store, meaning, words } = retrieval(
      database.pool,
      vectorizer,
      model,
    );
    const passages = await store.get(['a:0', 'A:0']);
    const brief = (result: {
      readonly passages: readonly {
        readonly passage: {
          readonly id: string;
          readonly text: string;
          readonly metadata: Readonly<Record<string, unknown>>;
        };
      }[];
    }) =>
      result.passages.map(({ passage }) => [
        passage.id,
        passage.text,
        passage.metadata['category'],
      ]);
    assert.deepEqual(
      {
        alpha: brief(await words().retrieve('alpha')),
        bravo: brief(await words().retrieve('bravo')),
        both: brief(await words().retrieve('words')).toSorted(),
        nearest: ids(await meaning.retrieve('bravo words', { topK: 1 })),
        stored: [...passages.values()]
          .map(({ id, source, text }) => [id, source, text])
          .toSorted(),
      },
      {
        alpha: [['a:0', 'alpha words', 'lower']],
        bravo: [['A:0', 'bravo words', 'upper']],
        both: [
          ['A:0', 'bravo words', 'upper'],
          ['a:0', 'alpha words', 'lower'],
        ],
        nearest: ['A:0'],
        stored: [
          ['A:0', 'A', 'bravo words'],
          ['a:0', 'a', 'alpha words'],
        ],
      },
    );
  },
);

test(
  'a run ends only once the full-text index holds its passages, so docs_status is current and a keyword search finds the passages of each run at once',
  { skip: emulation },
  async () => {
    await using database = await scratch(fullText);
    let rows = [task('a', 'alpha first'), task('b', 'bravo first')];
    const model = new LetterModel();
    const { pipeline, vectorizer } = tasksPipeline({
      login: database.login,
      rows: () => rows,
      model,
    });
    const { words } = retrieval(database.pool, vectorizer, model);
    const state = async () =>
      (await database.rows('SELECT [state] FROM marts.docs_status'))[0]?.state;

    await pipeline.run();
    const first = {
      state: await state(),
      found: ids(await words(ContainsAny).retrieve('alpha bravo')).toSorted(),
    };
    rows = [task('a', 'alpha first'), task('b', 'zebra second')];
    await pipeline.run();
    const second = {
      state: await state(),
      zebra: ids(await words().retrieve('zebra')),
      bravo: ids(await words().retrieve('bravo')),
    };

    assert.deepEqual(
      { first, second },
      {
        first: { state: 'current', found: ['a:0', 'b:0'] },
        second: { state: 'current', zebra: ['b:0'], bravo: [] },
      },
    );
  },
);

test(
  'a source row whose passage id would be longer than 450 characters fails alone, as a rule failure that names the limit and the length, and the other rows get their keyword rows',
  { skip: emulation },
  async () => {
    await using database = await scratch(fullText);
    const model = new LetterModel();
    // 449 characters, a colon and the seq 0: 451 characters.
    const long = 'k'.repeat(449);
    const { pipeline, vectorizer } = tasksPipeline({
      login: database.login,
      rows: () => [task(long, 'a long key'), task('b', 'a normal key')],
      model,
    });

    await pipeline.run();

    const { words } = retrieval(database.pool, vectorizer, model);
    const [failed] = await database.rows(
      `SELECT [status], [error] FROM marts.docs_chunks WHERE [source] = N'${long}'`,
    );
    assert.equal(failed?.status, 'failed');
    assert.match(String(failed?.error), /up to 451 characters, more than 450/);
    assert.deepEqual(
      {
        found: ids(await words().retrieve('key')),
        keywords: await database.rows(
          'SELECT [id] FROM marts.docs_passages ORDER BY [id]',
        ),
        chunks: await database.rows(
          "SELECT CAST([failed] AS int) AS [failed] FROM marts.derived_status WHERE [dataset] = N'marts.docs_chunks'",
        ),
        passagesState: await database.rows(
          "SELECT [state] FROM marts.derived_status WHERE [dataset] = N'marts.docs_passages'",
        ),
        status: await database.rows(
          'SELECT [state], CAST([failed_sources] AS int) AS [failed_sources], CAST([failed_vectors] AS int) AS [failed_vectors], CAST([pending_files] AS int) AS [pending_files], CAST([failed_files] AS int) AS [failed_files] FROM marts.docs_status',
        ),
      },
      {
        found: ['b:0'],
        keywords: [{ id: 'b:0' }],
        chunks: [{ failed: 1 }],
        passagesState: [{ state: 'current' }],
        status: [
          {
            state: 'current',
            failed_sources: 1,
            failed_vectors: 0,
            pending_files: 0,
            failed_files: 0,
          },
        ],
      },
    );
  },
);

test(
  'another language of the keyword index makes the table and its full-text index again in that language, and a search finds each passage after the run',
  { skip: emulation },
  async () => {
    await using database = await scratch(fullText);
    const model = new LetterModel();
    const rows = () => [deploy, build, notes];
    await tasksPipeline({ login: database.login, rows, model }).pipeline.run();
    const german = tasksPipeline({
      login: database.login,
      rows,
      model,
      language: 1031,
    });

    await german.pipeline.run();

    const { words } = retrieval(database.pool, german.vectorizer, model);
    assert.deepEqual(
      {
        language: await database.rows(
          "SELECT c.[language_id] AS [language] FROM sys.fulltext_index_columns AS c WHERE c.[object_id] = OBJECT_ID(N'marts.docs_passages')",
        ),
        found: ids(await words().retrieve('git')).toSorted(),
      },
      { language: [{ language: 1031 }], found: ['a:0', 'c:0'] },
    );
  },
);

test(
  'a server with no Full-Text Search fails the passages with a SqlServerSetupError of failure type config, and makes no passages table',
  { skip: emulation },
  async () => {
    await using database = await scratch(
      new SqlServer({ environment: process.env, image }),
    );
    const { pipeline, destination } = tasksPipeline({
      login: database.login,
      rows: () => [deploy],
    });

    const error = await pipeline.run().then(
      () =>
        assert.fail('a server with no Full-Text Search should fail the run'),
      (failure: unknown) => failure,
    );

    assert.ok(error instanceof DerivedDatasetError, String(error));
    assert.equal(error.dataset, 'docs');
    assert.ok(error.cause instanceof DerivedDatasetError);
    assert.equal(error.cause.dataset, 'docs_passages');
    const cause = error.cause.cause;
    assert.ok(cause instanceof SqlServerSetupError, String(cause));
    assert.deepEqual(
      {
        failureType: destination.failureType(cause),
        table: await database.rows(
          "SELECT OBJECT_ID(N'marts.docs_passages') AS [table]",
        ),
      },
      { failureType: 'config', table: [{ table: null }] },
    );
  },
);

test(
  'passages that share a text each have a vector under their own id in docs_passage_vectors, and the model embeds the text once',
  { skip: emulation },
  async () => {
    await using database = await scratch(fullText);
    const model = new LetterModel();
    const { pipeline, vectorizer } = tasksPipeline({
      login: database.login,
      rows: () => [
        task('a', 'same text'),
        task('b', 'same text'),
        task('c', 'other text'),
      ],
      model,
    });

    await pipeline.run();

    const { meaning } = retrieval(database.pool, vectorizer, model);
    assert.deepEqual(
      {
        embedded: model.embedded.toSorted(),
        same: ids(await meaning.retrieve('same text', { topK: 3 })).toSorted(),
        other: ids(await meaning.retrieve('other text', { topK: 1 })),
        vectors: await database.rows(
          'SELECT [id], [model] FROM marts.docs_passage_vectors ORDER BY [id]',
        ),
      },
      {
        embedded: ['other text', 'same text'],
        same: ['a:0', 'b:0', 'c:0'],
        other: ['c:0'],
        vectors: ['a:0', 'b:0', 'c:0'].map((id) => ({
          id,
          model: 'test/letters (26 dimensions)',
        })),
      },
    );
  },
);

test(
  'a row that the host stops giving leaves the passages, the keyword search, the embeddings and the passage vectors, and the vector of a row that shared its text stays',
  { skip: emulation },
  async () => {
    await using database = await scratch(fullText);
    const model = new LetterModel();
    let rows = [task('a', 'same text'), task('b', 'same text')];
    const { pipeline, vectorizer } = tasksPipeline({
      login: database.login,
      rows: () => rows,
      model,
    });
    await pipeline.run();
    rows = [task('b', 'same text')];

    await pipeline.run();

    const { meaning, words } = retrieval(database.pool, vectorizer, model);
    const idsOf = async (relation: string) =>
      (
        await database.rows(`SELECT [id] FROM marts.${relation} ORDER BY [id]`)
      ).map(({ id }) => id);
    assert.deepEqual(
      {
        passages: await idsOf('docs_passages'),
        embeddings: await idsOf('docs_embeddings'),
        vectors: await idsOf('docs_passage_vectors'),
        words: ids(await words().retrieve('same')),
        meaning: ids(await meaning.retrieve('same text', { topK: 2 })),
      },
      {
        passages: ['b:0'],
        embeddings: ['b:0'],
        vectors: ['b:0'],
        words: ['b:0'],
        meaning: ['b:0'],
      },
    );
  },
);

test(
  'a metadata value that the source changes, only in its case, reaches the passages while their text stays, under the case-insensitive collation of the database',
  { skip: emulation },
  async () => {
    await using database = await scratch(fullText);
    const model = new LetterModel();
    let rows = [task('a', 'alpha words', '', 'ops')];
    const { pipeline, vectorizer } = tasksPipeline({
      login: database.login,
      rows: () => rows,
      model,
    });
    await pipeline.run();
    rows = [task('a', 'alpha words', '', 'OPS')];

    await pipeline.run();

    const { store, words } = retrieval(database.pool, vectorizer, model);
    assert.deepEqual(
      {
        stored: [...(await store.get(['a:0'])).values()].map(
          ({ text, start, end, metadata }) => [
            text,
            start,
            end,
            metadata['category'],
          ],
        ),
        found: (await words().retrieve('alpha')).passages.map(
          ({ passage }) => passage.metadata['category'],
        ),
        embedded: model.embedded,
      },
      {
        stored: [['alpha words', 0, 11, 'OPS']],
        found: ['OPS'],
        embedded: ['alpha words'],
      },
    );
  },
);

test(
  'another model embeds each passage again, and docs_passage_vectors gives each passage the vector and the identity of the new model',
  { skip: emulation },
  async () => {
    await using database = await scratch(fullText);
    const rows = () => [deploy, build, notes];
    const before = new LetterModel();
    await tasksPipeline({
      login: database.login,
      rows,
      model: before,
    }).pipeline.run();
    const after = new LetterModel('letters-2');
    // The new model gives a vector of its own to one text, so the search
    // tells the vectors of the two models apart.
    after.answers.set('Fix a broken build\nA package is missing', [
      1,
      ...Array.from({ length: 25 }, () => 0),
    ]);
    const next = tasksPipeline({ login: database.login, rows, model: after });

    await next.pipeline.run();

    const { meaning } = retrieval(database.pool, next.vectorizer, after);
    const a = JSON.stringify([1, ...Array.from({ length: 25 }, () => 0)]);
    assert.deepEqual(
      {
        models: await database.rows(
          'SELECT [model], COUNT(*) AS [n] FROM marts.docs_passage_vectors GROUP BY [model]',
        ),
        // The stored vector of b:0 is the answer of the new model.
        distance: await database.rows(
          `SELECT CAST(VECTOR_DISTANCE('cosine', [vector], CAST(N'${a}' AS VECTOR(26))) AS DECIMAL(9, 6)) AS [d] FROM marts.docs_passage_vectors WHERE [id] = N'b:0'`,
        ),
        nearest: ids(await meaning.retrieve('a', { topK: 1 })),
      },
      {
        models: [{ model: 'test/letters-2 (26 dimensions)', n: 3 }],
        distance: [{ d: 0 }],
        nearest: ['b:0'],
      },
    );
  },
);

test(
  'a passage whose text a later run changes gets the vector of its new text in docs_passage_vectors, under the same model',
  { skip: emulation },
  async () => {
    await using database = await scratch(fullText);
    const model = new LetterModel();
    let rows = [task('a', 'alpha'), task('b', 'bravo')];
    const { pipeline, vectorizer } = tasksPipeline({
      login: database.login,
      rows: () => rows,
      model,
    });
    await pipeline.run();
    rows = [task('a', 'zulu'), task('b', 'bravo')];

    await pipeline.run();

    const { meaning } = retrieval(database.pool, vectorizer, model);
    assert.deepEqual(
      {
        zulu: (await meaning.retrieve('zulu', { topK: 1 })).passages.map(
          ({ passage, score }) => [passage.id, score.toFixed(4)],
        ),
        vectors: await database.rows(
          'SELECT [id], [model] FROM marts.docs_passage_vectors ORDER BY [id]',
        ),
      },
      {
        zulu: [['a:0', '1.0000']],
        vectors: ['a:0', 'b:0'].map((id) => ({
          id,
          model: 'test/letters (26 dimensions)',
        })),
      },
    );
  },
);

test(
  'a DiskANN index of the vectors fails the passage vectors on SQL Server 2025 with a SqlServerSetupError of failure type config that names indexing none, and the passages and the keyword search stay',
  { skip: emulation },
  async () => {
    await using database = await scratch(fullText);
    const model = new LetterModel();
    const { pipeline, vectorizer, destination } = tasksPipeline({
      login: database.login,
      rows: () => [deploy, build, notes],
      model,
      vectors: diskAnn(),
    });

    const error = await pipeline.run().then(
      () => assert.fail('SQL Server 2025 should refuse the DiskANN index'),
      (failure: unknown) => failure,
    );

    assert.ok(error instanceof DerivedDatasetError, String(error));
    assert.ok(error.cause instanceof DerivedDatasetError, String(error.cause));
    const cause = error.cause.cause;
    assert.ok(cause instanceof SqlServerSetupError, String(cause));
    const { words } = retrieval(database.pool, vectorizer, model);
    assert.deepEqual(
      {
        dataset: error.cause.dataset,
        failureType: destination.failureType(cause),
        message: /indexing \{ vectors: 'none' \}/.test(cause.message),
        state: await database.rows(
          "SELECT [state] FROM marts.derived_status WHERE [dataset] = N'marts.docs_passage_vectors'",
        ),
        words: ids(await words().retrieve('git')).toSorted(),
      },
      {
        dataset: 'docs_passage_vectors',
        failureType: 'config',
        message: true,
        state: [{ state: 'failed' }],
        words: ['a:0', 'c:0'],
      },
    );
  },
);

void test.each(['docs_passages', 'docs_passage_vectors'], (name) =>
  test(
    `a view that the host published in marts as ${name} before the vectorizer gives way, with the view over it, to the base table of the vectorizer, which a search reads`,
    { skip: emulation },
    async () => {
      await using database = await scratch(fullText);
      // A host's earlier pipeline left the view and a view over it in marts;
      // SQL makes the same objects without the cost of a second pipeline.
      await database.rows(
        `CREATE VIEW marts.${name} AS SELECT CAST(N'a' AS nvarchar(450)) AS [id], N'Deploy' AS [text]`,
      );
      await database.rows(
        `CREATE VIEW marts.docs_titles AS SELECT [text] FROM marts.${name}`,
      );
      assert.deepEqual(
        await database.rows(
          `SELECT [name], RTRIM([type]) AS [type] FROM sys.objects WHERE SCHEMA_NAME([schema_id]) = N'marts' AND [name] IN (N'${name}', N'docs_titles') ORDER BY [name]`,
        ),
        [
          { name, type: 'V' },
          { name: 'docs_titles', type: 'V' },
        ],
      );
      const model = new LetterModel();
      const { pipeline, vectorizer } = tasksPipeline({
        login: database.login,
        rows: () => [deploy, build, notes],
        model,
      });

      await pipeline.run();

      const { meaning, words } = retrieval(database.pool, vectorizer, model);
      assert.deepEqual(
        {
          objects: await database.rows(
            "SELECT [name], RTRIM([type]) AS [type] FROM sys.objects WHERE SCHEMA_NAME([schema_id]) = N'marts' AND [name] IN (N'docs_passages', N'docs_passage_vectors', N'docs_titles') ORDER BY [name]",
          ),
          words: ids(await words().retrieve('git')).toSorted(),
          nearest: ids(
            await meaning.retrieve(
              'Write the release notes\nNotes for the git tag',
              { topK: 1 },
            ),
          ),
        },
        {
          objects: [
            { name: 'docs_passage_vectors', type: 'U' },
            { name: 'docs_passages', type: 'U' },
          ],
          words: ['a:0', 'c:0'],
          nearest: ['c:0'],
        },
      );
    },
  ),
);

test(
  'a host that moves from its own chunks and a View of passages over their parts to the vectorizer of the same name runs green: the view gives way before the chunks remake their parts, and a search reads the base table',
  { skip: emulation },
  async () => {
    await using database = await scratch(fullText);
    // The host's earlier pipeline: chunks keyed by name, so their parts have
    // a name column, which the parts of the vectorizer do not have, and a
    // View of passages that reads it.
    const source = new IterableSource({
      identity: 'tasks',
      streams: {
        tasks: {
          description: 'The tasks that the test gives.',
          jsonSchema: tasksSchema,
          primaryKey: ['name'],
          snapshot: () => [deploy, build, notes],
        },
      },
    });
    const destination = new SqlServerDestination({ login: database.login });
    const target = destination.table('tasks');
    await new Pipeline({
      clock: globalThis,
      history: new SqlServerSyncHistory({ login: database.login }),
      connections: [
        new Connection({
          name: 'tasks',
          source,
          destination,
          steps: [
            new Copy(source.streams.tasks, target, {
              syncMode: 'full_refresh',
              destinationSyncMode: 'overwrite_dedup',
            }),
          ],
        }),
      ],
      derived: [
        new ComputedDataset({
          into: destination,
          name: 'docs_chunks',
          description: 'The chunks of the tasks.',
          from: [target],
          compute: new Chunking({
            tokenizer: { name: 'cl100k_base', count: countTokens },
            maxTokens: 200,
            overlapTokens: 0,
            key: 'name',
            fields: ['title', 'body'],
          }),
        }),
        new View({
          into: destination,
          name: 'docs_passages',
          description: 'The passages of the tasks.',
          columns: {
            name: 'The name of the task.',
            text: 'The text of the passage.',
          },
          sql: 'SELECT p.[name], p.[text] FROM marts.docs_chunks_parts AS p',
        }),
      ],
      admission: new SemaphoreSlim(1),
    }).run();
    assert.deepEqual(
      await database.rows(
        "SELECT RTRIM([type]) AS [type], (SELECT COUNT(*) FROM sys.columns WHERE [object_id] = OBJECT_ID(N'_warehouse.raw_docs_chunks_parts') AND [name] = N'name') AS [keyed] FROM sys.objects WHERE [object_id] = OBJECT_ID(N'marts.docs_passages')",
      ),
      [{ type: 'V', keyed: 1 }],
    );
    const model = new LetterModel();
    const { pipeline, vectorizer } = tasksPipeline({
      login: database.login,
      rows: () => [deploy, build, notes],
      model,
    });

    await pipeline.run();

    const { meaning, words } = retrieval(database.pool, vectorizer, model);
    assert.deepEqual(
      {
        objects: await database.rows(
          "SELECT [name], RTRIM([type]) AS [type] FROM sys.objects WHERE SCHEMA_NAME([schema_id]) = N'marts' AND [name] IN (N'docs_passages', N'docs_passage_vectors') ORDER BY [name]",
        ),
        passages: await database.rows(
          'SELECT [id], [source] FROM marts.docs_passages ORDER BY [id]',
        ),
        words: ids(await words().retrieve('git')).toSorted(),
        nearest: ids(
          await meaning.retrieve(
            'Write the release notes\nNotes for the git tag',
            { topK: 1 },
          ),
        ),
      },
      {
        objects: [
          { name: 'docs_passage_vectors', type: 'U' },
          { name: 'docs_passages', type: 'U' },
        ],
        passages: [
          { id: 'a:0', source: 'a' },
          { id: 'b:0', source: 'b' },
          { id: 'c:0', source: 'c' },
        ],
        words: ['a:0', 'c:0'],
        nearest: ['c:0'],
      },
    );
  },
);

void test.each(['ID', 'Source', 'seq', 'start', 'END', 'text'], (named) =>
  test(`the vectorizer refuses a metadata column that has the name of a passage column of SQL Server, in any case: ${named}`, () => {
    const destination = new SqlServerDestination({
      login: {
        server: 'localhost',
        database: 'none',
        user: 'none',
        password: 'none',
      },
    });
    const declare = (metadata: readonly string[]) =>
      new Vectorizer({
        into: destination,
        from: destination.table('tasks'),
        name: 'docs',
        description: 'The tasks.',
        key: 'name',
        loading: { columns: ['title'] },
        chunking: 'none',
        embedding: {
          model: new LetterModel(),
          dimensions: 26,
          clock: globalThis,
        },
        metadata,
      });
    assert.throws(() => declare([named]), {
      name: 'TypeError',
      message: new RegExp(`metadata column ${named}\\b`),
    });
  }),
);

test('the vectorizer takes a metadata column named rowid, which SQL Server passages do not have', () => {
  const destination = new SqlServerDestination({
    login: {
      server: 'localhost',
      database: 'none',
      user: 'none',
      password: 'none',
    },
  });
  const declare = (metadata: readonly string[]) =>
    new Vectorizer({
      into: destination,
      from: destination.table('tasks'),
      name: 'docs',
      description: 'The tasks.',
      key: 'name',
      loading: { columns: ['title'] },
      chunking: 'none',
      embedding: {
        model: new LetterModel(),
        dimensions: 26,
        clock: globalThis,
      },
      metadata,
    });
  assert.equal(declare(['rowid']).name, 'docs');
});

void test.each([1033.5, -1, Number.NaN], (language) =>
  test(`the vectorizer refuses a language of the keyword index that is not the LCID of a language, an integer of 0 or more: ${String(language)}`, () => {
    const destination = new SqlServerDestination({
      login: {
        server: 'localhost',
        database: 'none',
        user: 'none',
        password: 'none',
      },
    });
    const declare = (language: number) =>
      new Vectorizer({
        into: destination,
        from: destination.table('tasks'),
        name: 'docs',
        description: 'The tasks.',
        key: 'name',
        loading: { columns: ['title'] },
        chunking: 'none',
        embedding: {
          model: new LetterModel(),
          dimensions: 26,
          clock: globalThis,
        },
        keywords: { language },
      });
    assert.throws(() => declare(language), {
      name: 'RangeError',
      message: new RegExp(`LCID of a language.*${String(language)}$`),
    });
  }),
);

test('the vectorizer takes the LCID of a language as the language of the keyword index', () => {
  const destination = new SqlServerDestination({
    login: {
      server: 'localhost',
      database: 'none',
      user: 'none',
      password: 'none',
    },
  });
  const declare = (language: number) =>
    new Vectorizer({
      into: destination,
      from: destination.table('tasks'),
      name: 'docs',
      description: 'The tasks.',
      key: 'name',
      loading: { columns: ['title'] },
      chunking: 'none',
      embedding: {
        model: new LetterModel(),
        dimensions: 26,
        clock: globalThis,
      },
      keywords: { language },
    });
  assert.equal(declare(1031).name, 'docs');
});

test('the declaration of the vectors index takes a DiskANN index of elt-sqlserver or none, and the language of the keyword index is an LCID', () => {
  const destination = new SqlServerDestination({
    login: {
      server: 'localhost',
      database: 'none',
      user: 'none',
      password: 'none',
    },
  });
  const options = {
    into: destination,
    from: destination.table('tasks'),
    name: 'docs',
    description: 'The tasks.',
    key: 'name',
    loading: { columns: ['title'] },
    chunking: 'none',
    embedding: { model: new LetterModel(), dimensions: 26, clock: globalThis },
  } as const;
  assert.deepEqual(
    [
      new Vectorizer({ ...options, indexing: { vectors: 'none' } }).name,
      new Vectorizer({ ...options, indexing: { vectors: diskAnn() } }).name,
    ],
    ['docs', 'docs'],
  );
  type Options = ConstructorParameters<typeof Vectorizer>[0];
  // @ts-expect-error a DiskANN index is the build that diskAnn() gives.
  const diskann: Options['indexing'] = { vectors: 'diskann' };
  // @ts-expect-error the language is an LCID, not its name.
  const named: Options['keywords'] = { language: 'English' };
  void [diskann, named];
});

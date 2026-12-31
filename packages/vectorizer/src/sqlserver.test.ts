// The vectorizer through a real Pipeline and a real SQL Server 2025 database,
// read back through the store and the retrievers of @zukhruf/retrieval, as a
// host reads it. The embedding model is the one stand-in (LetterModel).
import assert from 'node:assert/strict';

import { test } from '@testrig/parameterized';
import { SqlServer } from '@testrig/sqlserver';
import { SemaphoreSlim } from '@zukhruf/async';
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
} from '@zukhruf/retrieval/sqlserver';
import { MssqlDataSource } from '@zukhruf/sql/mssql';
import type { SqlServerQueryable } from '@zukhruf/sql/sqlserver';
import { countTokens } from 'gpt-tokenizer/encoding/cl100k_base';

import { Chunking } from '@eltjs/chunking';
import {
  Connection,
  Copy,
  DerivedDatasetError,
  IterableSource,
  Pipeline,
  PipelineError,
  TakenError,
} from '@eltjs/elt';
import {
  ComputedDataset,
  type DiskAnn,
  SqlServerDestination,
  type SqlServerLogin,
  SqlServerSetupError,
  SqlServerSyncHistory,
  type SqlServerTable,
  View,
  connectDestination,
  diskAnn,
  readDerivedStatus,
  warehouse,
} from '@eltjs/elt-sqlserver';

import { type ChunkingOptions, Vectorizer } from './sqlserver.ts';
import { LetterModel } from './testing/letter-model.ts';

// The server of the tests. Its image has Full-Text Search, which the keyword
// index needs (@zukhruf/testing ADR 0051).
const sqlServer = new SqlServer({ environment: process.env });

// SQL Server 2025 crashes at start about once in 41 starts when an arm64
// engine emulates amd64 (#5469), so a test that runs it runs only where the
// engine runs amd64 natively, as on CI.
const emulation = await SqlServer.emulation({ environment: process.env });

// A database of its own for one test, which keeps row versions for readers
// (elt-sqlserver README), and a data source of it for the reads of the test.
async function scratch() {
  const database = await sqlServer.database();
  const login: SqlServerLogin = {
    server: database.config.server,
    port: database.config.port,
    database: database.config.database,
    signIn: {
      kind: 'password',
      user: database.config.user,
      password: database.config.password,
    },
    trustServerCertificate: true,
  };
  // ROLLBACK IMMEDIATE ends every other session of the database, so the
  // change runs before any other session opens.
  const dataSource = new MssqlDataSource(database.config);
  await dataSource.query(
    `ALTER DATABASE [${database.database}] SET ALLOW_SNAPSHOT_ISOLATION ON; ALTER DATABASE [${database.database}] SET READ_COMMITTED_SNAPSHOT ON WITH ROLLBACK IMMEDIATE`,
    {},
  );
  // The warehouse, which a host applies before the first load.
  {
    await using host = connectDestination(new SqlServerDestination({ login }));
    await warehouse.apply(host, { rows: 'keep' });
  }
  return {
    login,
    dataSource,
    rows: (sql: string) => dataSource.query(sql, {}),
    // A login of the server with no permission in the database.
    newLogin: () => database.login(),
    async [Symbol.asyncDispose]() {
      await dataSource[Symbol.asyncDispose]();
      await database[Symbol.asyncDispose]();
    },
  };
}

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
  before = [],
  from,
  claimed = async () => {},
}: {
  readonly login: SqlServerLogin;
  readonly rows: () => readonly Task[];
  readonly model?: LetterModel;
  readonly language?: number;
  readonly vectors?: DiskAnn | 'none';
  // The views that the list has before the vectorizer.
  readonly before?: readonly View[];
  // Where the vectorizer reads the tasks, when not from the copy.
  readonly from?: View;
  // Called after each change of the lineage, with the dataset that it is for: the
  // first one of a member claims it, before its refresh.
  readonly claimed?: (dataset: string | undefined) => Promise<void>;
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
  class Watched extends SqlServerDestination {
    override lineage() {
      return new Proxy(super.lineage(), {
        get: (store, member) =>
          member === 'open'
            ? async () => {
                const open = await store.open();
                return {
                  read: (signal: AbortSignal | undefined) => open.read(signal),
                  change: async (
                    ...[next, signal]: Parameters<typeof open.change>
                  ) => {
                    let dataset: string | undefined;
                    await open.change((rows) => {
                      const changed = next(rows);
                      dataset = changed[0]?.dataset;
                      return changed;
                    }, signal);
                    await claimed(dataset);
                  },
                  [Symbol.asyncDispose]: () => open[Symbol.asyncDispose](),
                };
              }
            : (name: string) => store.key(name),
      });
    }
  }
  const destination = new Watched({ login });
  const target = destination.table('tasks');
  const vectorizer = new Vectorizer({
    ...(from === undefined ? { into: destination, from: target } : { from }),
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
    derived: [...before, vectorizer],
    admission: new SemaphoreSlim(1),
  });
  return { pipeline, vectorizer, destination };
}

// The store and the retrievers of @zukhruf/retrieval over the contract.
function retrieval(
  queryable: SqlServerQueryable,
  vectorizer: Vectorizer,
  model: LetterModel,
) {
  const store = new SqlServerPassageStore({
    queryable,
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

// The order of passages by id, by code units, as ids sort.
const byId = (a: { readonly id: string }, b: { readonly id: string }) =>
  a.id < b.id ? -1 : 1;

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
    await using database = await scratch();
    const model = new LetterModel();
    const { pipeline, vectorizer } = tasksPipeline({
      login: database.login,
      rows: () => [deploy, build, notes],
      model,
    });

    await pipeline.run();

    const { store, meaning, words } = retrieval(
      database.dataSource,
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
          .toSorted(byId)
          .map(({ id, metadata }) => [id, metadata['category']]),
      },
      {
        best: {
          id: 'a:0',
          source: 'a',
          seq: 0,
          start: 0,
          end: Array.from(text).length,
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
  'once a vectorizer was made, each of its members tells what it reads, and a view over its passages that is listed before it refreshes after it',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const { login } = database;
    const rows = () => [deploy];
    await tasksPipeline({ login, rows }).pipeline.run();
    const over = new View({
      into: new SqlServerDestination({ login }),
      name: 'passage_count',
      description: 'How many passages there are.',
      columns: { n: 'Number of passages.' },
      sql: 'SELECT count(*) AS n FROM docs_passages',
    });
    const { pipeline, vectorizer } = tasksPipeline({
      login,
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
      datasets: vectorizer.members.filter(
        ({ name }) => name === 'docs_passages',
      ),
    });
    const refreshed = await database.rows(
      'SELECT TOP (1) [dataset] FROM marts.derived_status ORDER BY [refreshed_at] DESC',
    );
    assert.deepEqual(
      refreshed.map((row) => ({ ...row })),
      [{ dataset: 'marts.passage_count' }],
    );
  },
);

test(
  'a vectorizer over a view that waits again keeps its passages and their vectors while it waits, and embeds nothing again once the view is back',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const { login } = database;
    const model = new LetterModel();
    let gone = true;
    const stream = (snapshot: () => readonly Task[]) => ({
      description: 'The tasks that the test gives.',
      jsonSchema: tasksSchema,
      primaryKey: ['name'] as const,
      snapshot,
    });
    const source = new IterableSource({
      identity: 'tasks',
      streams: {
        tasks: stream(() => [deploy, build]),
        extras: stream(() => {
          if (gone) throw new Error('the store is gone');
          return [notes];
        }),
      },
    });
    const destination = new SqlServerDestination({ login });
    // A new declaration of the view reads a table that no pass loaded yet.
    const reading = (condition: string) => {
      const view = new View({
        into: destination,
        name: 'chosen',
        description: 'The chosen tasks.',
        columns: {
          name: 'Name of the task.',
          title: 'Title of the task.',
          category: 'Kind of task.',
        },
        sql: `SELECT name, title, category FROM tasks ${condition}`,
      });
      return new Pipeline({
        clock: globalThis,
        history: new SqlServerSyncHistory({ login }),
        connections: [
          new Connection({
            name: 'tasks',
            source,
            destination,
            steps: [
              new Copy(source.streams.tasks, destination.table('tasks')),
              new Copy(source.streams.extras, destination.table('extras')),
            ],
          }),
        ],
        derived: [
          view,
          new Vectorizer({
            from: view,
            name: 'docs',
            description: 'The chosen tasks.',
            key: 'name',
            loading: { columns: ['title'] },
            chunking: sizes,
            embedding: { model, dimensions: 26, clock: globalThis },
            metadata: ['category'],
            indexing: { vectors: 'none' },
          }),
        ],
        admission: new SemaphoreSlim(1),
      });
    };
    const stored = async () => ({
      passages: (
        await database.rows(
          `SELECT p.[id], p.[category] FROM marts.docs_passages AS p JOIN marts.docs_passage_vectors AS v ON v.[id] = p.[id] ORDER BY p.[id]`,
        )
      ).map((row) => ({ ...row })),
      state: (
        await database.rows(
          `SELECT [state] FROM marts.derived_status WHERE [dataset] = N'marts.docs_passages'`,
        )
      )[0]?.state,
    });
    await assert.rejects(reading('').run(), PipelineError);
    const embedded = model.embedded.length;
    const joined = reading('WHERE EXISTS (SELECT 1 FROM extras)');

    await assert.rejects(joined.run(), PipelineError);
    const meanwhile = await stored();
    gone = false;
    await joined.run();

    const passages = [
      { id: 'a:0', category: 'ops' },
      { id: 'b:0', category: 'dev' },
    ];
    assert.deepEqual(
      {
        meanwhile,
        after: await stored(),
        embedded,
        again: model.embedded.length,
      },
      {
        meanwhile: { passages, state: 'waiting' },
        after: { passages, state: 'current' },
        embedded: 2,
        again: 2,
      },
    );
  },
);

test(
  'a reader that may only SELECT on the schema marts searches by keywords and by vectors, and may not read the tables of _warehouse',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const model = new LetterModel();
    const { pipeline, vectorizer } = tasksPipeline({
      login: database.login,
      rows: () => [deploy, build, notes],
      model,
    });
    await pipeline.run();
    await using login = await database.newLogin();
    await database.rows(`GRANT SELECT ON SCHEMA::marts TO [${login.user}]`);
    await using reader = new MssqlDataSource(login.config);

    const { meaning, words } = retrieval(reader, vectorizer, model);
    const text = 'Write the release notes\nNotes for the git tag';
    const {
      passages: [best],
    } = await meaning.retrieve(text, { topK: 1 });
    const denied = await reader
      .query('SELECT COUNT(*) AS [rows] FROM _warehouse.raw_tasks', {})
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
  },
);

test(
  'the sources a and A are two source rows, so a:0 and A:0 are two passages, each with its own text and metadata, under the case-insensitive collation of the database',
  { skip: emulation },
  async () => {
    await using database = await scratch();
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
      database.dataSource,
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
      result.passages.map(({ passage }): [string, string, unknown] => [
        passage.id,
        passage.text,
        passage.metadata['category'],
      ]);
    assert.deepEqual(
      {
        alpha: brief(await words().retrieve('alpha')),
        bravo: brief(await words().retrieve('bravo')),
        both: brief(await words().retrieve('words')).toSorted(([a], [b]) =>
          a < b ? -1 : 1,
        ),
        nearest: ids(await meaning.retrieve('bravo words', { topK: 1 })),
        stored: [...passages.values()]
          .toSorted(byId)
          .map(({ id, source, text }) => [id, source, text]),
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
    await using database = await scratch();
    let rows = [task('a', 'alpha first'), task('b', 'bravo first')];
    const model = new LetterModel();
    const { pipeline, vectorizer } = tasksPipeline({
      login: database.login,
      rows: () => rows,
      model,
    });
    const { words } = retrieval(database.dataSource, vectorizer, model);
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
    await using database = await scratch();
    const model = new LetterModel();
    // 449 characters, a colon and the seq 0: 451 characters.
    const long = 'k'.repeat(449);
    const { pipeline, vectorizer } = tasksPipeline({
      login: database.login,
      rows: () => [task(long, 'a long key'), task('b', 'a normal key')],
      model,
    });

    await pipeline.run();

    const { words } = retrieval(database.dataSource, vectorizer, model);
    const [failed] = await database.rows(
      `SELECT [status], [error] FROM marts.docs_chunks WHERE [source] = N'${long}'`,
    );
    assert.equal(failed?.status, 'failed');
    assert.match(String(failed.error), /up to 451 characters, more than 450/);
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
    await using database = await scratch();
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

    const { words } = retrieval(database.dataSource, german.vectorizer, model);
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
  'passages that share a text each have a vector under their own id in docs_passage_vectors, and the model embeds the text once',
  { skip: emulation },
  async () => {
    await using database = await scratch();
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

    const { meaning } = retrieval(database.dataSource, vectorizer, model);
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
    await using database = await scratch();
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

    const { meaning, words } = retrieval(
      database.dataSource,
      vectorizer,
      model,
    );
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
    await using database = await scratch();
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

    const { store, words } = retrieval(database.dataSource, vectorizer, model);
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
    await using database = await scratch();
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

    const { meaning } = retrieval(database.dataSource, next.vectorizer, after);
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
    await using database = await scratch();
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

    const { meaning } = retrieval(database.dataSource, vectorizer, model);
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
    await using database = await scratch();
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
    const { words } = retrieval(database.dataSource, vectorizer, model);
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
      await using database = await scratch();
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

      const { meaning, words } = retrieval(
        database.dataSource,
        vectorizer,
        model,
      );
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
    await using database = await scratch();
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

    const { meaning, words } = retrieval(
      database.dataSource,
      vectorizer,
      model,
    );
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
        signIn: { kind: 'password', user: 'none', password: 'none' },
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
      signIn: { kind: 'password', user: 'none', password: 'none' },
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
        signIn: { kind: 'password', user: 'none', password: 'none' },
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
      signIn: { kind: 'password', user: 'none', password: 'none' },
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
      signIn: { kind: 'password', user: 'none', password: 'none' },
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
  assert.deepEqual(
    [diskann, named],
    [{ vectors: 'diskann' }, { language: 'English' }],
  );
});

test(
  'a vectorizer below a view that fails is skipped by it with no call to the model, and its status view says skipped, also at the first run; it is up to date after the run that recovers the view',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const model = new LetterModel();
    let held = [task('a', 'fix git history')];
    const below = (title: string) => {
      const from = new View({
        into: new SqlServerDestination({ login: database.login }),
        name: 'task_texts',
        description: 'The text of each task.',
        columns: {
          name: 'Name of the task.',
          title: 'Title of the task.',
          body: 'What the task asks.',
          category: 'Kind of task.',
        },
        sql: `SELECT name, ${title} AS title, body, category FROM tasks`,
      });
      return tasksPipeline({
        login: database.login,
        rows: () => held,
        model,
        from,
        before: [from],
      }).pipeline;
    };
    const refused = { name: 'DerivedDatasetError', dataset: 'task_texts' };
    const read = async () => ({
      status: (await database.rows('SELECT state FROM marts.docs_status')).map(
        ({ state }) => state,
      ),
      skipped: (
        await database.rows(
          `SELECT dataset FROM marts.derived_status WHERE state = 'skipped' AND skipped_by = 'task_texts'`,
        )
      )
        .map(({ dataset }) => String(dataset))
        .toSorted(),
      embedded: [...model.embedded],
    });
    // A view of the host at the name of a base table of the vectorizer, which
    // stays until the table takes its place.
    await database.rows(
      "EXEC sys.sp_executesql N'CREATE VIEW marts.docs_passages AS SELECT 1 AS id'",
    );
    const passages = () =>
      database.rows(
        "SELECT RTRIM([type]) AS [type] FROM sys.objects WHERE [object_id] = OBJECT_ID(N'marts.docs_passages')",
      );

    await assert.rejects(below('no_such_column').run(), refused);
    const first = await read();
    const stood = await passages();
    await below('title').run();
    const made = await read();
    held = [task('a', 'fix git branches')];
    await assert.rejects(below('no_such_column').run(), refused);
    const later = await read();
    await below('title').run();

    const skipped = [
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
    assert.deepEqual(
      { stood, stands: await passages() },
      { stood: [{ type: 'V' }], stands: [{ type: 'U' }] },
    );
  },
);

test(
  'readDerivedStatus with of names what each member of a vectorizer reads',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const { login } = database;
    const { pipeline } = tasksPipeline({
      login,
      rows: () => [task('a', 'red car')],
    });

    await pipeline.run();

    const { complete, datasets } = await readDerivedStatus(login, {
      of: ['marts.docs_passages', 'marts.docs_passage_vectors'],
    });
    assert.equal(complete, true);
    assert.deepEqual(
      Object.fromEntries(
        datasets.map(({ dataset, reads }) => [dataset, reads]),
      ),
      {
        'marts.docs_chunks': ['marts.tasks'],
        'marts.docs_embeddings': ['marts.docs_passage_texts'],
        'marts.docs_passage_texts': ['marts.docs_chunks'],
        'marts.docs_passage_vectors': ['marts.docs_embeddings'],
        'marts.docs_passages': ['_warehouse.raw_tasks', 'marts.docs_chunks'],
      },
    );
  },
);

// The TakenError that run rejects with, below the failure of the composite.
async function refusedBy(run: Promise<unknown>) {
  const end = await run.then(
    () => undefined,
    (error: unknown) => error,
  );
  let cause = end;
  while (cause instanceof DerivedDatasetError) cause = cause.cause;
  assert.ok(cause instanceof TakenError, String(end));
  return cause;
}

test(
  'the passages that a run with another language takes after the claim of the older run keep the language, the rows and the status of the later run, and the older run rejects',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const { login } = database;
    const rows = () => [task('a', 'red car')];
    const left = async () =>
      Promise.all(
        [
          "SELECT [object_id], [language_id] FROM sys.fulltext_index_columns WHERE [object_id] = OBJECT_ID(N'marts.docs_passages')",
          'SELECT * FROM marts.docs_passages',
          "SELECT * FROM _warehouse.derived_status WHERE [dataset] = N'marts.docs_passages'",
        ].map(async (sql) =>
          (await database.rows(sql)).map((row) => ({ ...row })),
        ),
      );
    let taken: Awaited<ReturnType<typeof left>> | undefined;
    const { pipeline } = tasksPipeline({
      login,
      rows,
      claimed: async (dataset) => {
        if (dataset !== 'marts.docs_passages' || taken !== undefined) return;
        await tasksPipeline({ login, rows, language: 1031 }).pipeline.run();
        taken = await left();
      },
    });

    await refusedBy(pipeline.run());

    assert.equal(taken?.[0]?.[0]?.language_id, 1031);
    assert.deepEqual(await left(), taken);
  },
);

test(
  'a run makes no passage vectors once another definition took them after its claim, and rejects',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const { pipeline } = tasksPipeline({
      login: database.login,
      rows: () => [task('a', 'red car')],
      claimed: async (dataset) => {
        if (dataset === 'marts.docs_passage_vectors')
          await database.rows(
            "UPDATE _warehouse.derived_lineage SET [definition] = REPLICATE('0', 64), [claim] = 'another' WHERE [dataset] = N'marts.docs_passage_vectors'",
          );
      },
    });

    const { dataset } = await refusedBy(pipeline.run());

    assert.equal(dataset, 'docs_passage_vectors');
    assert.deepEqual(
      await database.rows(
        "SELECT [name] FROM sys.objects WHERE [object_id] = OBJECT_ID(N'marts.docs_passage_vectors')",
      ),
      [],
    );
  },
);

test(
  'a view that a later run declares at the name of the passages, and that takes them after the claim of a vectorizer, stays when that vectorizer refreshes again',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const { login } = database;
    await database.rows("CREATE VIEW marts.host AS SELECT N'a' AS id");
    const view = new View({
      into: new SqlServerDestination({ login }),
      name: 'docs_passages',
      description: 'Some passages.',
      columns: { id: 'Id of the passage.' },
      sql: 'SELECT id FROM marts.host',
    });
    let later: Promise<unknown> | undefined;
    const { pipeline } = tasksPipeline({
      login,
      rows: () => [task('a', 'red car')],
      claimed: async (dataset) => {
        if (dataset !== 'marts.docs_passages') return;
        later ??= new Pipeline<SqlServerTable>({
          clock: globalThis,
          history: new SqlServerSyncHistory({ login }),
          connections: [],
          derived: [view],
          admission: new SemaphoreSlim(1),
        }).run();
        await later;
      },
    });

    await refusedBy(pipeline.run());

    assert.deepEqual(
      (await database.rows('SELECT id FROM marts.docs_passages')).map(
        ({ id }) => id,
      ),
      ['a'],
    );
    assert.equal(
      (await readDerivedStatus(login, { of: ['marts.docs_passages'] }))
        .complete,
      true,
    );
  },
);

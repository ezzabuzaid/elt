# Recipe: Search the rows of a SQL Server table with Full-Text Search

**Use case.** A host loads a table into SQL Server and wants to search its rows by meaning and by words, with the retrievers of `@zukhruf/retrieval`. Those retrievers read a passage contract: the passages of each source row, the vector of each passage, and a keyword index. Without the vectorizer, the host must cut the passages, embed them, and keep a full-text index in step with each load itself.

**What you need.** A source, an `SqlServerDestination` and an `SqlServerSyncHistory` of [elt-sqlserver](../../../destinations/sqlserver/README.md), both with one login. A `Vectorizer` of `@eltjs/vectorizer/sqlserver`, and an AI SDK embedding model. The database must be SQL Server 2025 with Full-Text Search, and with `READ_COMMITTED_SNAPSHOT` and `ALLOW_SNAPSHOT_ISOLATION` on (elt-sqlserver README, "Load a stream into SQL Server").

## The steps

1. Start SQL Server 2025 with Full-Text Search, and make a database with row versioning on.
2. Declare a `Vectorizer` over the table of the copy. Give it the `key`, the `loading` columns, the `chunking` sizes, the `embedding` model and the `metadata` columns.
3. Run the pipeline with the vectorizer in `derived`.
4. Give the names of `vectorizer.contract` to `SqlServerPassageStore`, `SqlServerPassageVectors` and `SqlServerKeywordIndex`, and search.

## Start the server

The image of Microsoft has no Full-Text Search. These commands add the package `mssql-server-fts` of the same server version, as `new SqlServer({ image, fullTextSearch: true })` of `@zukhruf/testing` does for the tests (`src/sqlserver.test.ts`). SQL Server 2025 runs only where Docker runs amd64 natively. Where an arm64 engine emulates amd64, as on a Mac, the server can crash at start (#5469).

```sh
docker pull --platform linux/amd64 mcr.microsoft.com/mssql/server:2025-latest
version=$(docker inspect --format '{{index .Config.Labels "com.microsoft.version"}}' mcr.microsoft.com/mssql/server:2025-latest)
docker build --platform linux/amd64 -t sqlserver-fts --build-arg SERVER_VERSION="$version" - <<'EOF'
FROM mcr.microsoft.com/mssql/server:2025-latest
ARG SERVER_VERSION
USER root
RUN set -eux; \
    . /etc/os-release; \
    wget -qO /etc/apt/keyrings/microsoft.asc https://packages.microsoft.com/keys/microsoft.asc; \
    echo "deb [arch=amd64 signed-by=/etc/apt/keyrings/microsoft.asc] https://packages.microsoft.com/ubuntu/${VERSION_ID}/mssql-server-2025 ${VERSION_CODENAME} main" > /etc/apt/sources.list.d/mssql-server.list; \
    apt-get update; \
    cd /tmp; \
    apt-get download "mssql-server-fts=${SERVER_VERSION}-*"; \
    dpkg --ignore-depends=mssql-server -i mssql-server-fts_*.deb; \
    rm -f mssql-server-fts_*.deb /etc/apt/sources.list.d/mssql-server.list; \
    rm -rf /var/lib/apt/lists/*
USER mssql
EOF
docker run -d --name tasks-sqlserver -p 127.0.0.1:1433:1433 -e ACCEPT_EULA=Y -e 'MSSQL_SA_PASSWORD=StrongP@ssw0rd123!' -e MSSQL_PID=Express sqlserver-fts
until docker exec tasks-sqlserver /opt/mssql-tools18/bin/sqlcmd -C -S localhost -U sa -P 'StrongP@ssw0rd123!' -Q 'SELECT 1' >/dev/null 2>&1; do sleep 3; done
docker exec tasks-sqlserver /opt/mssql-tools18/bin/sqlcmd -C -S localhost -U sa -P 'StrongP@ssw0rd123!' \
  -Q "CREATE DATABASE tasks; ALTER DATABASE tasks SET ALLOW_SNAPSHOT_ISOLATION ON; ALTER DATABASE tasks SET READ_COMMITTED_SNAPSHOT ON"
```

## The program

The program loads three tasks that it holds, through an `IterableSource`, and declares a `Vectorizer` over their table. Then it searches the passages by meaning and by words, widens the best passage with `ContextWindow`, and reads the status view. These are the tasks and the calls of the SQLite program of the [README](../../README.md#search-the-rows-of-a-table). The program reads the ADO.NET connection string from `SQLSERVER_LOGIN`. Run it from `packages/vectorizer` after `npx nx build vectorizer`, with `SQLSERVER_LOGIN='Server=localhost,1433;Database=tasks;User Id=sa;Password=StrongP@ssw0rd123!;TrustServerCertificate=true' node search-sql-server-tasks.ts`.

```ts title="search-sql-server-tasks.ts"
import type {
  EmbeddingModelV4,
  EmbeddingModelV4CallOptions,
  EmbeddingModelV4Result,
} from '@ai-sdk/provider';
import { SemaphoreSlim } from '@zukhruf/async';
import { ContextWindow, FusionRetriever } from '@zukhruf/retrieval';
import {
  ContainsAll,
  ExactSearch,
  SqlServerEmbeddingRetriever,
  SqlServerKeywordIndex,
  SqlServerKeywordRetriever,
  SqlServerPassageStore,
  SqlServerPassageVectors,
  type SqlServerSession,
} from '@zukhruf/retrieval/sqlserver';
import { countTokens } from 'gpt-tokenizer/encoding/cl100k_base';
import mssql from 'mssql';

import { Connection, Copy, IterableSource, Pipeline } from '@eltjs/elt';
import {
  SqlServerDestination,
  SqlServerSyncHistory,
  connectDestination,
  sqlServerSession,
  warehouse,
} from '@eltjs/elt-sqlserver';
import { Vectorizer } from '@eltjs/vectorizer/sqlserver';

// A local embedding model with no network: the vector of a text counts each
// letter a to z. Give your own AI SDK embedding model in its place.
class LetterModel implements EmbeddingModelV4 {
  readonly specificationVersion = 'v4';
  readonly provider = 'recipe';
  readonly modelId = 'letters';
  readonly maxEmbeddingsPerCall = undefined;
  readonly supportsParallelCalls = true;

  async doEmbed({
    values,
  }: EmbeddingModelV4CallOptions): Promise<EmbeddingModelV4Result> {
    return {
      embeddings: values.map((text) =>
        Array.from(
          { length: 26 },
          (_, letter) =>
            [...text.toLowerCase()].filter(
              (character) => character.charCodeAt(0) - 97 === letter,
            ).length,
        ),
      ),
      warnings: [],
    };
  }
}

const tasks = [
  {
    name: 'fix-git',
    title: 'Fix a broken git history',
    body: 'A rebase went wrong and two commits are lost. Find them in the reflog and put them back on main.',
    category: 'software-engineering',
  },
  {
    name: 'train-fasttext',
    title: 'Train a fastText model',
    body: 'Train a text classifier on the reviews in the data folder, and save a model of less than 150 MB.',
    category: 'model-training',
  },
  {
    name: 'git-multibranch',
    title: 'Deploy two git branches',
    body: 'Set up a git server where a push to main or dev deploys that branch to its own web folder.',
    category: 'system-administration',
  },
];

// An ADO.NET connection string, such as
// Server=localhost,1433;Database=tasks;User Id=sa;Password=…;TrustServerCertificate=true
const login = process.env.SQLSERVER_LOGIN!;
const model = new LetterModel();
const source = new IterableSource({
  identity: 'terminal-bench',
  streams: {
    tasks: {
      description: 'The tasks of Terminal-Bench 2.',
      jsonSchema: {
        type: 'object',
        description: 'A task.',
        properties: {
          name: { type: 'string', description: 'The name of the task.' },
          title: { type: 'string', description: 'Its title.' },
          body: { type: 'string', description: 'What it asks.' },
          category: { type: 'string', description: 'Its category.' },
        },
        required: ['name', 'title', 'body', 'category'],
      },
      primaryKey: ['name'],
      snapshot: () => tasks,
    },
  },
});
const destination = new SqlServerDestination({ login });
// The host applies the warehouse before the first pass.
{
  await using connection = await connectDestination(destination, globalThis);
  await warehouse.apply(sqlServerSession(connection), { rows: 'keep' });
}
const table = destination.table('tasks');
const vectorizer = new Vectorizer({
  into: destination,
  from: table,
  name: 'docs',
  description: 'The tasks of Terminal-Bench 2.',
  key: 'name',
  loading: { columns: ['title', 'body'] },
  chunking: {
    tokenizer: { name: 'cl100k_base', count: countTokens },
    maxTokens: 16,
    overlapTokens: 0,
  },
  embedding: { model, dimensions: 26, clock: globalThis },
  metadata: ['category'],
  keywords: { language: 1033 },
  indexing: { vectors: 'none' },
});

await new Pipeline({
  clock: globalThis,
  history: new SqlServerSyncHistory({ login }),
  connections: [
    new Connection({
      name: 'terminal-bench',
      source,
      destination,
      steps: [
        new Copy(source.streams.tasks, table, {
          syncMode: 'full_refresh',
          destinationSyncMode: 'overwrite_dedup',
        }),
      ],
    }),
  ],
  derived: [vectorizer],
  admission: new SemaphoreSlim(1),
}).run();

// The retrievers send their SQL through a session that the host writes over
// its own driver, here mssql.
const pool = await new mssql.ConnectionPool(login).connect();
try {
  const session: SqlServerSession = {
    query: async (sql, parameters) => {
      const request = pool.request();
      for (const [name, value] of Object.entries(parameters))
        request.input(name, value);
      return (await request.query(sql)).recordset ?? [];
    },
  };
  const store = new SqlServerPassageStore({
    session,
    schema: vectorizer.contract.schema,
    passages: vectorizer.contract.passages,
    metadata: (columns) => columns,
  });
  const meaning = new SqlServerEmbeddingRetriever({
    model,
    search: new ExactSearch(
      new SqlServerPassageVectors({
        store,
        table: vectorizer.contract.vectors,
      }),
    ),
  });
  const words = new SqlServerKeywordRetriever({
    matching: new ContainsAll(
      new SqlServerKeywordIndex({ store, ...vectorizer.contract.index }),
    ),
  });
  const search = new FusionRetriever({
    retrievers: {
      meaning: { retriever: meaning },
      words: { retriever: words },
    },
  });

  const { passages } = await search.retrieve('deploy git branches', {
    topK: 3,
  });
  for (const { passage, score } of passages)
    console.log(passage.id, passage.metadata['category'], score.toFixed(4));

  const [widened] = await new ContextWindow({
    store,
    windowSize: 5,
  }).postprocess(passages, 'deploy git branches');
  console.log(JSON.stringify(widened?.passage.text));

  const status = await pool.request().query('SELECT * FROM marts.docs_status');
  console.log({ ...status.recordset[0] });
} finally {
  await pool.close();
}
```

Output, from a run on SQL Server 2025 (RTM-CU11, Developer Edition) in Docker on an amd64 engine, with `@zukhruf/retrieval` 0.8.313:

```
git-multibranch:0 system-administration 0.0328
git-multibranch:1 system-administration 0.0161
fix-git:2 software-engineering 0.0159
"Deploy two git branches\nSet up a git server where a push to main or dev deploys that branch to its own web folder."
{
  state: 'current',
  as_of: 2026-12-02T14:12:26.039Z,
  pending_sources: '0',
  pending_vectors: '0',
  failed_sources: '0',
  failed_vectors: '0',
  pending_files: '0',
  failed_files: '0'
}
```

## Why it works

- **The calls are those of SQLite and Postgres.** The SQLite and Postgres programs of the [README](../../README.md) search the same tasks with the same retrievers. One `Vectorizer` declaration writes one passage contract on each engine ([ADR 0001](../adr/0001-the-vectorizer-writes-the-passage-contract-of-zukhruf-retrieval-one-subpath-per-engine.md)).
- **The keyword search finds only the passages that hold every word**, because the program gives `SqlServerKeywordRetriever` a `ContainsAll`. A `FreeText` gives `FREETEXTTABLE`, which takes the text whole, adds the inflections of its words and ranks with BM25 (README, "Search in SQL Server").
- **The keyword search finds each passage right after `run()`.** A run ends only when the full-text index holds its passages: the passages are `current` only when SQL Server shows no population that runs and no change that waits (`TableFulltextPopulateStatus` and `TableFulltextPendingChanges` in `src/sqlserver/passages.ts`).
- **`ContextWindow` gives the whole text of the source row.** The passages of a source row tile its text, so the two passages of `git-multibranch` merge with no gap.
- **The counts of `docs_status` are text.** mssql reads a `bigint` as a string, as postgres.js does.

## Things to know

- **The host applies the warehouse before the first pass.** `warehouse.apply(sqlServerSession(connection), { rows: 'keep' })` of elt-sqlserver makes `_warehouse`, `marts` and their fixed tables. A load and a refresh only check them, and throw `SchemaDriftError` when one is missing or stale ([elt-sqlserver](../../../destinations/sqlserver/README.md#the-warehouse)).
- **`vectorizer.contract` is `{ schema: 'marts', passages, vectors, index: { table } }`.** These are the options of `SqlServerPassageStore`, `SqlServerPassageVectors` (`table: vectors`) and `SqlServerKeywordIndex` (README, "Search in SQL Server").
- **The passages are a base table in `marts`.** `marts.docs_passages` has the id, source, seq, offsets and text of each passage and the metadata columns, and a full-text index on `text` with `STOPLIST = OFF`, `CHANGE_TRACKING AUTO` and the language of `keywords.language`, an LCID: 1033 (English) when absent. So `contract.index.table` is `contract.passages`, and `CONTAINSTABLE` reads this table, not a view ([ADR 0002](../adr/0002-the-keyword-index-is-a-member-that-keeps-a-keywords-table-and-its-full-text-index-in-step.md), [ADR 0003](../adr/0003-the-vectors-are-keyed-by-passage-id-and-the-embedding-reuses-a-stored-vector-of-the-same-text.md)).
- **A reader needs only `SELECT` on `marts`.** With `GRANT SELECT ON SCHEMA::marts`, a reader searches by keywords and by vectors, and may not read the tables of `_warehouse` (`src/sqlserver.test.ts`).
- **A search compares every vector unless `indexing` declares `diskAnn()`.** `indexing: { vectors }` is `'none'` when absent, and `ExactSearch` uses `VECTOR_DISTANCE`. `indexing: { vectors: diskAnn() }`, with `diskAnn()` of elt-sqlserver, puts a DiskANN index with the cosine metric on the base table `marts.docs_passage_vectors`, which `ApproximateSearch` of `@zukhruf/retrieval` reads. Only Azure SQL Database, SQL database in Fabric and Azure SQL Managed Instance on the Always-up-to-date policy have that index. SQL Server 2025, the server of this recipe, refuses it (error 343, or 42217 with `PREVIEW_FEATURES` on), and the refresh of `docs_passage_vectors` fails with a `SqlServerSetupError` of failure type `config` (README, "Search in SQL Server").
- **A passage id has at most 450 characters**, the most that a full-text key of SQL Server holds. A source row whose passage ids are longer is a rule failure of its own, and the other rows go on (README, "Search in SQL Server").

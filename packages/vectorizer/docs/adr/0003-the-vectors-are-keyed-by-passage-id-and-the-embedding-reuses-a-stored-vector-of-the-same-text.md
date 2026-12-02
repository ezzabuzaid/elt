# The vectors are keyed by passage id, and the embedding reuses a stored vector of the same text

Status: Accepted 2026-12-02 (backlog #6866, commit C3a for SQLite, C3b for Postgres, C3c for SQL Server).

Decision-makers: the session of zukhruf #5475 decided from the paper and the probes of #6866; Ezz delegated the design ("I don't care how much code we change or long it takes. I need proper design with no backward compatibility. be ruthless", 2026-12-01).

Until now the vectorizer embedded each part text once by keying its vectors by part hash: `<name>_chunk_texts` gave the text of each part by its part hash, the computed dataset `<name>_chunk_vectors` kept one vector for each hash, and the view `<name>_passage_vectors` joined the parts to those vectors by part hash to give each passage its vector ([ADR 0001](./0001-the-vectorizer-writes-the-passage-contract-of-zukhruf-retrieval-one-subpath-per-engine.md)). The storage layout did two jobs: it named the vector of a passage, and it saved the calls of the model for a text that several passages share.

A vector index reads a relation keyed by the thing it finds. The DiskANN index of SQL Server is built on a base table, and `ApproximateSearch` of `@zukhruf/retrieval` reads the vectors keyed by passage id (zukhruf #5475). A join by part hash between the index and the passages gives the index rows that are not passages, so the vectors cannot keep that layout. The second job does not need the layout: elt ADR 0039 makes a computed dataset reuse a stored output for every key with the same input hash and rule identity, as LlamaIndex's `IngestionCache` keys an output by the hash of its input and its transformation.

## Decision

On every engine the vectors are a relation keyed by passage id, and the `Embedding` rule saves the calls for a shared text through elt's reuse across keys, not through the layout. For a vectorizer named `docs`:

| Member                 | Kind                          | What it holds                                                                              |
| ---------------------- | ----------------------------- | ------------------------------------------------------------------------------------------ |
| `docs_passage_texts`   | view                          | `id` and `text` of each passage, read from the parts; `id` is `source \|\| ':' \|\| seq`   |
| `docs_embeddings`      | computed dataset, `Embedding` | the vector of each passage, keyed by passage id, with its status, failures and history     |
| `docs_passage_vectors` | view                          | `id`, `vector` and `rule AS model` of the computed rows of `docs_embeddings`, with no join |

The id of a passage text is the formula of the keyword index, so a vector and its passage have one id. Two passages with one text have two rows in `docs_embeddings`, and the model embeds the text once: in one refresh the due keys of one address share one computation, and in a later refresh a new key takes the stored vector of its address (elt ADR 0039). A failed vector is never reused, so each passage of a failed text counts in `failed_vectors`.

The status view reads the counts of `docs_embeddings`: `pending_vectors` counts the passages that wait for their vectors, and `failed_vectors` the passages whose vectors failed.

Where the relation is a base table depends on the engine:

- **SQLite.** `docs_passage_vectors` is a view over `docs_embeddings`. SQLite has no vector index, so the vectorizer has no `indexing` option, and a search reads every vector.
- **Postgres.** `docs_passage_vectors` is a view over `_warehouse.raw_docs_embeddings`, the table of `docs_embeddings`: `SELECT "id" COLLATE "C" AS "id", "vector", "rule" AS "model" ... WHERE "status" = 'computed'`. The HNSW index of `indexing: { vectors }` (`hnsw()` when absent) is an index of the computed dataset `docs_embeddings` on its `vector` column. The view reads one table with no join, so Postgres inlines it into the query of `PgvectorEmbeddingRetriever`, and the HNSW index orders the rows; the join to the passages then finds each one by the primary key of the keywords table, whose `id` is also `COLLATE "C"`. The id of `docs_passage_texts` is `(source || ':' || seq) COLLATE "C"`.
- **SQL Server.** `docs_passage_vectors` is a base table in `marts`: `id NVARCHAR(450) COLLATE Latin1_General_100_BIN2` (its primary key), `vector VECTOR(n)`, `model NVARCHAR(400)` and `committed_in BIGINT`. Its member, `PassageVectors`, writes it in one `MERGE` from the computed rows of `_warehouse.raw_docs_embeddings`: it updates the row of a passage whose embedding a later commit wrote or whose model changed, inserts a new one, and deletes one with no computed embedding. A DiskANN index lives only on a base table, so SQL Server keeps a second copy of each vector. `indexing: { vectors }` is `diskAnn()` of elt-sqlserver or `'none'`, `'none'` when absent. `TableIndexes` of elt-sqlserver keeps the index, and the member makes it with the table, before its rows: an index made on an empty table builds its graph as the rows come, and a search meanwhile gives the answers of an exact one (probe P-E). SQL Server 2025 refuses the index, with error 343, or 42217 with `PREVIEW_FEATURES` on (probe P-B), and the refresh fails with a `SqlServerSetupError` of failure type `config`. The passages are a base table too, `docs_passages`, which also holds the keywords: a view that computes the id and joins the parts to the source rows cost about 1.2 s for each search (probe P-C), and a search joins its matches to a base table keyed by id with a seek. In a one-off run on Azure SQL Database on 2026-12-02, the member built the DiskANN index, and a `MERGE` after it updated and deleted rows.

## Considered Options

- **Keep the vectors keyed by part hash, and join them to the passages.** A vector index on the vectors by hash finds hashes, not passages: an approximate search would count its nearest rows before the join and the filter, and a base table keyed by hash cannot be read as passage vectors.
- **A base table of passage vectors on every engine.** SQLite has no vector index to keep on it, and Postgres inlines a view and uses the HNSW index of the computed dataset. A second copy of each vector pays storage and a merge for no reader on those engines; SQL Server needs it because its index lives on a base table in `marts`.
- **Deduplicate the texts in the view with `DISTINCT`.** The vector of a passage then needs a join back to its passage again, which is the layout this decision removes.

## Consequences

- `docs_chunk_texts` and `docs_chunk_vectors` are gone. A host that read them reads `docs_passage_texts` and `docs_embeddings`. Stored data is rebuilt by the next run.
- The contract value and the columns of `docs_passage_vectors` stay, so `SqliteEmbeddingRetriever` and `PgvectorEmbeddingRetriever` read the vectors unchanged.
- On Postgres the HNSW index moves from `_warehouse.raw_docs_chunk_vectors` to `_warehouse.raw_docs_embeddings`; the next run makes it with the new table.
- `docs_embeddings` holds one row for each passage, not one for each text, so a text shared by many passages takes one row for each of them.

## Confirmation

The tests of `src/sqlite.test.ts` and `src/postgresql.test.ts`, through a real `Pipeline` and a real SQLite file or Postgres database, read back through `@zukhruf/retrieval`:

- "passages that share a text each have a vector under their own id, and the model embeds the text once": three rows, two of one text, give three vectors `a:0`, `b:0`, `c:0` and two calls of the model.
- "a row that a later run adds with a text the vectorizer embedded before gets its vector with no call of the model".
- "the status view counts the passages whose vectors the model refused, each passage of a shared text too": three passages of two texts count 3.
- "a row that the host stops giving leaves the passages, the keywords, the vectors and the embeddings".
- On SQL Server, the tests of `src/sqlserver.test.ts` with SQL Server 2025 and Full-Text Search: "passages that share a text each have a vector under their own id in docs_passage_vectors, and the model embeds the text once"; "a row that the host stops giving leaves the passages, the keyword search, the embeddings and the passage vectors, and the vector of a row that shared its text stays"; "another model embeds each passage again, and docs_passage_vectors gives each passage the vector and the identity of the new model"; "a passage whose text a later run changes gets the vector of its new text in docs_passage_vectors, under the same model"; and "a DiskANN index of the vectors fails the passage vectors on SQL Server 2025 with a SqlServerSetupError of failure type config that names indexing none, and the passages and the keyword search stay".
- On Postgres, "the vectors have an HNSW index with vector_cosine_ops when the vectorizer declares no indexing" reads the index on `_warehouse.raw_docs_embeddings`, and "with indexing none the vectors have no vector index" reads none there; "a vector search through the vectors view reads the computed embeddings in the order of their HNSW index" shows in the plan of `PgvectorEmbeddingRetriever`'s statement an `Index Scan using ix_elt_… on raw_docs_embeddings` with the filter `status = 'computed'`.
- An EXPLAIN ANALYZE probe on Postgres 18 with pgvector (20,010 passages, C3b) gave that plan with the planner's defaults, as the old layout did; on 300 passages the planner read the embeddings in full with a hash join (1.4 ms), where the old layout still used its index.

The write-test mutation prover broke the code in memory, and each test caught its mutant: an id of the passage texts that is the text (no vector reaches a passage), one vector for every passage, a vectors view that also shows failed rows, a status that reads the counts of the chunks, a refresh that groups no keys by address (the shared text embedded twice), a refresh that reuses no stored output (the later row embedded again), a failure marked only on the first key of an address (`failed_vectors` 2, not 3), embeddings of gone passages that stay, and the old member names `docs_chunk_texts` and `docs_chunk_vectors`. On Postgres (C3b) it caught the same kinds of break, an index left off `docs_embeddings`, an index made under `'none'`, and a vectors view that Postgres cannot inline (`OFFSET 0`, `DISTINCT`) or that drops its status filter. On SQL Server (C3c) it caught each of its 20 mutants.

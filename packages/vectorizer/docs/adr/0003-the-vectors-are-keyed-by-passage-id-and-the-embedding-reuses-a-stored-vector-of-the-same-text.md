# The vectors are keyed by passage id, and the embedding reuses a stored vector of the same text

Status: Accepted 2026-12-02 (backlog #6866, commit C3a).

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

## Considered Options

- **Keep the vectors keyed by part hash, and join them to the passages.** A vector index on the vectors by hash finds hashes, not passages: an approximate search would count its nearest rows before the join and the filter, and a base table keyed by hash cannot be read as passage vectors.
- **A base table of passage vectors on every engine.** SQLite has no vector index to keep on it, and Postgres inlines a view and uses the HNSW index of the computed dataset. A second copy of each vector pays storage and a merge for no reader on those engines; SQL Server needs it because its index lives on a base table in `marts`.
- **Deduplicate the texts in the view with `DISTINCT`.** The vector of a passage then needs a join back to its passage again, which is the layout this decision removes.

## Consequences

- `docs_chunk_texts` and `docs_chunk_vectors` are gone. A host that read them reads `docs_passage_texts` and `docs_embeddings`. Stored data is rebuilt by the next run.
- The contract value `{ passages, vectors, index }` and the columns of `docs_passage_vectors` stay, so `SqliteEmbeddingRetriever` reads the vectors unchanged.
- `docs_embeddings` holds one row for each passage, not one for each text, so a text shared by many passages takes one row for each of them.

## Confirmation

The tests of `src/sqlite.test.ts`, through a real `Pipeline` and a real SQLite file, read back through `@zukhruf/retrieval`:

- "passages that share a text each have a vector under their own id, and the model embeds the text once": three rows, two of one text, give three vectors `a:0`, `b:0`, `c:0` and two calls of the model.
- "a row that a later run adds with a text the vectorizer embedded before gets its vector with no call of the model".
- "the status view counts the passages whose vectors the model refused, each passage of a shared text too": three passages of two texts count 3.
- "a row that the host stops giving leaves the passages, the keywords, the vectors and the embeddings".

The write-test mutation prover broke the code in memory, and each test caught its mutant: an id of the passage texts that is the text (no vector reaches a passage), one vector for every passage, a vectors view that also shows failed rows, a status that reads the counts of the chunks, a refresh that groups no keys by address (the shared text embedded twice), a refresh that reuses no stored output (the later row embedded again), a failure marked only on the first key of an address (`failed_vectors` 2, not 3), embeddings of gone passages that stay, and the old member names `docs_chunk_texts` and `docs_chunk_vectors`.

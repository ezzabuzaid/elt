# A vector index is kept on a base table in marts by its owner

Status: Accepted 2026-12-02 (backlog #6866).

Status note, 2026-12-04: since `@zukhruf/schema-drift` 0.8.336 (S2, zukhruf #7069, taken in elt 67f75171), the apply of a declaration drops each object that the declaration's name owns in the ledger and no longer names; under rows `'keep'` it refuses a table that holds rows. So the sentence in Consequences, "The destination drops no relation that a declaration stops naming", holds only for an object that the ledger records no owner for. A function `marts.<name>_nearest` that an older release made is such an object: `TableIndexes` made it at run time, not the warehouse declaration, so it still stays until a person drops it.

Decision-makers: Ezz, who ruled on 2026-12-01 that the retriever of `@zukhruf/retrieval` is the one search API and that `marts.<name>_nearest` goes ("I don't care how much code we change or long it takes. I need proper design with no backward compatibility. be ruthless"); the zukhruf session b993136b, which chose the shape from the probes P-A to P-E of #6866.

[ADR 0014](./0014-each-vector-index-has-a-search-function-in-marts.md) gave each vector index of a computed dataset a search function, `marts.<name>_nearest(@query, @k)`, over the raw table in `_warehouse`. The search of #5475 showed four faults of that function (#6866, ruling of 2026-12-01):

- It takes no filter. `TOP (@k)` counts the nearest rows before the reader's `WHERE`, so a filter can leave 0 rows.
- It does not know the model. A row of another model is a candidate too.
- It is a second search API beside the retriever of `@zukhruf/retrieval`, which reads the passage vectors of a vectorizer.
- SQL Server 2025 parses no `TOP … WITH APPROXIMATE` (error 102), so the function exists only on Azure SQL.

Without the function, a vector index on a table of `_warehouse` has no reader: readers read only `marts`, and `VECTOR_SEARCH` uses an index only when its `TABLE` is a base table, not the reader view ([ADR 0013](./0013-a-computed-dataset-declares-its-indexes-and-the-destination-reconciles-them.md), Azure probe). A reader with `SELECT` on `marts` only can run `VECTOR_SEARCH` on a base table in `marts` (#6866, probe P-D). Azure SQL makes a DiskANN index on a base table in `marts` keyed by `NVARCHAR(450)` with a binary collation, and a `MERGE` after the index works (#6866, probe P-A). The keyword index of the vectorizer is already a base table in `marts` that its owner keeps, because `CONTAINSTABLE` refuses a view (vectorizer ADR 0002).

## Decision

- The destination makes no search function. `TableIndexes` loses the search, its definition check through `OBJECT_DEFINITION`, its descriptions, and the names that `validate` refused.
- `ComputedDataset` declares only nonclustered indexes, on its raw table (`indexes`) and on its parts table (`partIndexes`). `SqlServerIndex` is now the nonclustered variant of `DatasetIndex` only, so a vector index there does not compile.
- The package exports `TableIndexes`, `SqlServerTableIndex` and `diskAnn()`. The owner of a base table of its own, such as a member of a vectorizer that keeps the passage vectors in `marts`, declares its indexes there and calls `reconcile` with its connection. A vector index is `{ type: 'vector', column, metric, build: diskAnn() }`, as elt-postgresql declares `build: hnsw()`. `diskAnn()` takes no options, because SQL Server has no options for the build of a DiskANN index.
- `TableIndexes` takes `owner`, the name that each refusal gives, such as `Computed dataset docs`.
- `marts.catalog` lists no function: none is left. It lists the views of `marts`, and, since 2026-12-02 (#6866), the base tables that owners keep there, such as the passages and passage vectors of a vectorizer, each with its columns; `kind` is `view`, `table` or `column`.
- A second vector index on one table, and a key named `distance`, are no longer refused: both rules served only the function.

## Considered Options

- **Keep the function and add a filter and the model to it.** The filter would have to be in the function's signature, so each new filter changes the function of every host. The retriever already takes the filter and the model.
- **Keep a vector index on the raw table of a computed dataset, with no function.** No reader of `marts` can search it, and an index that no reader uses is an illegal state.
- **A vector index on the reader view.** SQL Server makes no index on a view that is not schema-bound, and `VECTOR_SEARCH` refuses a view.
- **The owner of a base table in `marts` keeps its vector index, through `TableIndexes`.** This option was selected. It is the way the keyword index went (vectorizer ADR 0002).

## Consequences

- A host that declared a vector index on a `ComputedDataset` does not compile. datahub's `staff_passage_vectors` and `proposal_passage_vectors` declare one and call `marts.<name>_nearest`; datahub #5893 moves their search onto the retriever and the vectorizer before it takes this release.
- A function `marts.<name>_nearest` that an older release made stays in the database until a person drops it. The destination drops no relation that a declaration stops naming.
- The vectorizer's own base table in `marts` with its DiskANN index comes in elt #6866 C3.
- SQL Server 2025 in Docker makes a DiskANN index only with `PREVIEW_FEATURES` on, on a table whose clustered key is one `int` column (error 42217), and over at least 100 vectors (error 42266). A table with the index then refuses each write (error 42231). The tests of `TableIndexes` make such a table by hand.

## Confirmation

- The type tests in `src/computed-dataset.test.ts` and `src/computed-parts.test.ts` declare a vector index on `indexes` and `partIndexes` under `@ts-expect-error`.
- `src/computed-dataset.test.ts` makes a DiskANN index with its metric through `TableIndexes` on a base table of `marts` in SQL Server 2025 in Docker, reads it in `sys.vector_indexes`, and drops it when the declaration no longer has it.
- The probes P-A, P-D and P-E on Azure SQL Database: #6866, files in `~/.claude/scratch/v3-5475/elt/`.

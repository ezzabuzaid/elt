# The statement limit of a cursor fetch, copied

postgres.js does not count `query_timeout` for a cursor, so each read with `.cursor(n)` bounds each fetch itself: a timer on the pipeline clock aborts the query's signal once one fetch takes longer than the statement limit, and the time between fetches does not count ([ADR 0019](./adr/0019-a-statement-ends-within-a-time-limit-so-a-silent-network-path-fails-the-pass.md)).

Two places read with a cursor, so the bound is copied, not extracted. The Rule of Three counts places: a third cursor read is the time to extract it (backlog item with the event "a third consumer").

| Source                                                            | Copy                                                             | What differs                                                                                                                                                                                                                                                                                                            |
| ----------------------------------------------------------------- | ---------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `postgres-writer.ts`, `values`: the values of a stored-file field | `computed-dataset.ts`, `#read`: the inputs of a computed dataset | The writer yields each row to its caller between fetches; the dataset's rule reads the rows between fetches. Neither wait counts. Each read also stops with the signal of its load's owner (`AbortSignal.any` of it and the fetch timer, elt ADR 0050): the writer's with the pass's, the dataset's with the refresh's. |

Until the extraction, a fix of one copy is made in both, and the commit names both files.

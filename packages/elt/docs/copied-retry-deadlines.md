# Code copied: the retry deadlines of a watch

A watch loads a stream again after its copy failed, on a back-off (ADR 0011, ADR 0042): after a transient failure with no limit, and after a system one until 5 in a row (ADR 0043). Since ADR 0043, `DerivedRefreshes` tries a derived dataset again after a transient failure on the same back-off. It keeps its own copy of the watch's bookkeeping of those retries, and does not share it with the watch yet.

The reason is the Rule of Three. It counts places, not files. The bookkeeping is in two places: the watch and `DerivedRefreshes`. When a third place needs it, one retry schedule replaces the copies. The count says when, never the shape: the schedule is designed from the leading tools and the copies are forced onto it. Until then, a fix in one copy is made in the other copy too, and the commit names both files. This note is the input for that step.

Paths are in `packages/elt/src/core`. Line numbers are those of the commit that adds this note.

## What is copied

**`Pipeline.#watch` in `pipeline.ts` → `DerivedRefreshes` in `derived-refreshes.ts`.**

| Part                                                                                                                                       | Watch (`pipeline.ts`) | Copy (`derived-refreshes.ts`)                  |
| ------------------------------------------------------------------------------------------------------------------------------------------ | --------------------- | ---------------------------------------------- |
| A map of each thing whose last try failed: how many times in a row, and the deadline on `clock.performance.now()` of its next try          | `retries`, :399-407   | `#failures`, `#retryAt`                        |
| One deadline for the things that one try failed together, keyed by how many times in a row each failed (`retryAt`), so they retry together | :621-625              | `#refresh`, `retryAt`                          |
| `inARow`, the failures in a row so far plus this one                                                                                       | :633                  | `#fail`, `inARow`                              |
| The limit: a retry only while the failures that it counts are below it; else the run of retries ends                                       | :644                  | `#fail`                                        |
| The deadline: `retryAt.get(inARow) ?? now + backoff.duration(inARow - 1)`, then `retryAt.set(inARow, at)`                                  | :646-650              | `#fail`                                        |
| A success, another type of failure or the limit deletes the entry                                                                          | :651                  | `#refresh`, `#fail`                            |
| The next wait ends at the smallest deadline: `Math.min(...[...retries.values()].map(({ at }) => at))`                                      | :596                  | `#rest`: `Math.min(...this.#retryAt.values())` |
| A deadline already past waits 0 ms, not a negative time: `Math.max(0, due - now)` (#9188)                                                  | :790                  | `#wait`                                        |

The back-off is the same value: the watch reads the module constant `retryBackoff` of `pipeline.ts`, and the pipeline gives it to `DerivedRefreshes` in its `RetryPolicy`, with the limit of a run or of a watch.

## What differs, and why

- **The key.** The watch keys an entry by the name of the stream, since a change signal names streams. `DerivedRefreshes` keys it by the declared dataset, since a composite is one dataset in the bulkhead (ADR 0034).
- **The kind of the refresh.** `DerivedRefreshes` also keeps the kind of the refresh that failed (`commit` or `pass`), beside the error in `#failing`. The retry runs as that kind, so a pass refresh that failed tries its inputs again too. A copy has no such kind.
- **Which failures retry.** The watch retries a copy after a `system` or a `transient` failure (ADR 0011), and never a copy that a newer claim of its checkpoint fenced. `DerivedRefreshes` retries a dataset only after a `transient` failure: a dataset that failed for another reason waits for the refresh after the next pass (ADR 0031). A dataset has no checkpoint to fence. Its fence is the claim in `derived_lineage`: when a later run with another definition took the dataset, its refresh fails with a `TakenError` of type `config`, which waits for the next pass too. The type is `transient`, and the refresh is tried again, only while this run could not tell its own definition ([ADR 0067](./adr/0067-the-newest-definition-takes-a-derived-dataset-and-an-older-run-writes-nothing-more-to-it.md)).
- **The limit.** The watch counts the `system` failures in a row of a copy against 5, apart from `inARow`, and gives a `transient` failure no limit. `DerivedRefreshes` retries only transient failures, so it counts `inARow` against the limit of its policy: 5 in a run and none in a watch.
- **How the wait runs.** The watch waits in its own loop, with a timer of the clock that wakes a `Cond`, and checks every deadline when it wakes. `DerivedRefreshes` has no loop: after a refresh, it moves to a `Waiting` state and runs one `delay` to the smallest deadline, which a request, a dispose or the signal ends.
- **A skip deletes the time and keeps the count.** A dataset whose retry is due while one that it reads is failed is skipped, and it refreshes when that one recovers (ADR 0061). Its run of failures ends only when it succeeds, so the count (`#failures`) and the time (`#retryAt`) are two maps here. A copy reads no other copy.

## Not counted

- `Pipeline.#attempts` in `pipeline.ts` retries the copies of a connection in `run()` with the same back-off, and with a limit of 5 failures in a row, which a watch has for `system` failures alone. It is a plain loop over attempts: it counts the attempt, waits `retryBackoff.duration(attempt - 1)` and runs the next pass. It keeps no deadline and no count in a row per copy, so it holds none of the bookkeeping above.
- `Pipeline.#recordWatched` waits `retryBackoff.duration(retries)` between its tries to record a failure. It is a loop of the same kind.
- `Pipeline.watch` installs its sync history again after a `transient` failure at its start, waiting `retryBackoff.duration(retries)` with no limit. It is a loop of the same kind.

# A dataset that reads a failed one is skipped and keeps its data

Status: Accepted 2026-12-26 (backlog #9248, step 3; closes #9750).

Decision-makers: Ezz approved the behavior on 2026-12-26.

Updated 2026-12-29 ([ADR 0067](./0067-the-newest-definition-takes-a-derived-dataset-and-an-older-run-writes-nothing-more-to-it.md), backlog #11929 and #11947): when the failed dataset was taken by a later run, the skip is not recorded in `derived_status`. And a run that lost a dataset before it was skipped rejects with that loss beside the failed dataset.

When a derived dataset failed, the datasets that read it still refreshed ([ADR 0031](./0031-a-dataset-failure-fails-only-its-dataset-and-a-watch-gives-it-beside-its-passes.md)). They read what the failed one made last, and their status said `current`, with a new `as_of`. A reader could not see that the data was old, and a vectorizer called its model for old rows (#9750). Since [ADR 0060](./0060-the-pipeline-orders-its-derived-datasets-by-what-they-read.md), the pipeline knows which dataset reads which.

## Decision

**A dataset is skipped when a dataset that it told that it reads was given earlier in this order, and is failed or skipped now.** It keeps its data, and it refreshes in the first refresh in which the cause is gone.

- **"Given earlier in this order" keeps a circle alive.** A link too many can make a circle of datasets that do not really read each other. If `a` and `b` tell that they read each other and `a` failed, `b` is skipped. In the next refresh `a` comes first, so `a` is tried again, though `b` is still skipped.
- **Each member of a composite is judged by what it told itself.** A member is skipped when it reads a failed or skipped dataset, inside or outside the composite. The members after a failed member are all skipped by that member, because they do not refresh ([ADR 0034](./0034-a-composite-dataset-refreshes-its-members-in-order-as-one-dataset.md)). A dataset that reads only a member before the failed one refreshes.
- **A `missing` answer counts with its maker.** A view over a view that failed at the first run is skipped, where it said `waiting` before.
- **A dataset that cannot tell refreshes**, as it did before.
- **A copy that failed skips nothing.** The graph holds derived datasets only (#9645).

**Skipped is no failure.** A run rejects with the failed dataset alone, and a watch gives no event for a skipped one.

**A skip does not hide or end a failure.** A dataset that failed stays `failed` until its retry is due or the next pass ends, whatever fails above it. If a dataset that it reads is failed then, it is skipped in place of that try. Its run of failures goes on after the skip: the limit of the retries counts on, and a watch gave the failure once. Else a dataset above it that fails every second time would start the count again each time, and a run would not end.

**The recovery needs no step of its own.** The failed dataset refreshes in a retry or after the next pass, and the datasets that read it come later in the same order. A dataset that a pass refresh skipped refreshes as for a pass then, also in a retry, so it tries again the inputs that failed.

**The status names the root cause.** `derived_status` has the state `skipped` and the column `skipped_by`: the name of the failed dataset as the pipeline declares it, also through a chain of skipped ones. `as_of`, the counts and the rule stay as the last refresh left them. A CHECK of the table lets only a skipped row have a `skipped_by`. The pipeline writes the status when a dataset becomes skipped or its cause changes, and not at each commit.

**Each kind records it.** `DerivedDataset` has one more abstract member, `skip({ by, clock, signal })`. A status that cannot be written fails nothing: the process warning `ELT_UNRECORDED_REFRESH` says why, and the refresh after the next pass writes it. A refresh for a commit does not try it again, because a store that gives no answer would hold each refresh up once for each skipped dataset.

## Precedents

- **dbt** skips each node below a failed one, and gives it the status `skipped` in `run_results`.
- **Airflow** has a state of its own for it, `upstream_failed`.

## Considered Options

- **The rule "is failed now", without the order.** A circle then skips itself for ever: `a` for `b`, and then `b` for `a`.
- **A composite is skipped as a whole.** The status view of a vectorizer reads only `derived_status`. When the whole vectorizer was skipped at the first run, that view was not there, and a host that reads it got `no such table: docs_status`. In a file that an older version made, the old text of the view stayed, which counts a skipped member as `current`. So a member that reads no failed dataset refreshes.
- **The view that a skipped view made before is withdrawn**, as for a view that waits. The old view still reads, so a reader would lose data for nothing.
- **The status at each refresh.** A dataset that keeps failing would cost one write for each dataset below it at each commit.

## Consequences

- An existing warehouse needs its host to apply the declaration again, as each host does at its start. `warehouse.apply` with `rows: 'keep'` keeps the statuses on the three stores. Until then a load throws `SchemaDriftError`, and `readDerivedStatus` gives `{ complete: false, datasets: [] }`.
- A host that asks for `current` or for `complete` reads a skipped dataset as not ready.
- A host that goes back to the version before, while a dataset is skipped, needs `rows: 'replace'`: the old CHECK does not know the state, so `rows: 'keep'` fails on that row.
- **Limit: a link too many to a dataset that fails.** What a dataset reads is inferred ([ADR 0060](./0060-the-pipeline-orders-its-derived-datasets-by-what-they-read.md)). A dataset that tells one link too many, to a dataset that fails, is skipped though it could refresh. This is the one case where a list in a right order does worse than before. It is not silent: the state says `skipped` and names the cause.
- **Limit: a list in a wrong order.** A view whose SQL its store refuses often cannot tell what it reads. In a list that has the readers before it, the readers then come first, as ADR 0060 says, and they are not skipped: they wait, fail or refresh from the old rows, as before. A list in a right order has no such case.
- **Limit: a failed composite between two passes.** A refresh for a commit passes over a composite that failed. Its members before the failed one keep the status `current`, and a dataset that reads only them refreshes, both as before. A member that was skipped by a dataset which has recovered since does not wait: it refreshes, or, after the failed member, it is skipped by that one.
- **Limit: a name in another store.** `skipped_by` is the name that the pipeline declares, such as `lengths`, while `dataset` has the schema on Postgres and SQL Server, such as `marts.lengths`. The row of the failed dataset is in the store that it writes, which can be another one.
- The tests of these rules are in `packages/elt/src/index.test.ts`, which also runs random graphs whose datasets fail and recover, and in the `derived-order.test.ts` of each destination.

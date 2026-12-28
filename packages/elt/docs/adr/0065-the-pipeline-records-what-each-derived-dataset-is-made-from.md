# The pipeline records what each derived dataset is made from

Status: Accepted 2026-12-28 (backlog #9398).

Decision-makers: Ezz approved the design of the leading tools on 2026-12-28.

A host with only the path of a store could not learn what a derived dataset reads. `readDerivedStatus` gave every dataset of the store, so a release that uses one view had to regard all of them: a failed row, or a new rule, of a dataset that the view does not read stopped or moved that release (capricious #10455). And nothing told that the SQL of a view had changed.

## Decision

**The pipeline writes one record for each derived dataset, and no kind of dataset does.** The table `derived_lineage` is beside `derived_status` in the `warehouse` declaration of each store. A row has the name of the dataset, the relations that it makes, the names that it reads itself (`reads`), and one `fingerprint`.

**A dataset answers two questions.** `reads` is the question of [ADR 0060](./0060-the-pipeline-orders-its-derived-datasets-by-what-they-read.md). Its `known` answer now also has, in `names`, each relation that the dataset reads itself. `definition()` gives what decides the rows beside what the dataset reads: the SQL of a view, or the statements of the keyword index of a vectorizer. For a computed dataset `computedDefinition` gives it: the names of `from` in their order, since a key that two of them have takes its first row, the key, the `reads` and the columns of the rule with their types, and the `fingerprint()` of the rule. A rule whose `read` gives another key or input of the same row must have another fingerprint. So the passage rules of the vectorizer put the key and the fields apart into theirs, and a `RowRule` its key columns and the kinds of its columns: `reads` holds them all in one list.

**The fingerprint holds the fingerprints of what is below.** It is the SHA-256 of the definition and of each name in `reads`, sorted, with the fingerprint of that dataset. So it moves with each change below it, at any depth, and with no other change. The names count in the form of `LineageStore.key`, as two names that differ in case are one relation in SQLite and SQL Server. A table that a copy loads and a relation of the host count by their name only.

**Not known is not the same as reads nothing.** A dataset that cannot tell what it reads has null for `reads` and for `fingerprint`; a dataset that reads nothing has `[]`. Each dataset above one that is not known has a null `fingerprint`. The pipeline refreshes them all as before.

**The order of the writes makes a stop safe.** When the new record is equal to the stored one, the pipeline writes nothing. When it is not, one transaction sets the row of the dataset to not known, and the fingerprint of each dataset above it to null. It reads the rows that the store has then, so it also finds a dataset that another pipeline recorded since this round began. Then the refresh runs. The new row is written after the refresh succeeded, also in a transaction that reads the rows again: when a dataset below has another fingerprint than at the start, nothing tells which of its rows the refresh read, and the fingerprint is null. A refresh that throws, a stop and a killed process each leave not known. A dataset that is skipped for a failure of a dataset whose record did not change keeps its row, as it keeps its data ([ADR 0061](./0061-a-dataset-that-reads-a-failed-one-is-skipped-and-keeps-its-data.md)).

**`readDerivedStatus(place, { of })` does the walk.** It gives the named datasets and all that they read, at any depth, each with `reads` and `fingerprint`. `missing` names each dataset of the walk that has no status or no relation. `complete` regards only the walk: nothing is missing, each dataset is complete, and each one has a fingerprint. With no `of` the answer is as before.

**A dataset that the pipeline does not declare is followed too.** When a name in `reads` is one of the relations of a row in the same store, the pipeline takes the dataset of that row. An undeclared view stands for itself: `View.reads` gives in `names` what the view reads, down to the first dataset that the store recorded, and in `datasets`, for the order, each dataset below that the pipeline declares. So the record of a view does not depend on the list of the pipeline that refreshes it.

**A dataset that only `derived_status` knows is not known.** An older elt refreshed it. Its relations follow from its name: `lengths`, `raw_lengths`, `lengths_parts` and `raw_lengths_parts`. So a view that reads one of them has a null fingerprint until the pipeline of that dataset ran, and each other view has its fingerprint. The status `computed` with no `raw_` table is of another kind, such as the keyword index of a vectorizer, of which nothing tells the relations. Until such a dataset ran once, or its relation is gone, a view that reads a relation with no known maker has a null fingerprint too. The pipeline that declares the dataset knows its relations, so this holds only for the other pipelines of the store.

**A change of the definition makes the rows again.** The position of a computed refresh ([ADR 0046](./0046-a-computed-refresh-keeps-a-consumer-position-over-the-change-log-of-its-inputs.md)) regarded only the `fingerprint()` of the rule, so with other `reads` over the same table the refresh skipped, and the old rows stayed `current`. The position now keeps `reads` too, in version 3. `decode` reads version 2 with `reads` unknown: the first refresh after the upgrade reads every input once, and it makes no output again, since each output has the identity and the hash of its input. It still knows that the rule is the same, which a reset would lose, so an input that the rule cannot identify now keeps its output ([ADR 0053](./0053-a-computed-refresh-keeps-an-output-whose-input-its-rule-cannot-identify-now.md)). An index that elt 0.24.103 wrote, with chunks of a table, was refreshed with a model that counts: 0 texts, and no chunk was cut again.

**A dataset that could not tell is asked again at its turn**, when another dataset refreshed since, also when it is no member of a composite. Before, a view over a column that the same run made was not known until the next run.

## What the leading tools do

| Tool                                                                                           | Who writes what a dataset reads                         | Fingerprint                                           | When it is not known |
| ---------------------------------------------------------------------------------------------- | ------------------------------------------------------- | ----------------------------------------------------- | -------------------- |
| [dbt](https://docs.getdbt.com/reference/artifacts/manifest-json)                               | the framework, in a file apart from the run results     | of the model alone                                    | refuses the model    |
| [SQLMesh](https://github.com/TobikoData/sqlmesh/blob/main/sqlmesh/core/snapshot/definition.py) | the framework, in `_snapshots`, apart from `_intervals` | of the model and of its parents                       | refuses the model    |
| [Dagster](https://dagster.io/docs/guides/build/assets/asset-versioning-and-caching)            | the framework, in the event of the run                  | of the code version and of the versions of its inputs | counts as changed    |
| [DVC](https://doc.dvc.org/user-guide/project-structure/dvcyaml-files)                          | the tool, in `dvc.lock`                                 | of the content of the direct inputs                   | the author's task    |

In none of them does the code that makes a table write what the table reads. SQLMesh and Dagster put the hash of each parent into the hash of the child, as a git commit does. elt hashes definitions, as SQLMesh does, and not content, as DVC does, because `as_of` and the hash of an output table already tell of content.

## Built first and withdrawn

The first form added a `reads` column to `derived_status`, and each kind wrote it. So `reads` went through `refresh`, `skip`, `recordSkipped` and the constructor of `DerivedStatus` of every kind, also in the vectorizer. A kind of another package could forget it, there was no fingerprint, and each host had to write the walk. It was withdrawn before a commit.

## Considered Options

- **Delete the row before the refresh**, in place of a row that says not known. A deleted row takes the relations of the dataset with it. A view of another pipeline that reads `raw_lengths` or `pieces_parts` then looks like a view over a table of the host, and gets a fingerprint that misses the dataset below.
- **Change only the row of the dataset itself before its refresh.** A process that is killed after the dataset below was made of a new rule, and before the turn of the view above it, then leaves that view with the fingerprint of the old rule, while it shows rows of the new one.
- **Read the rows once for each round, and keep them.** This saved a read for each refresh of a watch. A dataset that another pipeline recorded during a long round was not found, and kept the fingerprint of the rule before.
- **Take each name with no maker for not known while the store has a row of an older elt.** This is right too, but one former dataset that no pipeline declares would hold back each view over a table of a copy for ever.
- **Hide what is below the reader view of a copy**, such as `raw_notes`. It was built and removed: it cost about 30 lines and a rule for the names of each store, and no fingerprint needs it.
- **A hash that the reader computes.** The rows of a computed dataset can be older than the definition below it, so only the pipeline knows what they were made from.
- **A list of reads that the author writes on a `View`**, for a dataset that cannot tell. No dataset of a host needs it yet.

## Consequences

- Each host applies the warehouse declaration again, with `rows: 'keep'`, and runs once. That run computes no output again. Until the declaration is applied, a run rejects with `SchemaDriftError` and `readDerivedStatus` gives no dataset.
- A run in which nothing changed writes no lineage, when each store answers. A view whose question gets no answer in time, such as while another session holds a lock on what it reads, is recorded as not known, and so is the fingerprint of each dataset above it. The run succeeds, `complete` is false, and the next run that gets the answers gives the same fingerprints as before. Each refresh of a dataset reads the rows of its store once, and each question of a `View` reads them once more. Each refresh asks each rule for its `fingerprint()` one more time.
- A dataset that never can tell is asked at most three times in one order, not two.
- The view `marts.derived_lineage` of Postgres and SQL Server shows the rows to a role that may read only `marts`. A SQLite file has no such role, so it has the table `_elt_derived_lineage` only. The name `derived_lineage` is reserved in each store.
- **Limit: the text is the definition.** elt does not parse SQL, so another comment or line break in the SQL of a view moves its fingerprint, as in dbt.
- `reads` of a view over the reader view of a copy also has the names below it: `raw_notes`, and on Postgres and SQL Server the history of the table, `_warehouse._elt_history_…`. SQLite names only `raw_notes` when a `USING` names the one column. A new elt that makes the reader views in another way can move the fingerprint of each view over one.
- **Limit: a relation of the host counts by its name.** Another definition of a view or function of the host, or other rows in its table, moves no fingerprint. The datasets that a view of the host reads are still found, and they count. In SQLite, nothing tells what a virtual table of the host reads.
- **Limit: what a store cannot tell.** Each link that [ADR 0060](./0060-the-pipeline-orders-its-derived-datasets-by-what-they-read.md) lists as lost is lost here too, and so is one to a table that elt keeps for itself, such as a history. A view of Postgres that calls a function that can read a table is never known.
- **Limit: one store.** A dataset that reads a dataset of another store is not known, because a name says nothing in the other store.
- **Limit: a circle.** Datasets that read each other, as far as their stores tell, have a null fingerprint.
- **Limit: a dataset that no pipeline refreshes any more** keeps its last row. When it never refreshed after the upgrade, it stays not known, and so does what reads it. Declare it again, or drop its relation.
- **Limit: a waiting dataset has the fingerprint of its new definition.** A computed dataset whose input is gone keeps its old rows and is `waiting`. So read `complete` before `fingerprint`.
- **Limit: two pipelines that declare one dataset.** When both refresh it at the same moment with different rules, the record can be of the one and the rows of the other. Declare a dataset in one pipeline.
- **Limit: an output that the rule no longer handles.** When `identity` gives null for an input after a change of the rule, the output made before stays (`Rule.identity`). The dataset is then `complete` with the new fingerprint, and that row is of the rule before. A store built new has no such row, with the same fingerprint.
- **Limit: a rule or a `read` that changes with the same `fingerprint()`.** elt cannot see it.
- **Limit: a rule whose `fingerprint()` changes during its own refresh** can have the row of the value before. The next refresh writes the new one.
- The tests are `derived-lineage.test.ts` of elt-sqlite, elt-postgresql and elt-sqlserver, and the tests of the vectorizer, which count the texts that the model gets. On the three stores a refresh is stopped by an error, and in elt-sqlite also by a signal and by a kill of the process.

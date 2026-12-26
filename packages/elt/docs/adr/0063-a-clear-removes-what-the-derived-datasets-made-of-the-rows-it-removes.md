# A clear removes what the derived datasets made of the rows that it removes

Status: Accepted 2026-12-26 (backlog #7573, closed as accepted on 2026-12-07 and opened again).

Decision-makers: Ezz, on 2026-12-26: when a person deletes what a connector loaded, the text that was read out of its attachments, images and voice notes goes too. The mechanism follows the leading tools below.

`pipeline.clear()` emptied the targets of the copies and stopped there. A `ComputedDataset` over them, such as `attachment_text`, kept its rows, its parts and its history until the next run, and a host that removes a connector starts no next run. [ADR 0023](./0023-a-clear-forgets-the-rows-it-removes.md) says that a host clears what it may not keep, so the data must also leave each dataset that was made of it.

## Decision

**After it emptied the copies, a clear asks each derived dataset of the pipeline to remove what it made of the rows that went.** It calls `refresh` once for each dataset, in the order of [ADR 0060](./0060-the-pipeline-orders-its-derived-datasets-by-what-they-read.md), with a third trigger, `{ kind: 'clear' }`.

- **A clear only removes.** A computed dataset reads its inputs and compares them with its rows by the input hash. A row stays only when its input is still there and has the same hash. The refresh asks the rule for no output, no identity and no fingerprint. So a clear calls no model, costs nothing for rows that a kept copy still has to compute, and works while the model cannot be reached. The next run makes what is missing.
- **A dataset that reads a cleared and a kept copy** keeps the rows of the kept copy. A row whose one input held data of both, such as through a view that joins them, goes, since its text can hold what was cleared. `pending` of its status counts it until the next run makes it again.
- **The rows are forgotten, not kept in the history.** One commit removes the rows with their parts, expires each position before it, with the reason `clear`, and deletes the rows of the history of the dataset. It does so also when only the history still holds rows, such as when a watch refreshed the dataset between the clear of the copies and this step.
- **`clear(steps)`** asks every derived dataset, since what a dataset reads through a view is inferred. A dataset that read none of `steps` compares its rows and keeps them. A row of it that its input left behind before the clear, since no refresh ran since then, goes too. `clear([])` asks none.
- **A dataset that fails stops no other one, and the clear rejects** with its `DerivedDatasetError`, or with a `DerivedDatasetsError` for more than one, as `run()` does. `derived_status` says `failed`. None is skipped below a failed one ([ADR 0061](./0061-a-dataset-that-reads-a-failed-one-is-skipped-and-keeps-its-data.md)): a clear makes nothing of old rows. There is no retry. The copies are empty by then, and the same clear again removes the rest.
- **A live refresh of the dataset** in a run or a watch is closed by the clear, as each later refresh of a dataset closes the one before it, so it writes no row that it computed from the cleared data. When a live refresh begins during the clear, it closes the one of the clear, and the clear rejects: clear again.
- **While a relation that a dataset reads is gone**, nothing tells what its rows were made of. A clear then removes them all, where another refresh waits with what it has.
- **A view** holds no rows, so it does nothing. The keyword index of a vectorizer runs its usual refresh, which asks no model. On SQLite it also merges its FTS5 index, because FTS5 keeps the words of a deleted passage in its blocks until a merge.
- **A dataset that no refresh made yet** stays unmade.

## Precedents

- **Databricks** says of its materialized views that they "automatically handle deletions in sources", and that a `VACUUM` must follow, since deleted records stay recoverable through time travel until then ([Prepare your data for GDPR compliance](https://docs.databricks.com/aws/en/security/privacy/gdpr-delta)).
- **dbt** leaves the models below a changed one to its caller, who selects them with `my_incremental_model+` ([incremental models](https://docs.getdbt.com/docs/build/incremental-models)). There a scheduled run follows. A clear has no such run after it.
- **Airbyte**'s [Clear](https://docs.airbyte.com/platform/operator-guides/clear) erases the data of its streams in the destination. Airbyte keeps no derived data, so it does not answer this question.

## Considered Options

- **The refresh after a pass, as it is.** It also computes. A clear of one connector would pay the model for each input of the others that is still to compute, and a model that cannot be reached would fail the refresh before it removed a row. It also moves the removed rows into the history, which keeps them for 30 days.
- **`TRUNCATE` of each dataset that reads a cleared copy.** The rows of the kept copies would go, and the model would be paid for them again.
- **A new abstract member `clear` of `DerivedDataset`.** Each kind of a host would have to write it, and for a kind that computes with SQL alone it is the refresh. A trigger lets each kind that asks a model or keeps a history tell a clear apart.

## Consequences

- A clear costs one read of the inputs of each computed dataset.
- Positions after the clear of the copies and before the removal expire too.
- A host's own `DerivedDataset` gets the trigger `clear`. When its `refresh` calls a model or keeps old rows, it must test for it.
- A process that stops between the clear of the copies and the end of this step leaves rows. The same clear again removes them.
- As for the rows of a copy, the bytes of a deleted row stay in the free pages of a SQLite file, or in the dead rows of Postgres, until the store uses them again or vacuums.

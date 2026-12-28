# A computed refresh keeps its position, and skips while no input changed

Status: Accepted 2026-12-10 (elt backlog #7810, Step A, step 2 of 3).

Updated 2026-12-10 (#7810 step 4): the position, its claim and commit, and the skip rule moved into `refreshComputed` of `@eltjs/elt` ([elt ADR 0046](../../../../elt/docs/adr/0046-a-computed-refresh-keeps-a-consumer-position-over-the-change-log-of-its-inputs.md)), at strike 3 of the Rule of Three. The position is now `{ fingerprint, inputs, outputs }` with an identity, an epoch and a mark for each input; the identity of an input is the oid of its raw table and of its history. `PostgresChangeLog` gives the facts of the database: the oids, the epoch and `min_valid`, `settledIn` before the reads, one `EXISTS` statement for each input, pipelined, and whether a failed row exists. `computed-position.ts` is gone.

Updated 2026-12-28 (#11930): the position also holds the epoch and a mark for the outputs, and the next refresh ends `current` at once only while no load of the dataset, of any program, committed after that mark ([elt ADR 0046](../../../../elt/docs/adr/0046-a-computed-refresh-keeps-a-consumer-position-over-the-change-log-of-its-inputs.md)). `PostgresChangeLog` gives the last value of the sequence of the commit numbers as the mark, and not `settledIn`: a commit of another dataset that did not end would put the settled mark before the last commit of the refresh itself. `committedSince` asks whether a load of the dataset has a commit after the mark. Both statements go out with the statements that the refresh already sent, so an unchanged refresh waits no more often. With 100,000 output rows the question takes 0.1 ms, also after 100,000 commits of other loads. It reads each load of the dataset that the numbering still keeps: 36 ms with 100,000 of them.

Decision-makers: Ezz decided Step A of #7810 on 2026-12-10. The elt-postgresql implementer session of 2026-12-10 chose where the position is kept and how a remade relation invalidates it.

Each refresh of a `ComputedDataset` read every row and every column of each relation of `from` (`SELECT *`), then asked the rule for the identity of every input. A WhatsApp sync of context-compiler refreshes `attachmentText` about 5 times, and each refresh read all 93,992 rows of `marts.whatsapp_messages` (83 MB, 13 to 19 s). elt-sqlite ADR 0002 chose this full compare when elt had no feed of what each commit added or removed. Since elt-sqlite ADR 0009, each loaded row has `committed_in`, each row that a commit replaces or removes goes into a history with `replaced_in`, and `settledMark` gives a high-water mark: that is a change log.

## Decision

1. **A refresh selects only the columns that the rule reads** (`Rule.reads`), as Spark's `SupportsPushDownRequiredColumns.pruneColumns` does. An input that does not have a column of `reads` gives the others, so a row reads as the whole row would.
2. **A refresh that ends `current` keeps a position** `{ epoch, mark, fingerprint, inputs, outputs }`: the epoch of the numbering, the `settledMark` taken before the reads, the rule's `fingerprint()`, and the oid of each input's raw table and history and of each table, history and view of the dataset. It is a partition of a `@zukhruf/checkpoint` consumer group, as elt ADR 0038 keeps a copy's checkpoint: the group is the dataset's name, the stream is the SHA-256 of its declaration (the statements of its tables, its description, the key and the rule's columns, its indexes), and the partition is `'0'`. The refresh reaches the store: it opens `PostgresCheckpointStore` on the reserved connection of its load, as `PostgresDestination.load` does. A refresh that stops, fails or waits stores nothing, and a fenced commit of the position, from an older refresh, is ignored.
3. **The next refresh ends `current` at once**, with `status.current()` and no counts, so the stored counts stay, when every one of these holds: the position exists; its epoch is the database's, and its mark is not before `min_valid`; the fingerprint is the same; every input and output relation exists with the same oid; no input's raw table has a row with `committed_in` after the mark, and no input's history a row with `replaced_in` after it; and the refresh is a commit refresh, or the dataset has no `failed` row (a failed row is tried again once each pass, elt-sqlite ADR 0007). One statement for each input goes out without a wait for the one before. Otherwise the refresh compares every input, projected.
4. **A `View` in `from` keeps no log**, so a dataset that reads one compares every input at each refresh, and keeps no position.

The name of a history, the first 40 hex digits of the SHA-256 of the target's qualified name, was written in three places (the writer, the parts table and the computed dataset); the gate is the fourth, so `TargetHistory` takes the target's qualified name and derives the name itself.

Precedents: a Snowflake stream keeps an offset for its consumer and reads the changes after it; SQL Server change tracking reads `CHANGETABLE(CHANGES t, @last_sync_version)` and reinitializes when the version is before `CHANGE_TRACKING_MIN_VALID_VERSION`; Snowflake dynamic tables and dbt (`--full-refresh`) rebuild when the position is no longer valid.

## Considered Options

- **A table of the destination for the positions, in the warehouse declaration.** The refresh reaches the checkpoint store on its own connection, so a second store of positions would change the declaration that each host applies, for nothing the consumer group does not do.
- **Clear the position in the transaction of a remake of the tables.** A table that a person drops by hand is made again by the next refresh that compares, but a refresh that skips never reaches the remake. The oid of each table, history and view in the position covers both: a remake by the dataset and a drop by hand each give a new oid, in the transaction that makes it, so the next refresh compares. A changed declaration is a new stream, which has no position (checkpoint ADR 0003).
- **Move the position forward at a skip.** It would cost a commit of the checkpoint at each skip. A position that `min_valid` passes costs one full compare, after which the refresh keeps a new position.
- **Read only the changed rows (Step B of #7810).** It waits until a measurement after this step shows that the projected compare is still the cost.

## Consequences

- A refresh claims its partition at each run, one write, and a refresh that compares writes its position after `current`.
- A rule whose `read` changes with no change to its `fingerprint()` skips until an input changes. The fingerprint names what makes an output; `read` is code, which a new release of the host changes.
- A skip does not run the retention of the dataset's histories. The next refresh that compares runs it.
- The first refresh after a declaration change, a drop or a reload swap of an input table compares every input.
- elt-sqlite and elt-sqlserver follow in step 3 of #7810.

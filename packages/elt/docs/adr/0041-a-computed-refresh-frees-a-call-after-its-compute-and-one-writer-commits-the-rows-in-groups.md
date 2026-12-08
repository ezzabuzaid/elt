# A computed refresh frees a call after its compute, and one writer commits the rows in groups

Status: Accepted 2026-12-08 (backlog #7681).

Updated 2026-12-09 (#7681 M3, approved by Ezz): the rows of the inputs that the rule does not handle go before the calls start, in one commit through `outputs.storeAll`, not in one commit for each row. In Postgres, one `INSERT … SELECT … FROM jsonb_to_recordset` writes them all. A stop before that commit writes none of them, and the next refresh writes them.

Decision-makers: Ezz approved change M2 of #7681: a call frees its place after its compute, and one writer commits the rows of many calls in a group. The session that built #7681 chose the bound on the rows that wait and the state of the writer from the evidence below.

`refreshComputed` runs `rule.concurrency` calls at the same time in an `ErrGroup` of `@zukhruf/async`. Before this decision, each call ran `rule.compute(batch)` and then `outputs.settle(rows, settled)`, and it kept its place in the group until its commit ended. The Postgres destination puts each commit through a `Lock` on the one session of the load, so the commits ran one at a time. On 2026-12-08 the attachment-text step of a first WhatsApp load into the Postgres warehouse (MacBook to devbox, RTT about 45 ms) took 17 minutes, 17:38:25 to 17:55:31, for 2,661 texts of 5,929 stored files. Of these, 1,901 were parsed (`image-v1` 1,032 computed and 818 empty, `pdf-v1` 46, `text-v1` 5). The round-trip report (`elt-text-step-round-trips.md`, "Why only one parser worker works") counted 8 waits for the commit of each parsed file, 3 of them Describes of postgres.js, about 390 ms at 45 ms. The places of the group filled once. After that, a place became free only when a commit ended, so one new parse started every 390 ms. One of the three Vision workers ran at 7 to 8% CPU, and the other two at 0%. The slow step was the shared line of commits, not a slow file (head-of-line blocking).

## Decision

1. **A call computes, gives its rows to the writer, and frees its place.** The call builds its rows from the results as before, and calls `writer.hand(rows, settled)`, where `settled` is the number of keys of its batch. The hand waits for no commit.
2. **One writer runs one commit at a time, and each commit takes every hand that came while the commit before it ran (group commit).** When the writer is idle, a hand starts a commit with its rows at once. While a commit runs, hands wait in a list. When the commit ends, the writer commits the whole list in one `outputs.settle`: the rows of the hands joined in order, and the sum of their `settled`. When no hand came, the writer is idle again. The batch grows when the database is slower than the rule and shrinks to one call when it is faster. There is no timer and no batch size.
3. **A hand waits only while `rule.concurrency` hands already wait for the next commit.** Then the call keeps its place until the writer takes the list. Thus the rows in memory stay bounded by the calls that run, as they were before: at most `rule.concurrency` calls that compute, `rule.concurrency` hands that wait, and the hands of the commit that runs.
4. **`settle` keeps its contract.** It already wrote rows of different keys, each with its own input hash and rule identity (ADR 0039), and lowered the pending count by `settled` in the same commit (ADR 0025). A list of hands is such a set of rows. Their keys are different: each due key is in one group of one batch.
5. **A failed commit fails the refresh.** The writer keeps the failure. Each later hand rejects with it, and that call stops the group as a failed compute does, so the group starts no more calls. After the group ends, the refresh waits for the writer (`drain`). The drain rejects with the failure of a commit, also when no call handed after it. The failure joins the failures of the calls, and an `EscalatedFailure` among them is still the failure of the refresh (ADR 0037).
6. **The refresh ends only after the writer is done with every hand, also after a stop.** A commit after a stop does what `settle` does with the aborted signal, as before: the Postgres `Lock` rejects a new commit with the reason of the signal.
7. **The writer is a small class over `Cond` of `@zukhruf/async`, beside its one caller in `computed-refresh.ts`, and not exported.** Its state is one value: `idle`, `committing` with the list of hands for the next commit, or `failed` with the reason. A broadcast of the `Cond` wakes the hands that wait for room and the drain at each change. `@zukhruf/async` has no batching primitive. This is the first copy of the knowledge (Rule of Three, strike 1), so it is not extracted.

The precedents:

- **The WAL writer of Postgres.** `XLogFlush` (`src/backend/access/transam/xlog.c`) waits for `WALWriteLock`. Then it flushes all WAL inserted so far, including the commit records of the backends that came while the flush before it ran. One fsync then makes many transactions durable.
- **The Kafka producer.** `send()` adds a record to the batch of its partition in the `RecordAccumulator`. The sender thread drains the batches that are ready, so the records that came while a request was in flight go out together in a later request. `send()` blocks only while `buffer.memory` is full, for at most `max.block.ms`.

## Considered Options

- **A bigger `rule.batch`.** A call of many files waits for its slowest file, and its rows commit only when all files are parsed. This is the head-of-line blocking that #2618 (06e01a2c) removed: "one slow input holds only its own place".
- **More concurrency.** The places are not the limit: DocumentText already asks for `availableParallelism()` calls, and the first wave started 14 parses. More places fill once, then wait for the same line of commits.
- **A writer that waits for a batch size or a timer.** A row then waits for rows that are not computed yet, and readers see it later. A commit as soon as the writer is free keeps "readers see rows as they land" and needs no setting.
- **No bound on the hands that wait.** When the database is slower than the rule, the rows of every parsed input stay in memory until they commit. For a rule with large values, such as vectors of many dimensions, this grows with the dataset. A bound of `rule.concurrency` hands keeps the memory that the refresh used before.

## Consequences

- A call frees its place after its compute. Thus the next parse starts while the rows of the last one commit, and the parser pool gets as many requests as `rule.concurrency`.
- A commit has the rows of every call that ended while the commit before it ran. It takes BEGIN, a commit number, the update of the pending count and COMMIT once for all of them. The statements of each row in the commit do not change. Multi-row statements and prepared statements (M5) stay open, so the WAN gain was not measured again.
- When one commit fails, the rows of all the calls in it are not written. A rule failure is still a row (ADR 0004). A failed commit is a failure of the dataset, and it fails the refresh as before. The next refresh makes those rows again.
- After a commit fails, calls that still compute finish, and their rows are not written.
- The rows that take a stored row of their address (ADR 0039) still commit in batches of `rule.batch` before the calls start, without the writer.

## Confirmation

The tests are black-box, against real Postgres 18 through the elt-postgresql test harness, with a real `Pipeline`, `ComputedDataset` and a test-local `Rule` whose call on each input waits until the test releases it. A second session locks the dataset's row in `_warehouse.derived_status` with `FOR UPDATE`. The commit lowers the pending count in that row, so the commit waits while the lock is held. `pg_stat_activity` shows the commit as one session that waits for a `Lock`.

- `packages/destinations/postgresql/src/computed-refresh-concurrency.test.ts`:
  - "a call frees its place once its rows are made: with two calls at a time, a third input is computed while the rows of the first wait for their commit". Red on the old code: the third call never started while the commit waited (`2 !== 3` when the wait ended). Green: it starts while the row of the first input is not committed.
  - "the rows of the calls that end while a commit runs commit together in the next commit, each with its input hash and rule". Red on the old code: three `committed_in` values for three inputs. Green: the first input alone, then the other two in one commit. Each row has `input_hash` = SHA-256 of its input, rule `held-1` and status `computed`.
  - "a commit that fails … fails the refresh with the error of Postgres …", for a commit that fails once every call has ended (1 input) and while calls still run (20 inputs, one call at a time). A `CHECK (false) NOT VALID` constraint is added to `_warehouse.raw_held` after the first compute started. The run rejects with a `DerivedDatasetError` whose cause is SQLSTATE 23514 on the constraint `refused`. `marts.derived_status` says `failed`, no row is stored, and of the 20 inputs no more than the 3 in flight are computed. Green before and after: it guards the failure paths of the writer.
- The existing computed-dataset tests of elt-postgresql (`computed-dataset.test.ts`, `computed-parts.test.ts`) and elt-sqlite (`computed-as-of.test.ts`, `computed-dataset.test.ts`, `computed-parts.test.ts`) pass.
- Mutations, in memory with `mutate.mjs` of coding:write-test, on the built `dist/core/computed-refresh.js`. Each one was CAUGHT by the test for its claim: a hand that waits for its own commit; one commit for each hand; a drain that ends with no error after a failed commit; no stop of the group after a failed hand; a hand that drops its rows with no error after a failed commit; no bound on the hands that wait.
- The measurement: backlog #7681 and the report `elt-text-step-round-trips.md` (2026-12-08). A new measurement of the WhatsApp text step after this change stays open.

# A source says whether the writer of an upstream is there, and the time of a stream never goes back

Status: Accepted 2026-12-25 (backlog #10070, #10233, #10234, #10235).

Decision-makers: Ezz approved the design on 2026-12-25.

[ADR 0014](./0014-a-source-says-how-current-each-stream-s-upstream-is.md) let a source answer with a date, or with `null` for an upstream that is current at each read. Its reason stays: a check of a store proves only that the store did not change, and not that the store agrees with the app that writes it. The answer had two problems:

- **It had no reason.** A date did not tell whether the app was closed or saves only at times, nor which app. So a reader could not know what brings newer data.
- **The time went back.** A history replaced the time of the last check with the newest one. A stream that a watch found current on day 5, and whose app closed after its last write on day -27, read as current as of its last pass again.

## Decision

**A source answers with one closed type**, through the abstract `upstream(stream): Promise<Upstream>`:

| `kind`     | Meaning                                                                                         | Fields         |
| ---------- | ----------------------------------------------------------------------------------------------- | -------------- |
| `live`     | Current at each read: the app runs, the system fills the store, or the source reads the service | none           |
| `periodic` | Written or fetched only at times: current as of the last one                                    | `at`           |
| `stopped`  | Only one app writes it, and that app does not run                                               | `at`, `writer` |

- **`at` of `stopped` is a fact of the app, not of one file.** It is the latest write to any store that only this app writes. An app that wrote one store at a time ran at that time, so its other stores were current then too.
- **`writer` is the app**: its identifier, such as a bundle identifier on macOS, and its name. The type is `UpstreamWriter`, because `Writer` is the class through which a destination loads a stream.
- **A store that is not there is no kind.** It is a failure of the type `config`, which already tells the user what to do.
- The rules of ADR 0014 for the method stay: it has no default, the pipeline asks before each pass and for each check that it records, and a copy whose source cannot tell fails and is not read.

**A history keeps the last recorded answer beside a time that never goes back.** Each history has one row for each stream, in `stream_upstreams`:

| What is recorded                         | `current_as_of`                                        | The answer |
| ---------------------------------------- | ------------------------------------------------------ | ---------- |
| A check                                  | the later of the stored time and `min(check, at)`      | this one   |
| A pass that loaded the stream completely | the later of the stored time and `min(pass start, at)` | this one   |
| A pass that did not load the stream      | the stored time                                        | this one   |

- `current_as_of` is a watermark: it says that everything up to that time is loaded. A stream that was current as of day 5 stays so when its app closes.
- The answer is recorded also when the load failed, because the app is closed also then.
- The last recorded answer is also the newest one, but in one case: two processes on one connection. A pass asks its source before it loads and records the answer when it ends. When a second process asks later and records first, the end of the pass puts the older answer back, until the next pass or check. `current_as_of` stays right. One process cannot do this, because it checks no stream that it loads.
- The limits (the time of the check, the start of the pass) stay. Without them, a file with a date in the future would hold the time for ever.
- The table refuses a `stopped` row with no app, and an app on any other row.
- `stream_status` shows `upstream`, `writer_id` and `writer_name`. `sync_status` does not: it would need a rule that selects one app of a connection. Its `current_as_of` stays the oldest of the streams, and NULL until each one loaded ([ADR 0055](./0055-the-status-of-a-connection-regards-only-the-streams-that-it-copies-now.md)).
- `readPassStatus` gives each stream a `currency`: the `kind`, `asOf`, and the `writer` of a stopped one. It is null until the stream loaded. A `live` one has a time here, and not in the answer of the source, because it can be old: with no watch, it was live only as of the last check or pass.

**A pipeline publishes a changed answer**, as `UpstreamChanged { connection, upstreams }` on `passChannels.upstream` (`elt:stream.upstream`):

- It comes after the history recorded a pass or a check, so a subscriber that reads the history finds the answer. `upstreams` holds only the streams whose answer is not deeply equal to the last one that this pipeline recorded. The first answer is a change.
- After a pass, it follows the one end of the pass ([ADR 0056](./0056-each-pass-that-starts-ends-once-also-when-its-history-cannot-record-it.md)), and is no end itself.
- A pass or a check that the history could not record publishes none. The next recorded answer is then still the change.
- It adds no timer and no question to a source: it uses the answers that the history records.

## Precedents

- **Flink** keeps two facts: a watermark, and a status `IDLE` or `ACTIVE` for an input that stopped. The watermark only goes forward (`CombinedWatermarkStatus`).
- **Beam** says that a watermark estimator "must return monotonically increasing watermarks" (`WatermarkEstimator`).
- **Debezium** gives `Connected` apart from the time since the last event.
- None of them names the writer that stopped. That is an addition of elt.

## Considered Options

- **A second method for the app, beside the date.** Two answers can disagree, and a date without its reason stays possible.
- **A fourth kind for a store that is not there.** Each host would have to handle a state in which nothing loads. A failure already says what to do.
- **Only a time that never goes back, with the time of each file.** An app that ran while no watch ran would still read as old as its oldest file.
- **Only the last write of the app, with a time that each answer replaces.** The time would still go back from the last live check to the last write.
- **The answer in `extraction_coverage`, for each attempt.** A check has no attempt, and a reader needs only the last answer.

## Consequences

- The four histories have `stream_upstreams` (`_elt_stream_upstreams` in a SQLite file) in place of `stream_checks` and `extraction_coverage.upstream_current_as_of`. An `apply` with `rows: 'keep'` refuses a store that recorded a check: `stream_checks` is removed and has rows. So a host that keeps its loaded data and its history deletes those rows, and then applies its warehouse with `rows: 'keep'`:

  | Store      | Before the `apply`                                                                                 |
  | ---------- | -------------------------------------------------------------------------------------------------- |
  | Postgres   | `DELETE FROM _warehouse.stream_checks;`                                                            |
  | SQL Server | `DELETE FROM _warehouse.stream_checks; DROP VIEW marts.stream_status, marts.sync_status;`          |
  | SQLite     | `DELETE FROM _elt_stream_checks;`                                                                  |
  | Parquet    | `DELETE FROM _elt_stream_checks;` in `_elt/state.sqlite` of the lake, whose `install` then applies |
  - On SQL Server, `install` publishes the views, not the declaration. Without the `DROP`, the `apply` refreshes the two views that read the removed column and fails with error 207, also with `rows: 'replace'`. The next `install` publishes them again; until then they are not there. A grant on the schema `marts` covers them, and a grant on one view goes with the view.
  - The loaded tables, `sync_attempts` and `extraction_coverage` keep their rows, and only the column `upstream_current_as_of` goes. Each stream keeps its row in `stream_status`, with its status and the time of its last success. A stream has no time and no answer until its next pass or check, and `sync_status` has no `current_as_of` until each stream of the connection has a time.
  - `rows: 'replace'` also empties `extraction_coverage`, so `stream_status` has no row until the next pass.

- The rule is in one place: `checkedUpstream` and `passUpstreams` of elt make the rows, and each history keeps the later time in its own SQL.
- A watch asks the source only for a check that it records, at most one time each minute. An app that opens or closes thus shows after about a minute, also in `UpstreamChanged`.
- A stream that the source reads again from the start, after a clear, keeps the time of its last load until the next load.

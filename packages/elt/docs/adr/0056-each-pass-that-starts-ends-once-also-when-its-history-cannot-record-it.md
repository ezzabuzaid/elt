# Each pass that starts ends once, also when its history cannot record it

Status: Accepted 2026-12-24 (backlog #10044).

Decision-makers: Ezz, on 2026-12-24, that elt closes this gap. The session that built it chose the messages from the evidence below.

The pipeline publishes what each pass does on `passChannels`. It published `PassFinished` only after the sync history recorded the end of the pass. A history that failed at that moment, such as at a warehouse that the link cannot reach, thus left a `PassStarted` with no end. A history that failed at the start of the pass left no message at all. A pass that threw, such as from a source whose `failureType()` throws, also left a start with no end. A subscriber that shows a pass as running then shows it so for good, and a subscriber that keeps a span for each pass never ends that span.

Node's `TracingChannel` has the contract that this case needs. `tracePromise` "will always produce a `start` event", also produces an `asyncEnd` "when the returned promise is resolved or rejected", and an `error` never comes without the start ([Node, `tracingChannel.tracePromise`](https://nodejs.org/docs/latest/api/diagnostics_channel.html#tracingchanneltracepromisefn-context-thisarg-args)).

## Decision

Each `PassStarted` is followed by exactly one end, on every path: a `PassFinished` on `passChannels.finish`, or a `PassUnrecorded` on the new channel `passChannels.unrecorded` (`elt:pass.unrecorded`).

```ts
class PassUnrecorded {
  readonly connection: Connection<DestinationTarget>;
  readonly end: UnrecordedEnd;
}
type UnrecordedEnd =
  | { kind: 'unread'; error: unknown; failureType: FailureType }
  | {
      kind: 'read';
      outcomes: readonly CopyOutcome<DestinationTarget>[];
      error: unknown;
      failureType: FailureType;
    }
  | { kind: 'broken'; error: unknown };
```

- `unread`: the history could not record the start. The pipeline publishes a `PassStarted` and then this end, as an error of a `TracingChannel` comes after its start. The pass read nothing, so the end has no outcomes.
- `read`: the copies ran, and the history could not record their outcomes. The end has the outcomes, so a subscriber can tell what the pass committed. `error` is the error of the history, not of a copy.
- The `failureType` of `unread` and `read` is what the history's `failureType()` gives. When that throws, it is `system`, the type of every failure that no side names `config` or `transient` ([ADR 0043](./0043-a-transient-failure-is-retried-by-run-and-by-a-watch-and-a-system-failure-fails-at-once.md)). The error of the classifier thus does not replace the outcomes, the history's error or an escalated failure. `run()` still rejects with it when the pass had no escalated failure.
- `broken`: the pass threw. It has no outcomes, and no side gave the error a failure type, so the end has neither. Each copy that was still open publishes its last `CopyProgress` as `incomplete` before this end, so a copy that a subscriber shows as running also ends one time.
- `PassFinished` and `PassFailed` keep their meaning: the history recorded what they tell. A `PassFailed` ends no pass, since its connection started none.
- The pipeline publishes the start when the history answered, not before it asks. A subscriber that reads the history at a `PassStarted` thus finds the attempt there, unless a `PassUnrecorded` follows at once.
- What `run()` and `watch()` give, and what the history holds, do not change ([ADR 0042](./0042-a-system-failure-of-the-sync-history-fails-the-pass-that-met-it-not-the-watch.md), [ADR 0043](./0043-a-transient-failure-is-retried-by-run-and-by-a-watch-and-a-system-failure-fails-at-once.md)). Each attempt of a retry is a pass of its own, with its own start and end.

## Considered Options

- **A `PassFinished` with a field that says whether the history recorded it.** A subscriber that does not read the field takes the pass as recorded. A new class cannot be taken for the old one.
- **A `PassFailed` for these ends.** It says that a connection gave no pass and that the history recorded why. Both are false for a pass that committed its rows.
- **Only the end, with no start, when the history could not record the start.** A subscriber that pairs starts with ends, such as one that binds a store to `passChannels.start`, gets an end of nothing.
- **An error message and then an end message, as `TracingChannel` has.** Two messages for one end make each subscriber join them. The union holds the error and the end in one message.

## Consequences

- A subscriber that opens something at a start, such as a span or a status line, closes it at `PassFinished` and at `PassUnrecorded`. A subscriber that does not hear `unrecorded` misses these ends, and it now also gets the start of a pass whose start the history could not record.
- After a `read` or a `broken` end, the attempt in the history stays `running` until the history records it as failed, as before. Each history does so at its own time, because not each one can tell that no process still runs the pass:
  - `PostgresSyncHistory`: when the next pass of the connection starts. Only the stored row, which `sync_attempts` shows, stays `running` until then: `sync_status`, `stream_status` and `extraction_coverage` read the attempt as `failed` once its session ended ([elt-postgresql ADR 0020](../../../destinations/postgresql/docs/adr/0020-the-status-views-read-a-running-attempt-whose-session-ended-as-failed.md)).
  - `SqlServerSyncHistory`: when the next pass of the connection starts.
  - `ParquetSyncHistory`: at its next install, or when the next pass of the connection starts.
  - `SQLiteSyncHistory` with `soleWriter: true`: at its next install, which each `run()` and `watch()` does one time, before its passes.
  - `SQLiteSyncHistory` without `soleWriter`: never. The attempt stays `running`, also after later passes succeed, until a history with `soleWriter: true` installs on the file ([elt-sqlite ADR 0006](../../../destinations/sqlite/docs/adr/0006-a-sole-writer-fails-the-passes-it-finds-unfinished.md)).
- Until then, the message is the only news of the end with each of these histories except `PostgresSyncHistory`, whose status views also show it.
- The rule covers a pipeline that lives. A process that dies publishes nothing; the history shows its attempt.

## Confirmation

A program ran a real `Pipeline` with a `SQLiteDestination` and a `SQLiteSyncHistory` on disk, and subscribed to each channel (Node 26.13.1, 2026-12-24). It made the file of the history read-only at the moment that each case needs.

| Case                                               | Before                        | After                                                |
| -------------------------------------------------- | ----------------------------- | ---------------------------------------------------- |
| A pass that loads, fails or is cancelled           | `PassStarted`, `PassFinished` | the same                                             |
| The history cannot record the end                  | `PassStarted`                 | `PassStarted`, `PassUnrecorded` with a `read` end    |
| The history cannot record the start                | nothing                       | `PassStarted`, `PassUnrecorded` with an `unread` end |
| A source whose `failureType()` throws              | `PassStarted`                 | `PassStarted`, `PassUnrecorded` with a `broken` end  |
| The same, for each copy still open                 | no last `CopyProgress`        | one `CopyProgress` that is `incomplete`              |
| An escalated failure                               | `PassStarted`, `PassFinished` | the same                                             |
| An escalated failure whose end cannot be recorded  | `PassStarted`                 | `PassStarted`, `PassUnrecorded` with a `read` end    |
| The same, and the history's `failureType()` throws | `PassStarted`                 | `PassStarted`, `PassUnrecorded` with a `read` end    |

A second program left an attempt `running` with a `broken` pass in each history, on disk or in a database server, and then called `install` or `begin` of that history (2026-12-24):

| History                                 | The attempt after `install` | The attempt after `begin` |
| --------------------------------------- | --------------------------- | ------------------------- |
| `PostgresSyncHistory`                   | `running`                   | `failed`                  |
| `SqlServerSyncHistory`                  | `running`                   | `failed`                  |
| `ParquetSyncHistory`                    | `failed`                    | `failed`                  |
| `SQLiteSyncHistory`, `soleWriter: true` | `failed`                    | `running`                 |
| `SQLiteSyncHistory`                     | `running`                   | `running`                 |

elt's `index.test.ts` keeps "a pass publishes its end once its history recorded it, and a failed change signal as a failed pass with whose failure it is". No test covers the `PassUnrecorded` yet.

import { isDeepStrictEqual } from 'node:util';

import { SpanStatusCode, trace } from '@opentelemetry/api';
import {
  Backoff,
  Cond,
  type Gauge,
  type SemaphoreSlim,
  delay,
} from '@zukhruf/async';
import { CheckpointFencedError } from '@zukhruf/checkpoint';

import {
  type DeclaredCopy,
  type RecordedPass,
  type StreamCheck,
  type SyncHistory,
  errorMessage,
} from '../state/sync-history.ts';
import type { Catalog } from './catalog.ts';
import type { ChangeSignal } from './change-signal.ts';
import type { PipelineClock } from './clock.ts';
import {
  CompositeDataset,
  type DeclaredDataset,
  declaredMembers,
} from './composite-dataset.ts';
import {
  type ConfiguredCopy,
  type ConnectionCopy,
  clearCopy,
  resetCopy,
} from './configured-copy.ts';
import { Connection, type Unconfigured } from './connection.ts';
import {
  type Copy,
  type CopyOutcome,
  type CopyResult,
  describeFailures,
} from './copy.ts';
import {
  type DatasetFailure,
  type DerivedDataset,
  DerivedDatasetError,
  DerivedDatasetsError,
} from './derived-dataset.ts';
import { DerivedGraph } from './derived-graph.ts';
import { DerivedRefreshes } from './derived-refreshes.ts';
import { EscalatedFailure } from './escalated-failure.ts';
import { interleave } from './interleave.ts';
import {
  PassFailed,
  PassFinished,
  PassStarted,
  PassUnrecorded,
  UpstreamChanged,
  passChannels,
} from './pass-channels.ts';
import { RaisedFailure, raisedFrom } from './raised-failure.ts';
import { replicate } from './replication.ts';
import { brokenSignals, watchSignals } from './signal-watch.ts';
import { SnapshotIndexes } from './snapshot-indexes.ts';
import type { FailureType, Source } from './source.ts';
import type { Stream } from './stream.ts';
import type { Target as DestinationTarget } from './target.ts';
import type { Upstream } from './upstream.ts';
import type { LoadFailure } from './writer.ts';

const tracer = trace.getTracer('@eltjs/elt');

// How long a stopping watch waits for a source to finish stopping, such as
// ending a helper process, before it leaves the source behind: a source that
// ignores its signal must not hang its host's shutdown, as a grace period
// bounds a process's SIGTERM before SIGKILL.
const stopGraceMs = 1000;

// How long a source may take to describe its streams at the start of a run
// or a watch, on the pipeline's clock, before the pipeline stops the
// discovery as a transient failure: a server that stalls during discovery
// must not hold a run or a watch for good (#4206). Airbyte bounds the
// discovery of a sync with a constant of its platform, 30 minutes, and no
// connection sets its own; semantic-layer, the host that discovered SQL Server
// before the pipeline did, stopped a discovery after 10 minutes (ADR 0048).
const discoveryLimitMs = 10 * 60_000;

// When a watch loads a stream again, with no change, after its copy failed
// for a system or a transient reason, and a run or a watch tries a copy or a
// dataset again that failed for a transient one (ADR 0043): 10 s after the
// first failure and three times longer after each further one in a row, the
// delays of Airbyte's platform, and at most 5 minutes. As in Airbyte, a config
// failure is never retried: only the user can fix it, and the source's next
// change loads it.
//
// The cap is how long a watch can take to notice that a warehouse which was
// away is back. It is the kubelet's for a container that keeps failing, which
// also begins at 10 s, starts the whole unit again and never gives up. The
// other tools that retry without an end wait less: gRPC at most 120 s to
// connect again, Flink's exponential-delay restart strategy at most 1 minute,
// and Debezium (errors.max.retries -1) 10 s each time. Airbyte's cap of 30
// minutes is too long for a laptop that sleeps and changes networks.
//
// The limit of 5 failures in a row is Airbyte's for one job, whose schedule
// starts the next job. It holds where something else tries again: in a run,
// which a next run follows, and in a watch for a system failure, most often a
// bug, which the source's next change tries again. A watch has no schedule,
// so it tries a transient failure again for as long as it runs: with a limit,
// a stream that does not change would never load after a long outage (#10113).
//
// Each wait is drawn from the second half of its delay, the equal jitter of
// AWS's "Exponential Backoff and Jitter", so connections that failed
// together, as at a lost link to the warehouse they share, do not all try
// again at the same moment. A wait is drawn once for the streams that failed
// in one pass of a connection, so they try again in one pass (ADR 0042).
// https://github.com/airbytehq/airbyte-platform/blob/f69abdf9567f1d496fdb7b69e2265e0104c5f2d3/airbyte-workers/src/main/kotlin/io/airbyte/workers/runtime/AirbyteWorkerRetryConfig.kt#L9-L13
// https://github.com/airbytehq/airbyte-platform/blob/f69abdf9567f1d496fdb7b69e2265e0104c5f2d3/airbyte-commons-temporal/src/main/kotlin/io/airbyte/commons/temporal/scheduling/retries/BackoffPolicy.kt#L32-L42
// https://github.com/airbytehq/airbyte-platform/blob/f69abdf9567f1d496fdb7b69e2265e0104c5f2d3/airbyte-commons-temporal/src/main/kotlin/io/airbyte/commons/temporal/scheduling/retries/RetryManager.kt#L94-L98
// https://github.com/airbytehq/airbyte-platform/blob/f69abdf9567f1d496fdb7b69e2265e0104c5f2d3/airbyte-workers/src/main/kotlin/io/airbyte/workers/temporal/scheduling/ConnectionManagerWorkflowImpl.kt#L534
// https://github.com/kubernetes/kubernetes/blob/61f9bbb9be2fa28a57aa2db9de7ccd7319a734e1/pkg/kubelet/kubelet.go#L173-L181
// https://github.com/kubernetes/kubernetes/blob/61f9bbb9be2fa28a57aa2db9de7ccd7319a734e1/staging/src/k8s.io/kubelet/config/v1beta1/types.go#L44-L45
// https://github.com/grpc/grpc/blob/e460b7c8eacfbc42b2e66590c75aba57dd925d5a/doc/connection-backoff.md
// https://github.com/apache/flink/blob/bd81ebebc6c121b496e44220bbd8a94420d12136/flink-core/src/main/java/org/apache/flink/configuration/RestartStrategyOptions.java#L241-L244
// https://github.com/debezium/debezium/blob/304133eca35de843a6a0049cc9bb4f5f464519fc/debezium-connector-common/src/main/java/io/debezium/config/CommonConnectorConfig.java#L651-L656
// https://aws.amazon.com/blogs/architecture/exponential-backoff-and-jitter/
const retryLimit = 5;
const retryBackoff = new Backoff({
  initial: 10_000,
  multiplier: 3,
  max: 5 * 60_000,
  jitter: { kind: 'equal' },
});

// What a source answered, before a pass, of a copy's upstream, or why it could
// not tell.
type Asked<Target extends DestinationTarget> =
  | {
      readonly configured: ConfiguredCopy<Target>;
      readonly upstream: Upstream;
    }
  | {
      readonly configured: ConfiguredCopy<Target>;
      readonly unknown: { readonly error: unknown };
    };

// A connection as its source describes its streams at the start of an
// attempt: its copies configured, with those it could not configure, whose
// stream the source does not have or does not support the copy's sync mode;
// why the source could not describe them; or a copy that its source or its
// destination refuses, a wiring mistake, with the
// copies that the refusal stopped.
type Configuring<Target extends DestinationTarget> =
  | {
      readonly kind: 'configured';
      readonly connection: Connection<Target>;
      readonly configured: readonly ConfiguredCopy<Target>[];
      readonly unconfigured: readonly Unconfigured<Target>[];
    }
  | {
      readonly kind: 'undiscovered';
      readonly connection: Connection<Target>;
      readonly failure: RaisedFailure;
    }
  | {
      readonly kind: 'refused';
      readonly connection: Connection<Target>;
      readonly failure: unknown;
      readonly stopped: readonly DeclaredCopy<Target>[];
    };

// A connection that a run or a watch goes on with: configured, or waiting
// for its source to describe its streams.
type Plan<Target extends DestinationTarget> = Exclude<
  Configuring<Target>,
  { kind: 'refused' }
>;

// A copy that a pass declares and does not read, with why: its source did
// not describe its streams, or has no stream of its name.
type Unread<Target extends DestinationTarget> = {
  readonly copy: Copy<Target>;
  readonly failure: LoadFailure;
};

// One connection's read over the copies it selected, and what each loaded.
export type Pass<Target extends DestinationTarget> = {
  readonly kind: 'pass';
  readonly connection: Connection<Target>;
  readonly outcomes: readonly CopyOutcome<Target>[];
};

// A pass that its sync history could not record, with the history's error:
// at its start, so it read nothing and each outcome is empty, or at its end,
// after its copies committed what each outcome holds.
type UnrecordedPass<Target extends DestinationTarget> = {
  readonly kind: 'unrecorded';
  readonly error: unknown;
  readonly outcomes: readonly CopyOutcome<Target>[];
};

// How a pass that started ended: what its subscribers hear, what its
// connection goes on with, and the escalated failure that stopped its read.
type Ended<Target extends DestinationTarget> = {
  readonly escalated: EscalatedFailure | undefined;
} & (
  | {
      readonly heard: PassFinished;
      readonly result: Pass<Target>;
      // What the history recorded of the upstreams, by the name of the stream.
      readonly upstreams: ReadonlyMap<string, Upstream>;
    }
  | { readonly heard: PassUnrecorded; readonly result: UnrecordedPass<Target> }
);

// What a watch gives: a pass, or a dataset failure.
export type WatchEvent<Target extends DestinationTarget> =
  Pass<Target> | DatasetFailure;

// A run that did not load completely, as its sync history recorded. Like
// Airbyte, every copy still ran; results holds each one's committed counts and
// failures, and cause is the first failure.
export class PipelineError<
  Target extends DestinationTarget,
> extends AggregateError {
  override name = 'PipelineError';
  readonly results: readonly CopyOutcome<Target>[];
  constructor(results: readonly CopyOutcome<Target>[]) {
    const errors = results.flatMap(({ failures }) =>
      failures.map(({ error }) => error),
    );
    super(errors, describeFailures(results), { cause: errors[0] });
    this.results = Object.freeze([...results]);
  }
}

// A watch that ended, once every connection stopped or its signal aborted,
// with stopped connections: each error names a connection whose change
// signals broke the contract, and the sync history recorded why.
export class WatchError extends AggregateError {
  override name = 'WatchError';
}

// Throws the failure of one derived dataset as a DerivedDatasetError, and
// those of more together. copies is the text of the copies that failed in the
// same run, which the message then starts with.
function rejectFailing(
  [first, second, ...rest]: readonly DerivedDatasetError[],
  copies?: string,
): void {
  if (first === undefined) return;
  if (second !== undefined)
    throw new DerivedDatasetsError([first, second, ...rest], copies);
  if (copies === undefined) throw first;
  const { dataset, cause, circle } = first;
  throw new DerivedDatasetError(dataset, cause, circle, copies);
}

// The orchestrator. Connections are independent: each pass reads one
// connection's source into its destination, and passes of different
// connections run side by side, so a slow source never holds back another.
// The admission bounds how many run at once: each pass holds one of its
// permits, and a host that gives one admission to each of its pipelines
// bounds the passes of the whole process, as Airbyte's MAX_SYNC_WORKERS
// bounds the syncs of a worker (ADR 0044).
export class Pipeline<Target extends DestinationTarget> {
  readonly connections: readonly Connection<Target>[];
  readonly history: SyncHistory<Target>;
  // In declared order, with the members of each composite in its place. Each
  // refreshes after the ones it reads, and else in this order (ADR 0060).
  readonly derived: readonly DerivedDataset<Target>[];
  readonly #declared: readonly DeclaredDataset<Target>[];
  readonly #graph: DerivedGraph<Target>;
  // Every copy of every connection, in declared order.
  readonly #copies: readonly ConnectionCopy<Target>[];
  readonly #clock: PipelineClock;
  readonly #admission: SemaphoreSlim;
  // The last answer of each stream's upstream that this pipeline recorded, by
  // connection and the name of the stream.
  readonly #upstreams = new Map<Connection<Target>, Map<string, Upstream>>();

  constructor({
    connections,
    history,
    derived,
    clock,
    admission,
  }: {
    connections: readonly Connection<Target>[];
    history: SyncHistory<NoInfer<Target>>;
    // A pipeline that keeps no derived data declares none.
    derived?: readonly DeclaredDataset<NoInfer<Target>>[];
    // Each wait and each read of the time of the pipeline, its sources and
    // its destination (ADR 0019).
    clock: PipelineClock;
    // The permits of the passes: each pass of each connection, in run() and
    // in a watch, waits for one before it begins and gives it back when it
    // ended. Refreshes of derived data take none (ADR 0044).
    admission: SemaphoreSlim;
  }) {
    if (!connections.every((connection) => connection instanceof Connection))
      throw new TypeError(
        'Pipeline connections must be Connection declarations',
      );
    this.connections = Object.freeze([...connections]);
    this.#copies = Object.freeze(
      this.connections.flatMap((connection) =>
        connection.steps.map((copy) => ({ connection, copy })),
      ),
    );
    this.history = history;
    this.#declared = Object.freeze([...(derived ?? [])]);
    this.derived = Object.freeze(this.#declared.flatMap(declaredMembers));
    this.#graph = new DerivedGraph({ datasets: this.#declared });
    this.#clock = clock;
    this.#admission = admission;
    Object.freeze(this);
  }

  // Airbyte's refresh that keeps records, for these copies: forgets each
  // incremental copy's checkpoint and keeps its rows, so the next run reads
  // from no checkpoint. A live run of a copy is fenced, and its next commit
  // lands nothing (checkpoint ADR 0009).
  async reset(
    steps: readonly Copy<Target>[] = this.connections.flatMap(
      (connection) => connection.steps,
    ),
  ): Promise<void> {
    for (const copy of await this.#configured(steps, 'reset'))
      await resetCopy(copy, this.#clock);
  }

  // Airbyte's Clear for these copies: empties each target in the transaction
  // that resets its checkpoint, so both go or both stay (ADR 0054). The reset
  // fences a live run of a copy, so nothing that run commits lands in the
  // emptied target. Then each derived dataset removes what it made of the rows
  // that went, and makes nothing, so a clear calls no model (ADR 0063). A
  // dataset that could not remove its rows stops no other one, and the clear
  // rejects with it as run() does: with its DerivedDatasetError, or with a
  // DerivedDatasetsError. The same clear again is safe, and removes the rest.
  async clear(
    steps: readonly Copy<Target>[] = this.connections.flatMap(
      (connection) => connection.steps,
    ),
  ): Promise<void> {
    for (const copy of await this.#configured(steps, 'cleared'))
      await clearCopy(copy, this.#clock);
    if (steps.length > 0) await this.#forgetDerived();
  }

  // No dataset is skipped for one that failed (ADR 0061), as each compares its
  // own rows with its inputs and makes none of old ones.
  async #forgetDerived(): Promise<void> {
    const failing: DerivedDatasetError[] = [];
    const earlier: DerivedDataset<Target>[] = [];
    for await (const { members, circle } of this.#graph.order(undefined))
      for await (const { member } of members) {
        try {
          await member.refresh({
            copies: this.#copies,
            clock: this.#clock,
            earlier: [...earlier],
            trigger: { kind: 'clear' },
          });
        } catch (error) {
          if (error instanceof EscalatedFailure) throw error;
          failing.push(new DerivedDatasetError(member.name, error, circle));
        }
        earlier.push(member);
      }
    rejectFailing(failing);
  }

  // Before its first pass, each connection's source discovers its streams
  // and each copy is configured with the stream of its name (ADR 0048). A
  // discovery that fails, or takes longer than its limit, fails only its
  // connection, as a read does: each of its copies gets the failure with its
  // type, a transient one is tried again with a new discovery, and the run
  // rejects with a PipelineError. A copy whose stream the source does not
  // have fails alone, as config; the other copies read.
  // Once signal aborts, each pass stops before it claims or prepares its next
  // copy, or at its next message, and is recorded as cancelled, and the run
  // rejects with the signal's reason, as fetch does. A stop that comes after
  // the passes ended only stops the derived data catching up: the run ends as
  // its passes did, and the next refresh goes on.
  // While the passes read, each commit asks for a refresh in the background,
  // so derived data follows a long pass. After the passes, the run refreshes
  // every dataset once more, also when copies or datasets failed. A copy or
  // a dataset that failed for a transient reason, such as a warehouse it
  // could not reach, is tried again on the back-off of a watch's retries,
  // until it succeeds, fails for another reason or met the limit; the run
  // settles only then. A config or a system failure is not tried again: only
  // a person or a fix of the code heals it (ADR 0043). A pass that waits for
  // its permit of the admission begins nothing, and a stop during the wait
  // rejects the run with the signal's reason (ADR 0044). A dataset failure
  // fails only its dataset: it stops no pass and no other dataset, and the
  // refresh after the passes tries it again (ADR 0031). Then a dataset whose
  // last refresh failed rejects the run as itself, since no sync history
  // recorded it: its DerivedDatasetError, or a DerivedDatasetsError when more
  // than one failed. Its message starts with the copies that failed. Else a
  // copy that did not load completely rejects it with a PipelineError. An
  // escalated failure ends each wait for a retry or for a permit and rejects
  // the run as itself once every pass ended, and no refresh runs after it
  // (ADR 0037).
  async run(options?: {
    readonly signal?: AbortSignal;
  }): Promise<CopyResult<Target>[]> {
    const signal = options?.signal;
    const declared = await this.#declare(signal);
    // Aborted with the escalated failure of a pass or of a refresh, or an
    // error that the refreshes did not expect, which ends each wait for a
    // retry, and which the run rejects with.
    const escalation = new AbortController();
    const waits = AbortSignal.any(
      signal === undefined ? [escalation.signal] : [escalation.signal, signal],
    );
    using refreshes = new DerivedRefreshes({
      graph: this.#graph,
      copies: this.#copies,
      clock: this.#clock,
      signal,
      retry: { limit: retryLimit, backoff: retryBackoff },
      escalate: (failure) => escalation.abort(failure),
    });
    let passes: PromiseSettledResult<readonly CopyOutcome<Target>[]>[];
    try {
      passes = await Promise.allSettled(
        declared.map(async (plan) => {
          try {
            return await this.#attempts(plan, signal, waits, () =>
              refreshes.request('commit'),
            );
          } catch (error) {
            if (error instanceof EscalatedFailure) escalation.abort(error);
            throw error;
          }
        }),
      );
    } finally {
      await refreshes.settled();
    }
    escalation.signal.throwIfAborted();
    // A connection rejects only with an error no history recorded, such as
    // the history's own, or with the reason of a stop during a wait for a
    // retry; the run rejects with it once every other connection ended.
    const unrecorded = passes.find(
      (pass): pass is PromiseRejectedResult => pass.status === 'rejected',
    );
    if (unrecorded !== undefined) throw unrecorded.reason;
    const results = passes.flatMap((pass) =>
      pass.status === 'fulfilled' ? pass.value : [],
    );
    // A copy that a newer claim of its checkpoint fenced is cancelled too,
    // with that failure, which the PipelineError below reports.
    if (signal?.aborted === true && results.some(({ cancelled }) => cancelled))
      throw signal.reason;
    await refreshes.refresh();
    escalation.signal.throwIfAborted();
    const copies = results.some(({ failures }) => failures.length > 0)
      ? describeFailures(results)
      : undefined;
    rejectFailing(refreshes.failing, copies);
    if (copies !== undefined) throw new PipelineError(results);
    return results.map(({ failures: _, cancelled: __, ...result }) => result);
  }

  // A watch first installs its sync history and checks its declarations. When
  // that fails for a transient reason, such as a warehouse the history cannot
  // reach, the watch tries again on the back-off of its retries, with no
  // limit: no change of a source starts a watch that never started (ADR 0043).
  // Each connection's source then discovers its streams (ADR 0048). A
  // connection whose discovery fails yields a pass whose copies failed, stops
  // on a config failure, and discovers again on the back-off of the retries
  // on a system or a transient one, while the other connections watch.
  // A stop during a wait ends the watch with no error. Any other failure, and
  // an escalated one, rejects as itself.
  //
  // Then each connection reads the change signals of its own source and runs
  // a pass for what changed. A failed change signal fails only its streams,
  // and its failure is recorded (ADR 0020); a connection whose change signals
  // break the contract stops alone, and its failure is recorded; the rest keep
  // watching. Once every connection stopped, or signal aborts, the recorded
  // failures are thrown together as a WatchError. A system failure of the
  // sync history, such as a warehouse it cannot reach, fails only the pass or
  // the check that met it: the pass is given with that failure and loads
  // again as a failed copy does, a check is skipped, and a failure waits for
  // its record. A config failure of the sync history stops every connection
  // and rejects as itself (ADR 0042). A dataset failure stops nothing: the
  // watch gives it beside the passes once, when the dataset starts to fail,
  // the datasets that read it are skipped (ADR 0061), the others still
  // refresh, and the refresh after the next pass tries it again (ADR 0031).
  // An escalated failure stops every connection, and the watch rejects with
  // it as itself once they stopped (ADR 0037).
  //
  // A copy or a dataset that failed for a transient reason is tried again for
  // as long as the watch runs, and a copy that failed for a system reason
  // until 5 such failures in a row (ADR 0043).
  async *watch({
    signal,
  }: {
    signal: AbortSignal;
  }): AsyncGenerator<WatchEvent<Target>> {
    let declared: readonly Plan<Target>[];
    for (let retries = 0; ; retries += 1) {
      try {
        declared = await this.#declare(signal);
        break;
      } catch (error) {
        if (signal.aborted && error === signal.reason) return;
        if (
          error instanceof EscalatedFailure ||
          this.history.failureType(error) !== 'transient'
        )
          throw error;
      }
      await delay(retryBackoff.duration(retries), {
        clock: this.#clock,
        signal,
      }).catch((stop: unknown) => {
        if (stop !== signal.reason) throw stop;
      });
      if (signal.aborted) return;
    }
    if (signal.aborted) return;
    const controller = new AbortController();
    const watching = AbortSignal.any([signal, controller.signal]);
    const stopped: unknown[] = [];
    // An escalated failure of a refresh, or an error that the refreshes did
    // not expect, aborts the watch before the watch throws it: the merged
    // loops below end only on that abort, so a throw from failures() would
    // wait for them without end.
    let escalated: { readonly failure: unknown } | undefined;
    using refreshes = new DerivedRefreshes({
      graph: this.#graph,
      copies: this.#copies,
      clock: this.#clock,
      signal: watching,
      retry: { limit: Number.POSITIVE_INFINITY, backoff: retryBackoff },
      escalate: (failure) => {
        escalated = { failure };
        controller.abort();
      },
    });
    const passes = interleave(
      declared
        .filter(({ connection }) => connection.steps.length > 0)
        .map((plan) =>
          this.#watch(plan, watching, controller, stopped, () =>
            refreshes.request('commit'),
          ),
        ),
      Number.POSITIVE_INFINITY,
    );
    // A dataset can fail while no pass comes, so its failure is merged with
    // the passes; once every connection stopped, the stop ends the failures.
    const events = interleave<WatchEvent<Target>>(
      [
        (async function* () {
          yield* passes;
          controller.abort();
        })(),
        refreshes.failures(watching),
      ],
      Number.POSITIVE_INFINITY,
    );
    // Advanced by hand: yield* would forward a consumer's early return to the
    // merged loops before the abort that lets idle ones finish.
    try {
      for (
        let next = await events.next();
        !next.done;
        next = await events.next()
      ) {
        if (next.value.kind === 'pass') refreshes.request('pass');
        yield next.value;
      }
    } finally {
      controller.abort();
      await events.return(undefined);
      await refreshes.settled();
    }
    if (escalated !== undefined) throw escalated.failure;
    if (stopped.length > 0)
      throw new WatchError(stopped, stopped.map(errorMessage).join('; '));
  }

  async *#watch(
    declared: Plan<Target>,
    signal: AbortSignal,
    // Stops every connection's watch.
    everyone: AbortController,
    stopped: unknown[],
    committed: () => void,
  ): AsyncGenerator<Pass<Target>> {
    const { connection } = declared;
    // Each pass diffs against the snapshot indexes that the last one left
    // equal to its checkpoints, until the watch of the connection ends (ADR
    // 0049).
    await using snapshots = new SnapshotIndexes();
    // A connection whose source could not describe its streams yields a pass
    // whose copies failed, once for each failure type in a row, as a failed
    // change signal is recorded. It stops on a config failure, which only the
    // user can fix, and tries again on the back-off of the watch's retries on
    // a system or a transient one, while the other connections watch.
    let plan: Plan<Target> = declared;
    for (
      let retries = 0, last: FailureType | undefined;
      plan.kind === 'undiscovered';
      retries += 1
    ) {
      const { failure } = plan;
      if (failure.failureType !== last) {
        last = failure.failureType;
        let result: Pass<Target> | UnrecordedPass<Target>;
        try {
          result = await this.#pass(
            connection,
            [],
            undiscovered(connection, failure),
            signal,
            signal,
            committed,
            snapshots,
          );
        } catch (error) {
          if (signal.aborted && error === signal.reason) return;
          everyone.abort();
          throw error;
        }
        yield result.kind === 'pass'
          ? result
          : this.#unrecorded(connection, result);
      }
      if (failure.failureType === 'config') {
        stopped.push(connectionError(connection, failure.error));
        return;
      }
      try {
        await delay(retryBackoff.duration(retries), {
          clock: this.#clock,
          signal,
        });
      } catch (stop) {
        if (stop === signal.reason) return;
        throw stop;
      }
      let next: Configuring<Target>;
      try {
        next = await this.#configure(connection, signal);
      } catch (stop) {
        if (signal.aborted && stop === signal.reason) return;
        throw stop;
      }
      if (next.kind === 'refused') {
        await this.#recordWatched(
          connection,
          next.failure,
          next.stopped,
          signal,
        );
        stopped.push(connectionError(connection, next.failure));
        return;
      }
      plan = next;
    }
    const copies = plan.configured;
    // A copy whose stream the source does not have, or that does not support
    // its sync mode, fails once, in the first pass, as config.
    let unread = unconfiguredCopies(plan.unconfigured);
    // A connection whose every copy is unconfigured has nothing to watch: one
    // pass records its copies.
    if (copies.length === 0) {
      const result = await this.#pass(
        connection,
        [],
        unread,
        signal,
        signal,
        committed,
        snapshots,
      );
      yield result.kind === 'pass'
        ? result
        : this.#unrecorded(connection, result);
      return;
    }
    const controller = new AbortController();
    const watching = AbortSignal.any([signal, controller.signal]);
    const streams = new Map(
      copies.map(({ configuration: { stream } }) => [stream.name, stream]),
    );
    const pending = new Set<string>();
    // A check vouches for a stream only when nothing changed it, no pass is
    // reading it, and its last copy loaded completely: a stream whose change
    // failed to load stays current only as of before that change.
    const loading = new Set<string>();
    const loaded = new Set<string>();
    // Each stream whose copy last failed for a system or a transient reason:
    // how many times in a row, how many of the last ones in a row for a system
    // reason, and the clock's performance.now() at which the watch loads it
    // again. A retry time is a deadline, which a monotonic clock keeps: a wall
    // clock set back or forward would move it.
    // DerivedRefreshes keeps a copy (docs/copied-retry-deadlines.md).
    const retries = new Map<
      string,
      {
        readonly failures: number;
        readonly system: number;
        readonly at: number;
      }
    >();
    const changed = new Cond();
    // An abort wakes the loop below, whether or not the source heeds it.
    watching.addEventListener('abort', () => changed.broadcast(), {
      once: true,
    });
    // Change signals that cannot be read as declared, which the history
    // records once the connection stopped, and an error that the history
    // raised for a config reason, which stops the whole watch.
    let failure: { readonly error: unknown } | undefined;
    let unrecorded: { readonly error: unknown } | undefined;
    // Change signals that break the contract stop their connection: watching
    // them again would only break it again.
    const broken = (message: string) => {
      failure = { error: new TypeError(message) };
    };
    // Each stream whose change signal failed, from the check that saw it fail
    // until a check reads it again, with the failure type that the history
    // recorded last: the history records it one time for each failure type
    // in a row, so a transient failure does not hide the config one after it.
    const failing = new Map<string, FailureType>();
    // When a check last found each stream unchanged, so each check that the
    // history records vouches for each stream as of its own last check.
    const unchangedAt = new Map<string, Date>();
    // Each stream that a check has told about. As an informer lists before it
    // watches, the first pass waits until every stream had its first check:
    // the first pass reads all streams as one task group, and the first value
    // of each gauge is the baseline for the next checks (ADR 0020).
    const told = new Set<string>();
    // The pipeline reads the source's change signals and decides what each
    // outcome means (ADR 0020).
    const receive = (async () => {
      try {
        // A gauge is the pipeline's from the moment the source gives it, so a
        // source that fails partway through its signals leaves none open. A
        // gauge that stops a helper process can take a moment to stop: the
        // watch waits for it, within the grace of a stopping watch.
        await using gauges = new AsyncDisposableStack();
        const owned = new Set<Gauge>();
        const signals: ChangeSignal[] = [];
        try {
          for (const signal of connection.source.changeSignals(
            [...streams.values()],
            this.#clock,
          )) {
            signals.push(signal);
            if (owned.has(signal.gauge)) continue;
            owned.add(signal.gauge);
            if (isDisposable(signal.gauge)) gauges.use(signal.gauge);
          }
        } catch (error) {
          failure = { error };
          return;
        }
        const contract = brokenSignals(signals, [...streams.values()]);
        if (contract !== undefined) {
          broken(contract);
          return;
        }
        try {
          for await (const outcomes of watchSignals(signals, {
            signal: watching,
            clock: this.#clock,
            failureType: (error) => connection.source.failureType(error),
          })) {
            const at = this.#now();
            for (const [name, outcome] of outcomes) {
              told.add(name);
              if (outcome.state === 'failed') {
                unchangedAt.delete(name);
                const failureType = connection.source.failureType(
                  outcome.error,
                );
                if (failing.get(name) === failureType) continue;
                failing.set(name, failureType);
                try {
                  await this.#recordWatched(
                    connection,
                    outcome.error,
                    covered(
                      copies.filter(({ copy }) => copy.from.name === name),
                    ),
                    watching,
                  );
                } catch (error) {
                  if (!watching.aborted) unrecorded = { error };
                  return;
                }
                continue;
              }
              // A stream whose change signal failed loads again when a check
              // reads the signal again, also with no new value: the history
              // shows the latest attempt of a stream, and only a pass follows
              // the failed one (ADR 0020).
              const recovered = failing.delete(name);
              if (outcome.state === 'changed' || recovered) {
                unchangedAt.delete(name);
                pending.add(name);
              } else unchangedAt.set(name, at);
            }
            if (pending.size > 0 && told.size === streams.size)
              changed.broadcast();
            const current = [...streams.values()].flatMap((stream) => {
              const checkedAt = unchangedAt.get(stream.name);
              return checkedAt !== undefined &&
                loaded.has(stream.name) &&
                !pending.has(stream.name) &&
                !loading.has(stream.name)
                ? [{ stream, at: checkedAt }]
                : [];
            });
            // A check that the history could not record for a system
            // reason is skipped: the next check it records says as much. The
            // history asks for the answers only when it records them, so a
            // check that its limit skips gives none.
            if (current.length > 0)
              try {
                let checks: readonly StreamCheck[] = [];
                await this.history.checked(
                  connection,
                  at,
                  async () => {
                    checks = await checked(connection.source, current);
                    return checks;
                  },
                  { signal: watching, clock: this.#clock },
                );
                this.#recorded(
                  connection,
                  new Map(
                    checks.map(({ stream, upstream }) => [stream, upstream]),
                  ),
                );
              } catch (error) {
                if (this.history.failureType(error) === 'config') {
                  unrecorded = { error };
                  return;
                }
              }
          }
        } catch (error) {
          // A change watcher refuses an interval or a timeout that is not a
          // positive number of milliseconds: a declaration that breaks the
          // contract.
          if (!watching.aborted) failure = { error };
        }
      } finally {
        // The checks ended, so the connection stops watching: the loop of
        // passes below ends at once.
        controller.abort();
        changed.broadcast();
      }
    })();
    try {
      while (
        !watching.aborted &&
        failure === undefined &&
        unrecorded === undefined
      ) {
        for (const [name, { at }] of retries)
          if (at <= this.#clock.performance.now()) pending.add(name);
        if (pending.size === 0) {
          // Each thing that wakes the loop also shows in the checks above, so
          // a wake from before this wait has nothing to tell, and a retry
          // timer that ends before its retry is due makes the loop wait
          // again, not spin.
          // The clock moves on after the check above, so a retry can be due
          // by the time the timer is set: its wait is 0, not a time in the
          // past.
          const due = Math.min(...[...retries.values()].map(({ at }) => at));
          const retrying = Number.isFinite(due)
            ? this.#clock.setTimeout(
                () => changed.broadcast(),
                Math.max(0, due - this.#clock.performance.now()),
              )
            : undefined;
          await changed.wait({ signal: undefined });
          if (retrying !== undefined) this.#clock.clearTimeout(retrying);
          continue;
        }
        const steps = copies.filter(({ copy }) => pending.has(copy.from.name));
        pending.clear();
        for (const { copy } of steps) loading.add(copy.from.name);
        // Like a schedule after a failed sync, watching goes on: each pass
        // reports what did not load, and a retry or the source's next change
        // loads it again. A stopping watch stops the pass it is running, as
        // run({ signal }) does. A watch that stops while the pass waits for
        // its permit ends, as it does at any other wait.
        let result: Pass<Target> | UnrecordedPass<Target>;
        try {
          result = await this.#pass(
            connection,
            steps,
            unread,
            signal,
            signal,
            committed,
            snapshots,
          );
          unread = [];
        } catch (error) {
          if (signal.aborted && error === signal.reason) break;
          throw error;
        }
        const pass =
          result.kind === 'pass'
            ? result
            : this.#unrecorded(connection, result);
        // The retry time of the streams that this pass failed, by how many
        // times in a row each failed: streams that failed together retry in
        // one pass, as the jitter spreads connections, not the streams of
        // one pass (ADR 0042).
        const retryAt = new Map<number, number>();
        for (const { copy, failures } of pass.outcomes) {
          const { name } = copy.from;
          loading.delete(name);
          if (failures.length === 0) loaded.add(name);
          else loaded.delete(name);
          // The wait grows with each failure in a row, of either type. The
          // limit counts the system ones in a row: a pass that failed for a
          // transient reason, also beside a system one, ends their row, as
          // only the next try shows whether the system one is still there.
          const last = retries.get(name);
          const inARow = (last?.failures ?? 0) + 1;
          const failed = (type: FailureType) =>
            failures.some(({ failureType }) => failureType === type);
          const transient = failed('transient');
          const system = transient ? 0 : (last?.system ?? 0) + 1;
          // A success, a failure only the user can fix, or the last system
          // failure the limit allows ends the run of retries. A copy that a
          // newer claim of its checkpoint fenced is not loaded again: two
          // watches would fence each other in turn.
          if (
            (transient || (failed('system') && system < retryLimit)) &&
            !failures.some(
              ({ error }) => error instanceof CheckpointFencedError,
            )
          ) {
            const at =
              retryAt.get(inARow) ??
              this.#clock.performance.now() + retryBackoff.duration(inARow - 1);
            retryAt.set(inARow, at);
            retries.set(name, { failures: inARow, system, at });
          } else retries.delete(name);
        }
        yield pass;
      }
      if (unrecorded !== undefined) throw unrecorded.error;
      if (failure !== undefined) {
        await this.#recordWatched(
          connection,
          failure.error,
          covered(copies),
          signal,
        );
        stopped.push(connectionError(connection, failure.error));
      }
    } catch (error) {
      // An error that the history raised for a config reason, or one that
      // no history recorded by the time the watch stopped: no reader would
      // see it, so every connection stops at once, rather than once each
      // next changes.
      everyone.abort();
      throw error;
    } finally {
      controller.abort();
      const graced = new AbortController();
      await Promise.race([
        receive,
        delay(stopGraceMs, {
          clock: this.#clock,
          signal: graced.signal,
          ref: false,
        }).catch((error: unknown) => {
          if (error !== graced.signal.reason) throw error;
        }),
      ]);
      graced.abort();
    }
  }

  // The passes of one connection in a run: the first reads every copy, and
  // each next one the copies whose last attempt failed for a transient
  // reason, such as a warehouse it could not reach, after the wait of
  // retryBackoff for the attempt, one wait for the copies of the pass, until
  // each loaded or failed otherwise, or retryLimit attempts ran (ADR 0043).
  // A pass that the history could not record for a transient reason is
  // tried again as a whole. Gives the outcome of each copy's last attempt,
  // in the order of the first, with the count and the deleted of all its
  // attempts summed, since the destination keeps what each attempt
  // committed. Rejects with the history's error when it could not record a
  // pass for another reason, or the last attempt of a copy, and with waits'
  // reason when it aborts during a wait.
  async #attempts(
    declared: Plan<Target>,
    signal: AbortSignal | undefined,
    waits: AbortSignal,
    committed: () => void,
  ): Promise<readonly CopyOutcome<Target>[]> {
    const { connection } = declared;
    // A retry diffs against the snapshot indexes that the attempt before it
    // left equal to its checkpoints (ADR 0049).
    await using snapshots = new SnapshotIndexes();
    const outcomes = new Map<Copy<Target>, CopyOutcome<Target>>();
    // The history's error for each copy whose last attempt it did not record.
    const unrecorded = new Map<Copy<Target>, unknown>();
    let plan: Plan<Target> = declared;
    // The copies that the next attempt reads, once the source described them;
    // an unconfigured copy fails once, as config.
    let steps = plan.kind === 'configured' ? plan.configured : [];
    let unread =
      plan.kind === 'configured'
        ? unconfiguredCopies(plan.unconfigured)
        : undiscovered(connection, plan.failure);
    for (let attempt = 1; ; attempt += 1) {
      const result = await this.#pass(
        connection,
        steps,
        unread,
        signal,
        waits,
        committed,
        snapshots,
      );
      if (
        result.kind === 'unrecorded' &&
        this.history.failureType(result.error) !== 'transient'
      )
        throw result.error;
      const pass =
        result.kind === 'pass' ? result : this.#unrecorded(connection, result);
      for (const outcome of pass.outcomes) {
        const before = outcomes.get(outcome.copy);
        outcomes.set(
          outcome.copy,
          before === undefined
            ? outcome
            : {
                ...outcome,
                count: before.count + outcome.count,
                deleted: before.deleted + outcome.deleted,
              },
        );
        if (result.kind === 'unrecorded')
          unrecorded.set(outcome.copy, result.error);
        else unrecorded.delete(outcome.copy);
      }
      // A copy that a newer claim of its checkpoint fenced is not loaded
      // again, as a watch does not load it again.
      const failed = pass.outcomes.filter(
        ({ failures, cancelled }) =>
          !cancelled &&
          failures.some(({ failureType }) => failureType === 'transient') &&
          !failures.some(({ error }) => error instanceof CheckpointFencedError),
      );
      if (failed.length === 0 || attempt === retryLimit) break;
      await delay(retryBackoff.duration(attempt - 1), {
        clock: this.#clock,
        signal: waits,
      });
      if (plan.kind === 'configured') {
        const { configured: copies } = plan;
        steps = copies.filter(({ copy }) =>
          failed.some((outcome) => outcome.copy === copy),
        );
        unread = [];
        continue;
      }
      // A source that could not describe its streams for a transient reason
      // is asked again, as a copy that failed so is read again.
      const next = await this.#configure(connection, waits);
      if (next.kind === 'refused') {
        await this.#recordFailure(
          connection,
          next.failure,
          next.stopped,
          waits,
        ).catch((error: unknown) => {
          throw unrecordedFailure(connection, next.failure, error);
        });
        throw next.failure;
      }
      plan = next;
      if (plan.kind === 'configured') {
        steps = plan.configured;
        unread = unconfiguredCopies(plan.unconfigured);
      } else unread = undiscovered(connection, plan.failure);
    }
    if (unrecorded.size > 0) throw [...unrecorded.values()][0];
    return [...outcomes.values()];
  }

  // One read per pass, never held between watch passes: a long read can
  // block the upstream's own maintenance, such as SQLite WAL checkpoints.
  // committed is told each time a copy of the pass made rows visible.
  // The pass holds a permit of the admission from before it asks its source
  // until its history recorded how it ended. A pass that waits for its permit
  // has begun nothing: when waits aborts, it rejects with waits' reason, and
  // the history records no attempt (ADR 0044).
  async #pass(
    connection: Connection<Target>,
    steps: readonly ConfiguredCopy<Target>[],
    // Copies that the pass declares and fails without a read.
    unread: readonly Unread<Target>[],
    signal: AbortSignal | undefined,
    waits: AbortSignal | undefined,
    committed: () => void,
    // The snapshot indexes that the connection's passes keep (ADR 0049).
    snapshots: SnapshotIndexes,
  ): Promise<Pass<Target> | UnrecordedPass<Target>> {
    using _admitted = await this.#admission.acquire({ signal: waits });
    const { source } = connection;
    // Asked before the read, so a store an app stopped writing is current
    // only as of then.
    const asked = await Promise.all(
      steps.map(async (configured): Promise<Asked<Target>> => {
        try {
          return {
            configured,
            upstream: await source.upstream(configured.configuration.stream),
          };
        } catch (error) {
          return { configured, unknown: { error } };
        }
      }),
    );
    const declared = [
      ...covered(steps),
      ...unread.map(({ copy }) => ({ copy })),
    ];
    let begun:
      { readonly record: RecordedPass<Target> } | { readonly error: unknown };
    try {
      begun = {
        record: await this.history.begin(connection, declared, this.#now(), {
          signal,
          clock: this.#clock,
        }),
      };
    } catch (error) {
      begun = { error };
    }
    await using _record = 'record' in begun ? begun.record : undefined;
    // The pass runs in the stores that subscribers bind to its start, so a
    // subscriber's async context follows the pass's work, as a span's
    // context follows it (Node diagnostics_channel, Channel.runStores). The
    // start is published once the history answered, so a subscriber that
    // reads the history then finds the attempt, and exactly one end follows
    // it on every path (ADR 0056).
    return await tracer.startActiveSpan(
      'elt.pass',
      { attributes: { 'elt.connection': connection.name } },
      async (span) => {
        try {
          return await passChannels.start.runStores(
            new PassStarted(connection),
            async () => {
              let ended: Ended<Target>;
              try {
                ended =
                  'error' in begun
                    ? this.#unread(connection, declared, begun.error)
                    : await this.#read(
                        connection,
                        begun.record,
                        asked,
                        unread,
                        signal,
                        committed,
                        snapshots,
                      );
              } catch (error) {
                span.setStatus({
                  code: SpanStatusCode.ERROR,
                  message: errorMessage(error),
                });
                passChannels.unrecorded.publish(
                  new PassUnrecorded(connection, { kind: 'broken', error }),
                );
                throw error;
              }
              if ('upstreams' in ended) {
                const failed = ended.heard.outcomes.flatMap(
                  ({ copy, failures }) =>
                    failures.length > 0 ? [copy.id ?? copy.from.name] : [],
                );
                if (failed.length > 0)
                  span.setStatus({
                    code: SpanStatusCode.ERROR,
                    message: `${failed.join(', ')} did not load completely`,
                  });
                passChannels.finish.publish(ended.heard);
                this.#recorded(connection, ended.upstreams);
              } else {
                const { end } = ended.heard;
                if (end.kind !== 'broken')
                  span.setAttribute('elt.failure_type', end.failureType);
                span.setStatus({
                  code: SpanStatusCode.ERROR,
                  message: errorMessage(end.error),
                });
                passChannels.unrecorded.publish(ended.heard);
              }
              // Its outcomes, which the end holds, show the copies that it
              // stopped as cancelled.
              if (ended.escalated !== undefined) throw ended.escalated;
              return ended.result;
            },
          );
        } finally {
          span.end();
        }
      },
    );
  }

  // A pass whose start the history could not record: it reads nothing, so
  // each outcome is empty.
  #unread(
    connection: Connection<Target>,
    declared: readonly DeclaredCopy<Target>[],
    error: unknown,
  ): Ended<Target> {
    return {
      heard: new PassUnrecorded(connection, {
        kind: 'unread',
        error,
        failureType: this.#unrecordedType(error),
      }),
      result: {
        kind: 'unrecorded',
        error,
        outcomes: declared.map(({ copy }) => ({
          copy,
          count: 0,
          deleted: 0,
          failures: [],
          cancelled: false,
        })),
      },
      escalated: undefined,
    };
  }

  // Reads the copies of a pass whose start the history recorded, and records
  // how each ended.
  async #read(
    connection: Connection<Target>,
    record: RecordedPass<Target>,
    asked: readonly Asked<Target>[],
    unread: readonly Unread<Target>[],
    signal: AbortSignal | undefined,
    committed: () => void,
    snapshots: SnapshotIndexes,
  ): Promise<Ended<Target>> {
    const { source } = connection;
    const { outcomes: read, escalated } = await replicate(
      source,
      connection.destination,
      asked.flatMap((answer) =>
        'upstream' in answer ? [answer.configured] : [],
      ),
      connection,
      committed,
      signal,
      this.#clock,
      snapshots,
    );
    // A copy whose source could not tell of its upstream was not read: what it
    // would load could not be dated.
    const outcomes: readonly CopyOutcome<Target>[] = Object.freeze([
      ...read,
      ...asked.flatMap((answer) =>
        'unknown' in answer
          ? [
              {
                copy: answer.configured.copy,
                count: 0,
                deleted: 0,
                failures: [
                  {
                    partition: null,
                    error: answer.unknown.error,
                    failureType: source.failureType(answer.unknown.error),
                  },
                ],
                cancelled: false,
              },
            ]
          : [],
      ),
      ...unread.map(({ copy, failure }) => ({
        copy,
        count: 0,
        deleted: 0,
        failures: [failure],
        cancelled: false,
      })),
    ]);
    const upstreams = new Map(
      asked.flatMap((answer) =>
        'upstream' in answer
          ? [[answer.configured.copy.from.name, answer.upstream]]
          : [],
      ),
    );
    try {
      await record.finish(outcomes, upstreams, this.#now());
    } catch (error) {
      // The copies committed once each, and the attempt stays running until
      // the history records it as failed, when it can (ADR 0056).
      return {
        heard: new PassUnrecorded(connection, {
          kind: 'read',
          outcomes,
          error,
          failureType: this.#unrecordedType(error),
        }),
        result: { kind: 'unrecorded', error, outcomes },
        escalated,
      };
    }
    return {
      heard: new PassFinished(connection, outcomes),
      result: Object.freeze({ kind: 'pass', connection, outcomes }),
      upstreams,
      escalated,
    };
  }

  // Publishes which of the answers that the history just recorded differ from
  // the last ones that this pipeline recorded, in one message, and nothing when
  // none does (ADR 0062).
  #recorded(
    connection: Connection<Target>,
    upstreams: ReadonlyMap<string, Upstream>,
  ): void {
    const last = this.#upstreams.getOrInsertComputed(
      connection,
      () => new Map(),
    );
    const changed = new Map(
      [...upstreams].filter(
        ([stream, upstream]) => !isDeepStrictEqual(last.get(stream), upstream),
      ),
    );
    if (changed.size === 0) return;
    for (const [stream, upstream] of changed) last.set(stream, upstream);
    passChannels.upstream.publish(new UpstreamChanged(connection, changed));
  }

  // The failure type of what the history threw, for the end of a pass that it
  // did not record. The end is known, so a history whose failureType() throws
  // does not replace it: it named the error neither config nor transient, and
  // every other failure is a system one.
  #unrecordedType(error: unknown): FailureType {
    try {
      return this.history.failureType(error);
    } catch {
      return 'system';
    }
  }

  // A pass that its sync history could not record fails alone when the
  // history failed for a system or a transient reason, such as a warehouse it
  // cannot reach: each copy gets the history's error with its failure type,
  // so a watch, or a run for a transient one, loads it again as it does a
  // failed copy, and a later pass records the outcome. A config failure of
  // the history rejects (ADR 0042, ADR 0043).
  #unrecorded(
    connection: Connection<Target>,
    { error, outcomes }: UnrecordedPass<Target>,
  ): Pass<Target> {
    const failureType = this.history.failureType(error);
    if (failureType === 'config') throw error;
    return Object.freeze({
      kind: 'pass',
      connection,
      outcomes: Object.freeze(
        outcomes.map((outcome) => ({
          ...outcome,
          failures: [
            ...outcome.failures,
            { partition: null, error, failureType },
          ],
        })),
      ),
    });
  }

  // Records a failure while a watch runs. When the history fails for a
  // system reason, the failure waits, and the watch records it again on the
  // back-off of its retries until the history records it (ADR 0042). It
  // rejects with a SuppressedError that holds both errors when the history
  // fails for a config reason, or when signal aborts while the failure waits.
  async #recordWatched(
    connection: Connection<Target>,
    failure: unknown,
    stopped: readonly DeclaredCopy<Target>[],
    signal: AbortSignal,
  ): Promise<void> {
    for (let retries = 0; ; retries += 1)
      try {
        await this.#recordFailure(connection, failure, stopped, signal);
        return;
      } catch (error) {
        if (this.history.failureType(error) === 'config')
          throw unrecordedFailure(connection, failure, error);
        await delay(retryBackoff.duration(retries), {
          clock: this.#clock,
          signal,
        }).catch((stop: unknown) => {
          throw stop === signal.reason
            ? unrecordedFailure(connection, failure, error)
            : stop;
        });
      }
  }

  // Records a failure as a failed attempt of the copies that it stopped: why
  // a connection could not be configured or stopped, or why the change
  // signal of one stream failed. A failure of a discovery has the failure
  // type that #discover gave it. It rejects with the history's own error
  // when the history cannot.
  async #recordFailure(
    connection: Connection<Target>,
    failure: unknown,
    stopped: readonly DeclaredCopy<Target>[],
    signal: AbortSignal | undefined,
  ): Promise<void> {
    const error = unraised(failure);
    const failureType =
      failure instanceof RaisedFailure
        ? failure.failureType
        : connection.source.failureType(failure);
    {
      await using record = await this.history.begin(
        connection,
        stopped,
        this.#now(),
        { signal, clock: this.#clock },
      );
      await record.fail(error, failureType, this.#now());
    }
    const at = this.#now();
    tracer.startActiveSpan(
      'elt.pass',
      {
        startTime: at,
        attributes: {
          'elt.connection': connection.name,
          'elt.failure_type': failureType,
        },
      },
      (span) => {
        span.setStatus({
          code: SpanStatusCode.ERROR,
          message: errorMessage(error),
        });
        passChannels.failure.publish(
          new PassFailed(connection, error, failureType),
        );
        span.end(at);
      },
    );
  }

  // The streams of a source as it describes them now, within
  // discoveryLimitMs on the pipeline's clock. A discovery that the limit
  // stops is a transient failure, and any other failure of the source has
  // the source's failure type, as a RaisedFailure; a stop of signal rejects
  // with its reason.
  async #discover(
    source: Source,
    signal: AbortSignal | undefined,
  ): Promise<Catalog> {
    const limit = new AbortController();
    const timer = this.#clock.setTimeout(
      () =>
        limit.abort(
          new DOMException(
            `Source ${source.identity} did not describe its streams within ${discoveryLimitMs / 60_000} minutes`,
            'TimeoutError',
          ),
        ),
      discoveryLimitMs,
    );
    try {
      return await source.discover({
        signal:
          signal === undefined
            ? limit.signal
            : AbortSignal.any([signal, limit.signal]),
      });
    } catch (error) {
      if (signal?.aborted === true && error === signal.reason) throw error;
      throw limit.signal.aborted && error === limit.signal.reason
        ? new RaisedFailure(error, 'transient')
        : raisedFrom(source, error);
    } finally {
      this.#clock.clearTimeout(timer);
    }
  }

  // A connection as its source describes its streams now: its copies
  // configured; why the source could not describe them, a RaisedFailure with
  // its failure type; or a copy refused, with the copies that the refusal
  // stopped. A stop of signal, and an escalated failure, reject.
  async #configure(
    connection: Connection<Target>,
    signal: AbortSignal | undefined,
  ): Promise<Configuring<Target>> {
    let catalog: Catalog;
    try {
      catalog = await this.#discover(connection.source, signal);
    } catch (failure) {
      if (failure instanceof RaisedFailure)
        return { kind: 'undiscovered', connection, failure };
      throw failure;
    }
    try {
      return {
        kind: 'configured',
        connection,
        ...connection.configure(catalog),
      };
    } catch (failure) {
      return {
        kind: 'refused',
        connection,
        failure,
        stopped: declaredOf(connection, catalog.streams),
      };
    }
  }

  // Every source discovers its streams, side by side and each within
  // discoveryLimitMs, and every declaration is configured and checked,
  // before any connection reads (ADR 0048). A wiring mistake, a copy that
  // its source or its destination refuses, stops the whole pipeline: each
  // connection that made one records why, in a history installed first, and
  // the first rejects. A copy whose stream is unknown or does not support its
  // sync mode fails alone, as config. A source that could not describe
  // its streams fails only its connection, whose attempt records it. Every
  // derived dataset is checked against the copies that the pipeline declares,
  // which no discovery changes. A stop of signal rejects with its reason and
  // records nothing.
  async #declare(
    signal: AbortSignal | undefined,
  ): Promise<readonly Plan<Target>[]> {
    this.#assertDistinct();
    for (const connection of this.connections)
      this.history.validate(connection);
    try {
      await this.history.install(this.connections, this.#now(), {
        signal,
        clock: this.#clock,
      });
    } catch (error) {
      signal?.throwIfAborted();
      throw error;
    }
    const results = await Promise.all(
      this.connections.map((connection) => this.#configure(connection, signal)),
    );
    signal?.throwIfAborted();
    const refused = results.filter((result) => result.kind === 'refused');
    for (const { connection, failure, stopped } of refused)
      await this.#recordFailure(connection, failure, stopped, signal).catch(
        (unrecorded: unknown) => {
          throw unrecordedFailure(connection, failure, unrecorded);
        },
      );
    const [first] = refused;
    if (first !== undefined) throw first.failure;
    const plans = results.filter((result) => result.kind !== 'refused');
    const wiring = {
      copies: this.#copies,
      configured: plans.flatMap((plan) =>
        plan.kind === 'configured' ? plan.configured : [],
      ),
    };
    for (const dataset of this.#declared) {
      dataset.validate(wiring);
      if (dataset instanceof CompositeDataset)
        for (const member of dataset.members) member.validate(wiring);
    }
    return Object.freeze(plans);
  }

  // Copies of this pipeline as their connections configure them now, with
  // the streams that their sources discover, so a reset or a clear changes
  // nothing until each copy it names is this pipeline's and valid.
  async #configured(
    steps: readonly Copy<Target>[],
    verb: 'reset' | 'cleared',
  ): Promise<readonly ConfiguredCopy<Target>[]> {
    this.#assertDistinct();
    const plans = await Promise.all(
      this.connections
        .filter((connection) =>
          steps.some((copy) => connection.steps.includes(copy)),
        )
        .map(async (connection) =>
          connection.configure(
            await this.#discover(connection.source, undefined).catch(
              (error: unknown) => {
                throw unraised(error);
              },
            ),
          ),
        ),
    );
    const configured = plans.flatMap((plan) => plan.configured);
    const unconfigured = plans.flatMap((plan) => plan.unconfigured);
    return steps.map((copy) => {
      const refused = unconfigured.find((each) => each.copy === copy);
      if (refused !== undefined) throw refused.error;
      const found = configured.find((each) => each.copy === copy);
      if (found === undefined)
        throw new TypeError(`Only this pipeline's copies can be ${verb}`);
      return found;
    });
  }

  // The time of an event the history records, on the pipeline's clock.
  #now(): Date {
    return new Date(this.#clock.Date.now());
  }

  #assertDistinct(): void {
    const names = this.connections.map(({ name }) => name);
    if (new Set(names).size !== names.length)
      throw new TypeError('Pipeline connection names must be distinct');
    const ids = this.connections
      .flatMap(({ steps }) => steps.map(({ id }) => id))
      .filter((id) => id !== undefined);
    if (new Set(ids).size !== ids.length)
      throw new TypeError('Pipeline copy IDs must be distinct');
    // A composite's own name and each of its members' names, since a
    // failure names the composite and each member keeps its own relations.
    const derived = this.#declared.flatMap((dataset) =>
      dataset instanceof CompositeDataset
        ? [dataset.name, ...dataset.members.map(({ name }) => name)]
        : [dataset.name],
    );
    if (new Set(derived).size !== derived.length)
      throw new TypeError('Pipeline derived dataset names must be distinct');
  }
}

// A failure that the sync history could not record: the SuppressedError
// holds the history's error and the failure, as a failed dispose does.
function unrecordedFailure(
  connection: Connection<DestinationTarget>,
  failure: unknown,
  error: unknown,
): SuppressedError {
  return new SuppressedError(
    error,
    failure,
    `Connection ${connection.name} stopped (${errorMessage(failure)}), and its sync history could not record why: ${errorMessage(error)}`,
  );
}

function connectionError(
  connection: Connection<DestinationTarget>,
  cause: unknown,
): Error {
  return new Error(`Connection ${connection.name}: ${errorMessage(cause)}`, {
    cause,
  });
}

// The streams that checks found unchanged, each with what its source answers of
// its upstream now. A stream whose source cannot tell is left out: the check
// does not vouch for it.
async function checked(
  source: Source,
  checks: readonly { readonly stream: Stream; readonly at: Date }[],
): Promise<StreamCheck[]> {
  const answers = await Promise.allSettled(
    checks.map(({ stream }) => source.upstream(stream)),
  );
  return checks.flatMap(({ stream, at }, index) => {
    const answer = answers[index];
    return answer?.status === 'fulfilled'
      ? [{ stream: stream.name, at, upstream: answer.value }]
      : [];
  });
}

function isDisposable(value: object): value is Disposable | AsyncDisposable {
  return Symbol.dispose in value || Symbol.asyncDispose in value;
}

// What a failed discovery wraps: the error of the source or of its limit.
function unraised(error: unknown): unknown {
  return error instanceof RaisedFailure ? error.error : error;
}

// The copies of a connection whose source could not describe its streams,
// each stream once, as one read covers it once: each fails with the failure
// of the discovery, with its failure type.
function undiscovered<Target extends DestinationTarget>(
  connection: Connection<Target>,
  { error, failureType }: RaisedFailure,
): Unread<Target>[] {
  return connection.steps
    .filter(
      (copy, index, steps) =>
        steps.findIndex(({ from }) => from.name === copy.from.name) === index,
    )
    .map((copy) => ({
      copy,
      failure: { partition: null, error, failureType },
    }));
}

// The copies the run could not configure: each fails as config, as a table
// that a revoked grant hides fails alone (ADR 0048).
function unconfiguredCopies<Target extends DestinationTarget>(
  copies: readonly Unconfigured<Target>[],
): Unread<Target>[] {
  return copies.map(({ copy, error }) => ({
    copy,
    failure: { partition: null, error, failureType: 'config' },
  }));
}

// What a pass declares of configured copies: each with what a pass over its
// stream covers.
function covered<Target extends DestinationTarget>(
  copies: readonly ConfiguredCopy<Target>[],
): DeclaredCopy<Target>[] {
  return copies.map(({ connection, copy, configuration }) => ({
    copy,
    coverage: connection.source.coverage(configuration.stream),
  }));
}

// The copies of a connection that a failed configuration stopped, each
// stream once, as one read covers it once: a connection that copies a stream
// twice fails its configuration for that, and the history still records
// why. A copy whose stream streams holds is covered; one whose stream the run
// never described is declared by its name and modes alone (ADR 0048).
function declaredOf<Target extends DestinationTarget>(
  connection: Connection<Target>,
  streams: readonly Stream[],
): DeclaredCopy<Target>[] {
  return connection.steps
    .filter(
      (copy, index, steps) =>
        steps.findIndex(({ from }) => from.name === copy.from.name) === index,
    )
    .map((copy) => {
      const stream = streams.find(({ name }) => name === copy.from.name);
      return stream === undefined
        ? { copy }
        : { copy, coverage: connection.source.coverage(stream) };
    });
}

import { type Backoff, Cond, Latch, delay } from '@zukhruf/async';

import type { Claim } from './claim.ts';
import type { PipelineClock } from './clock.ts';
import { type DeclaredDataset, declaredMembers } from './composite-dataset.ts';
import type { ConnectionCopy } from './configured-copy.ts';
import {
  type DatasetFailure,
  type DerivedDataset,
  DerivedDatasetError,
  type MakingTrigger,
} from './derived-dataset.ts';
import { type DerivedGraph, told } from './derived-graph.ts';
import type { Taken } from './derived-lineage.ts';
import { warnUnrecorded } from './derived-status.ts';
import { EscalatedFailure } from './escalated-failure.ts';
import { LineageRecorder } from './lineage-recorder.ts';
import { RefreshFailed, passChannels } from './pass-channels.ts';
import { TakenError } from './taken-error.ts';
import type { Target as DestinationTarget } from './target.ts';

// No refresh runs, and no dataset waits for a retry.
class Idle {}

// A refresh runs; done opens once it ended.
class Running {
  readonly done: Latch;
  constructor(done: Latch) {
    this.done = done;
  }
}

// A refresh escalated a failure, or an error that the refreshes did not
// expect: no refresh runs again, as an actor whose supervisor escalated stays
// suspended (ADR 0037).
class Escalated {}

// A clear refreshes the datasets itself (Pipeline.clear).
type Kind = MakingTrigger['kind'];

// A refresh runs and a copy asked for one more while it ran: one follows, of
// the strongest kind asked, since a pass refresh does what a commit refresh
// does and more.
class Queued {
  readonly done: Latch;
  readonly kind: Kind;
  constructor(done: Latch, kind: Kind) {
    this.done = done;
    this.kind = kind;
  }
}

// No refresh runs, and a dataset that failed for a transient reason waits for
// its retry; aborting ended stops the wait.
class Waiting {
  readonly ended = new AbortController();
}

// When a pipeline tries a dataset again after it failed for a transient
// reason: the pipeline's policy for its retries.
type RetryPolicy = {
  // The failures in a row after which the dataset waits for the next pass:
  // infinite in a watch, which no next run follows.
  readonly limit: number;
  readonly backoff: Backoff;
};

// A pipeline's refreshes of its derived datasets. In the background, one
// refresh runs at a time, and a copy that commits while one runs asks for one
// more, so no pass waits on them, as a build watcher keeps one rebuild queued
// and Spark's default trigger starts the next micro-batch once the last one
// ended. A dataset failure fails only its dataset, a bulkhead as dbt keeps
// one: the datasets that read the failed one, also through others, are skipped
// and keep their data until it recovers, and the others still refresh (ADR
// 0031, ADR 0061). A composite is one dataset in the bulkhead: its first failed
// member fails it, and the members after that one are skipped (ADR 0034). A
// dataset that failed for a transient
// reason, such as a warehouse it could not reach, is tried again once its
// retry is due, on the policy's back-off, until it succeeds, fails for
// another reason or met the limit, as a watch loads a failed copy again
// (ADR 0043). A refresh that signal's abort ended is no failure. An escalated
// failure passes the bulkhead: it stops its refresh, and escalate gets it,
// after which no copy's request starts a refresh (ADR 0037). So does an error
// that the refreshes did not expect, such as a throw of a dataset's
// failureType, as an actor's supervisor escalates a failure that it has no
// rule for: the run or the watch rejects with it, and no refresh hides it.
export class DerivedRefreshes<
  Target extends DestinationTarget,
> implements Disposable {
  readonly #graph: DerivedGraph<Target>;
  readonly #copies: readonly ConnectionCopy<Target>[];
  readonly #clock: PipelineClock;
  readonly #signal: AbortSignal | undefined;
  readonly #retry: RetryPolicy;
  readonly #escalate: (failure: unknown) => void;
  #state: Idle | Running | Queued | Waiting | Escalated = new Idle();
  // Each dataset's keys that commit refreshes tried since the last pass
  // refresh, for each member of a composite its own; the memory of the
  // passes that run, which ends with them.
  readonly #tried = new Map<DerivedDataset<Target>, Set<string>>();
  // Each declared dataset whose last refresh failed: its error, and the kind of
  // that refresh.
  readonly #failing = new Map<
    DeclaredDataset<Target>,
    {
      readonly error: DerivedDatasetError;
      readonly kind: Kind;
    }
  >();
  // What each dataset was taken as by its last claim here, until the run or the
  // watch ends, so none is taken back from a later run.
  readonly #taken = new Map<DerivedDataset<Target>, Taken>();
  // Each dataset whose own last refresh failed, of a composite the member, and
  // its error. A composite still fails while a retry of it goes on past that
  // member.
  readonly #broken = new Map<DerivedDataset<Target>, unknown>();
  // Each dataset, of a composite the member, whose loss to another definition
  // #started got, and that did not succeed since: the error of its declared
  // dataset for that loss.
  readonly #lost = new Map<DerivedDataset<Target>, DerivedDatasetError>();
  // Each dataset that the last refresh skipped: by, the failed dataset that is
  // the cause, also through other skipped ones, as dbt names it;
  // kind, 'pass' once a refresh of that kind skipped it, so the refresh that
  // follows the recovery does what it missed; recorded, whether its derived
  // status tells so. It is no failure: a commit refresh does not pass over it,
  // no run rejects with it, only with a loss from before it, and no watch gives
  // it.
  readonly #skipped = new Map<
    DerivedDataset<Target>,
    {
      readonly by: DerivedDataset<Target>;
      readonly kind: Kind;
      readonly recorded: boolean;
    }
  >();
  // Each dataset that failed and did not succeed since: how many times in a row
  // it failed for a transient reason, 0 once it waits for the next pass. A skip
  // does not end the run of failures, so a dataset above that fails every
  // second time cannot take the limit of the retries away.
  readonly #failures = new Map<DeclaredDataset<Target>, number>();
  // The clock's performance.now() at which a dataset that failed for a transient
  // reason is tried again. A retry time is a deadline, which a monotonic clock
  // keeps. A copy of the watch's retries (docs/copied-retry-deadlines.md).
  readonly #retryAt = new Map<DeclaredDataset<Target>, number>();
  // Each dataset that started to fail, until failures() gives it: one for
  // each run of failures, as the watch records a failed change signal once. A
  // loss to another definition is one more, since no status tells it.
  readonly #started: DatasetFailure[] = [];
  readonly #failed = new Cond();
  // Wakes each wait of refresh() once the state changed.
  readonly #changed = new Cond();

  constructor({
    graph,
    copies,
    clock,
    signal,
    retry,
    escalate,
  }: {
    graph: DerivedGraph<Target>;
    copies: readonly ConnectionCopy<Target>[];
    clock: PipelineClock;
    signal: AbortSignal | undefined;
    retry: RetryPolicy;
    // Called once, with the escalated failure of a refresh or an error that
    // the refreshes did not expect.
    escalate: (failure: unknown) => void;
  }) {
    this.#graph = graph;
    this.#copies = copies;
    this.#clock = clock;
    this.#signal = signal;
    this.#retry = retry;
    this.#escalate = escalate;
  }

  // The error of each declared dataset that a run rejects with, in declared
  // order. A loss stays the answer after a later failure or skip, as a fenced
  // producer of Kafka stays fenced: a host that does not learn of it starts
  // again and takes the dataset back.
  get failing(): readonly DerivedDatasetError[] {
    return this.#graph.datasets.flatMap((dataset) => {
      const [lost] = declaredMembers(dataset).flatMap(
        (member) => this.#lost.get(member) ?? [],
      );
      return lost ?? this.#failing.get(dataset)?.error ?? [];
    });
  }

  // A request ends the wait for a retry: the refresh it starts tries each
  // dataset whose retry is due.
  request(kind: Kind): void {
    const state = this.#state;
    if (this.#graph.datasets.length === 0 || state instanceof Escalated) return;
    if (state instanceof Idle || state instanceof Waiting) {
      if (state instanceof Waiting) state.ended.abort();
      const done = new Latch();
      this.#state = new Running(done);
      void this.#run(done, kind);
      return;
    }
    this.#state = new Queued(
      state.done,
      state instanceof Queued && state.kind === 'pass' ? 'pass' : kind,
    );
  }

  // Once the refresh that runs ended; a wait for a retry is no refresh.
  async settled(): Promise<void> {
    if (this.#state instanceof Running || this.#state instanceof Queued)
      await this.#state.done.wait();
  }

  // Refreshes every dataset once more for the passes that ended, as the end
  // of a run, once the refresh in the background ended, and then each dataset
  // that failed for a transient reason again once its retry is due, until no
  // dataset waits for a retry or a refresh escalated.
  async refresh(): Promise<void> {
    this.request('pass');
    while (!(this.#state instanceof Idle || this.#state instanceof Escalated))
      await this.#changed.wait({ signal: undefined });
  }

  // Each dataset that started to fail, as its refresh ended, until signal
  // aborts.
  async *failures(signal: AbortSignal): AsyncGenerator<DatasetFailure> {
    while (!signal.aborted) {
      const failure = this.#started.shift();
      if (failure !== undefined) {
        yield failure;
        continue;
      }
      await this.#failed.wait({ signal }).catch((error: unknown) => {
        if (error !== signal.reason) throw error;
      });
    }
  }

  // Ends the wait for a retry, so no timer outlives the run or the watch.
  [Symbol.dispose](): void {
    if (!(this.#state instanceof Waiting)) return;
    this.#state.ended.abort();
    this.#state = new Idle();
    this.#changed.broadcast();
  }

  // Every dataset in the order of the graph, each after the ones it reads.
  async #refresh(kind: Kind, lineage: LineageRecorder<Target>): Promise<void> {
    // Every dataset that the order gave before, refreshed or not, with the
    // members of each composite in their place.
    const earlier: DerivedDataset<Target>[] = [];
    // The retry time of the datasets that this refresh failed for a
    // transient reason, by how many times in a row each failed: one deadline
    // for them, as for the copies that failed in one pass (ADR 0042).
    const retryAt = new Map<number, number>();
    for await (const { dataset, members, circle } of this.#graph.order(
      this.#signal,
    )) {
      const turn = this.#turn(dataset, kind);
      // The failed member, which skips the members after it.
      let failed: DerivedDataset<Target> | undefined;
      for await (const { member, reads } of members) {
        const before = [...earlier];
        earlier.push(member);
        // It stays failed until it is tried again, whatever fails above it.
        if (turn === undefined && this.#broken.has(member)) {
          failed = member;
          continue;
        }
        const by = this.#cause(told(reads), before) ?? failed;
        if (by !== undefined) {
          await this.#skip(dataset, member, by, turn ?? kind, (skip) =>
            lineage.skip(member, { answer: reads, earlier: before }, skip),
          );
          if (this.#signal?.aborted === true) return;
          continue;
        }
        const skipped = this.#skipped.get(member);
        // A refresh that passes over a composite still refreshes the members
        // whose cause is gone.
        if (turn === undefined && skipped === undefined) continue;
        const as = skipped?.kind === 'pass' ? 'pass' : (turn ?? kind);
        const tried = this.#tried.get(member) ?? new Set<string>();
        this.#tried.set(member, tried);
        try {
          await lineage.refresh(
            member,
            { answer: reads, earlier: before },
            (claim, leavesForeignRow) =>
              member.refresh({
                copies: this.#copies,
                clock: this.#clock,
                earlier: before,
                signal: this.#signal,
                trigger: { kind: as, tried, claim, leavesForeignRow },
              }),
          );
        } catch (error) {
          // A stop is not the dataset's failure.
          if (this.#signal?.aborted === true) return;
          if (error instanceof EscalatedFailure) throw error;
          // The refresh that tries it again tries again the inputs that the
          // failed refresh took, which no output records.
          this.#tried.delete(member);
          this.#fail(dataset, member, as, { error, circle }, retryAt);
          failed = member;
          continue;
        }
        if (this.#signal?.aborted === true) return;
        this.#broken.delete(member);
        this.#lost.delete(member);
        this.#skipped.delete(member);
        // The passes it followed ended, and their memory with them.
        if (as === 'pass') this.#tried.delete(member);
      }
      if (this.#signal?.aborted === true) return;
      if (failed !== undefined || turn === undefined) continue;
      this.#failing.delete(dataset);
      this.#retryAt.delete(dataset);
      // A dataset with a skipped member did not succeed, so its run of failures
      // goes on.
      if (
        declaredMembers(dataset).every((member) => !this.#skipped.has(member))
      )
        this.#failures.delete(dataset);
    }
  }

  // As which kind a refresh of kind refreshes a dataset, or undefined when it
  // passes over the dataset. A failed dataset waits for the refresh after the
  // passes, as a failed input does, so a dataset that always fails is tried
  // once a pass. One that failed for a transient reason is tried before that
  // once its retry is due, as the kind of refresh that failed.
  #turn(dataset: DeclaredDataset<Target>, kind: Kind): Kind | undefined {
    const failing = this.#failing.get(dataset);
    if (kind === 'pass' || failing === undefined) return kind;
    const at = this.#retryAt.get(dataset);
    return at === undefined || at > this.#clock.performance.now()
      ? undefined
      : failing.kind;
  }

  // The failed dataset that skips a dataset that told that it reads reads, or
  // undefined when none does. Only a read that the order gave before counts: else
  // the datasets of a circle, which a link too many can make, would skip each
  // other for ever.
  #cause(
    reads: readonly DerivedDataset<Target>[],
    before: readonly DerivedDataset<Target>[],
  ): DerivedDataset<Target> | undefined {
    for (const read of reads) {
      if (!before.includes(read)) continue;
      if (this.#broken.has(read)) return read;
      const skipped = this.#skipped.get(read);
      if (skipped !== undefined) return skipped.by;
    }
    return undefined;
  }

  // Skips a member of a dataset, in a refresh of kind, and records it when by is
  // another cause than before. When its store refused that, a pass refresh tries
  // it again: a commit refresh would wait for a store that gives no answer once
  // for each skipped dataset. A member that failed is tried again now, so its
  // status tells what the pipeline waits for. When a later run took by, the
  // status of member can be of that run, so it records nothing.
  async #skip(
    dataset: DeclaredDataset<Target>,
    member: DerivedDataset<Target>,
    by: DerivedDataset<Target>,
    kind: Kind,
    withClaim: (skip: (claim: Claim) => Promise<void>) => Promise<void>,
  ): Promise<void> {
    const failed = this.#broken.delete(member)
      ? this.#failing.get(dataset)?.kind
      : undefined;
    if (failed !== undefined) {
      this.#failing.delete(dataset);
      this.#retryAt.delete(dataset);
    }
    if (kind === 'pass') this.#tried.delete(member);
    const before = this.#skipped.get(member);
    const missed = [kind, failed, before?.kind].includes('pass')
      ? 'pass'
      : 'commit';
    let recorded = before?.by === by && before.recorded;
    if (
      !(this.#broken.get(by) instanceof TakenError) &&
      (before?.by !== by || (!recorded && kind === 'pass'))
    )
      try {
        await withClaim((claim) =>
          member.skip({
            by: by.name,
            claim,
            clock: this.#clock,
            signal: this.#signal,
          }),
        );
        recorded = true;
      } catch (error) {
        if (this.#signal?.aborted === true) return;
        warnUnrecorded('skipped', error);
      }
    this.#skipped.set(member, { by, kind: missed, recorded });
  }

  // Records that a refresh failed a member of a dataset, which it refreshed as
  // the kind as, and when the dataset is tried again. The error of a composite
  // names the member, and the member tells the type of its own error.
  #fail(
    dataset: DeclaredDataset<Target>,
    member: DerivedDataset<Target>,
    as: Kind,
    failure: {
      readonly error: unknown;
      readonly circle: readonly string[] | undefined;
    },
    retryAt: Map<number, number>,
  ): void {
    const type =
      failure.error instanceof TakenError
        ? failure.error.type
        : member.failureType(failure.error);
    const error =
      member === dataset
        ? failure.error
        : new DerivedDatasetError(member.name, failure.error, undefined);
    const declared = new DerivedDatasetError(
      dataset.name,
      error,
      failure.circle,
    );
    const before = this.#failures.get(dataset);
    const loses =
      failure.error instanceof TakenError &&
      type === 'config' &&
      !this.#lost.has(member);
    if (loses) this.#lost.set(member, declared);
    if (before === undefined || loses) {
      this.#started.push({ kind: 'refresh', dataset: dataset.name, error });
      this.#failed.broadcast();
      passChannels.refreshFailure.publish(
        new RefreshFailed(dataset.name, error, type),
      );
    }
    this.#skipped.delete(member);
    // The members after it wait for it now, also one that failed before.
    for (const other of declaredMembers(dataset)) this.#broken.delete(other);
    this.#broken.set(member, failure.error);
    this.#failing.set(dataset, { error: declared, kind: as });
    // A failure that is not transient, or the last failure the limit allows,
    // ends the run of retries.
    const inARow = (before ?? 0) + 1;
    if (type !== 'transient' || inARow >= this.#retry.limit) {
      this.#failures.set(dataset, 0);
      this.#retryAt.delete(dataset);
      return;
    }
    const at =
      retryAt.get(inARow) ??
      this.#clock.performance.now() + this.#retry.backoff.duration(inARow - 1);
    retryAt.set(inARow, at);
    this.#failures.set(dataset, inARow);
    this.#retryAt.set(dataset, at);
  }

  // Refreshes once, and once more while a copy asked for it; then waits for
  // the first retry that is due, if any.
  async #run(done: Latch, first: Kind): Promise<void> {
    try {
      // A copy can ask for one more while the lineage closes too.
      for (
        let kind: Kind | undefined = first;
        kind !== undefined;
        kind = this.#takeQueued()
      ) {
        await using lineage = new LineageRecorder({
          datasets: this.#graph.datasets.flatMap(declaredMembers),
          taken: this.#taken,
          signal: this.#signal,
        });
        for (
          let next: Kind | undefined = kind;
          next !== undefined;
          next = this.#takeQueued()
        )
          await this.#refresh(next, lineage);
      }
    } catch (error) {
      // In one step, so a caller that sees no refresh run has been told.
      this.#state = new Escalated();
      this.#escalate(error);
    } finally {
      if (!(this.#state instanceof Escalated)) this.#rest();
      this.#changed.broadcast();
      done.open();
    }
  }

  // The kind of the refresh that a copy asked for, which runs from now on.
  #takeQueued(): Kind | undefined {
    if (!(this.#state instanceof Queued) || this.#signal?.aborted)
      return undefined;
    const { done, kind } = this.#state;
    this.#state = new Running(done);
    return kind;
  }

  // Waits for the first retry that is due, or is idle when none is, or when
  // signal aborted.
  #rest(): void {
    const due = Math.min(...this.#retryAt.values());
    if (!Number.isFinite(due) || this.#signal?.aborted === true) {
      this.#state = new Idle();
      return;
    }
    const waiting = new Waiting();
    this.#state = waiting;
    void this.#wait(waiting, due);
  }

  // Asks for a commit refresh once the retry at at is due, which tries each
  // dataset whose retry is due. A request, a dispose or an abort of signal
  // ends the wait before that.
  async #wait(waiting: Waiting, at: number): Promise<void> {
    const signal =
      this.#signal === undefined
        ? waiting.ended.signal
        : AbortSignal.any([waiting.ended.signal, this.#signal]);
    try {
      // A retry that came due while the refreshes ran, or across a sleep, is
      // due now: its wait is 0, not a time in the past.
      await delay(Math.max(0, at - this.#clock.performance.now()), {
        clock: this.#clock,
        signal,
      });
    } catch (error) {
      if (error !== signal.reason) throw error;
      // A request or a dispose ended it and moved on; an abort of signal
      // leaves the refreshes idle.
      if (this.#state === waiting) {
        this.#state = new Idle();
        this.#changed.broadcast();
      }
      return;
    }
    if (this.#state === waiting) this.request('commit');
  }
}

import {
  CheckpointFencedError,
  CheckpointStore,
  ConsumerGroup,
  type Engine,
  type Json,
  type PartitionContext,
  type Write,
} from '@zukhruf/checkpoint';
import { SqliteDatabase } from '@zukhruf/database/sqlite';
import { open } from '@zukhruf/sqlite-open';

import type { PipelineClock } from './clock.ts';
import { type ConfiguredCopy, checkpointStream } from './configured-copy.ts';
import type { Connection } from './connection.ts';
import type { CopyConfiguration } from './copy-configuration.ts';
import { type CopyPosition, copyPosition } from './copy-position.ts';
import type { CopyOutcome } from './copy.ts';
import type { Destinations, Load } from './destination.ts';
import { EscalatedFailure } from './escalated-failure.ts';
import { FileTransfer } from './file-transfer.ts';
import { lossless, wellFormed } from './lossless-json.ts';
import type { Partition } from './partition.ts';
import { CopyProgress, passChannels } from './pass-channels.ts';
import {
  RaisedFailure,
  raised,
  raisedFrom,
  raisedUnlessStopped,
} from './raised-failure.ts';
import type { ClaimedStates, SnapshotIndexes } from './snapshot-indexes.ts';
import {
  type DeleteMessage,
  type KeyValue,
  type ListedPartition,
  type PartitionStates,
  type ReadMessage,
  type ResumedPartition,
  type Source,
  StreamStatus,
} from './source.ts';
import {
  StreamChangeError,
  changedDeclarations,
  declarationsOf,
} from './stream-change.ts';
import type { Stream } from './stream.ts';
import type { Target as DestinationTarget } from './target.ts';
import type {
  DeleteOperation,
  LoadFailure,
  Stage,
  WriteOperation,
} from './writer.ts';

// One partition of a copy's checkpoint, as this run claimed it, its map
// states, and the position it last committed or read.
type Claimed<States extends PartitionStates> = ListedPartition & {
  readonly states: States;
  position: CopyPosition | undefined;
};

// A copy that has not reported how it ended.
class Reporting {}

// A copy that reported how it ended, once.
class Settled {}

// One copy's side of a replication: its stage, what it committed, what is
// pending since the last commit, and what did not load.
class Replicated<Target extends DestinationTarget, E extends Engine> {
  stage: Stage<E> | undefined;
  readonly emitted = { count: 0, deleted: 0 };
  readonly committed = { count: 0, deleted: 0 };
  readonly pending = { count: 0, deleted: 0 };
  readonly failures: LoadFailure[] = [];
  // Nothing commits after a failed read until the next checkpoint: a full
  // refresh has none, so any failure keeps the previous target.
  failed = false;
  // Nothing was applied since the last commit.
  clean = false;
  // The stage failed; the stream's remaining messages are ignored.
  broken = false;
  started = false;
  ended = false;
  // The run's signal, or a newer claim of its checkpoint, stopped the copy
  // before it ended.
  cancelled = false;
  // The partitions of the copy's checkpoint that this run claimed, by scope,
  // in the order the read reads them; a full refresh claims none.
  claims = new Map<string, Claimed<ClaimedStates<E>>>();
  // What each partition that the read reads resumes from, in its order.
  resumed: readonly ResumedPartition[] = [];
  // The checkpoints of partitions no longer listed are reset after the
  // stream's first commit.
  pruned = false;
  #progress: Reporting | Settled = new Reporting();
  #deletions?: (message: DeleteMessage) => DeleteOperation;

  readonly configured: ConfiguredCopy<Target>;
  // Told each time the copy made rows visible in its target.
  readonly published: () => void;
  readonly files: FileTransfer;
  readonly #source: Source;
  // Stops the read that the copy is part of.
  readonly #escalate: (failure: EscalatedFailure) => void;

  constructor(
    configured: ConfiguredCopy<Target>,
    source: Source,
    destination: Destinations<Target>[E],
    published: () => void,
    escalate: (failure: EscalatedFailure) => void,
  ) {
    const { copy, configuration } = configured;
    this.configured = configured;
    this.published = published;
    this.#source = source;
    this.#escalate = escalate;
    this.files = new FileTransfer(
      source,
      configuration.fileReads,
      destination.location(copy.to),
      copy.writer(source),
    );
  }

  get stream(): Stream {
    return this.configured.configuration.stream;
  }

  // Checks each DELETE of the copy. Built at the first one, when the copy
  // is known to be valid.
  get deletions(): (message: DeleteMessage) => DeleteOperation {
    return (this.#deletions ??= deletionsOf(
      this.stream,
      this.configured.configuration,
    ));
  }

  // What did not load, of the kind that the side that raised the error says
  // it is: the destination, whose load keeps the checkpoints, or a file
  // storage for what a call into it threw, the source for every other error.
  // An escalated failure also stops the read (ADR 0037).
  recordFailure(partition: Partition | null, error: unknown): void {
    if (error instanceof EscalatedFailure) this.#escalate(error);
    this.failures.push(
      error instanceof RaisedFailure
        ? { partition, error: error.error, failureType: error.failureType }
        : { partition, error, failureType: this.#source.failureType(error) },
    );
  }

  // A copy that an escalated failure stopped is cancelled with it, as a
  // stopped run cancels its copies with the reason of its signal.
  outcome(): CopyOutcome<Target> {
    return {
      copy: this.configured.copy,
      ...this.committed,
      failures: this.failures,
      cancelled:
        this.cancelled ||
        this.failures.some(({ error }) => error instanceof EscalatedFailure),
    };
  }

  report(): void {
    this.#notify('running');
  }

  settle(): void {
    this.#end(this.failures.length === 0 ? 'complete' : 'incomplete');
  }

  // The read threw before the copy ended.
  interrupt(): void {
    this.#end('incomplete');
  }

  #end(status: 'complete' | 'incomplete'): void {
    if (this.#progress instanceof Settled) return;
    this.#progress = new Settled();
    this.#notify(status);
  }

  #notify(status: CopyProgress['status']): void {
    passChannels.progress.publish(
      new CopyProgress(
        this.configured.connection,
        this.configured.copy,
        status,
        { ...this.emitted },
        { ...this.committed },
      ),
    );
  }
}

// What a read gave: each copy's outcome, and the escalated failure that
// stopped the read, if one did.
export type Replication<Target extends DestinationTarget> = {
  readonly outcomes: CopyOutcome<Target>[];
  readonly escalated: EscalatedFailure | undefined;
};

// Airbyte's replication worker: one read covers every copy's stream, and each
// stream's messages go to its own stage, which commits each checkpoint with
// its rows. A copy that fails does not stop the others; a copy whose
// checkpoint a newer run claimed stops and is cancelled, as Kafka fences a
// zombie task's producer (KIP-618). Once signal aborts, as Airbyte's worker
// stops a cancelled sync, no further message is applied: each copy still open
// keeps what it committed and is cancelled. An escalated failure stops the
// read in the same way, as the first error of Go's errgroup cancels the
// context of the group (ADR 0037). committed is told each time a copy made
// rows visible in its target: at each commit, and when a reload replaced the
// target.
export async function replicate<Target extends DestinationTarget>(
  source: Source,
  destination: Destinations<Target>[Engine],
  copies: readonly ConfiguredCopy<Target>[],
  connection: Connection<Target>,
  committed: () => void,
  signal: AbortSignal | undefined,
  clock: PipelineClock,
  // The snapshot indexes that the connection's passes keep (ADR 0049).
  snapshots: SnapshotIndexes,
): Promise<Replication<Target>> {
  let escalated: EscalatedFailure | undefined;
  const escalation = new AbortController();
  const reading =
    signal === undefined
      ? escalation.signal
      : AbortSignal.any([signal, escalation.signal]);
  const replications = copies.map(
    (copy) =>
      new Replicated(copy, source, destination, committed, (failure) => {
        escalated ??= failure;
        escalation.abort(failure);
      }),
  );
  try {
    try {
      await transfer(
        source,
        destination,
        connection,
        replications,
        reading,
        clock,
        snapshots,
      );
    } catch (error) {
      for (const replication of replications)
        if (!replication.ended) {
          fail(replication, error, reading);
        }
    }
    // The read ended, so no diff uses an index of a claim any more.
    for (const replication of replications) await releaseClaims(replication);
  } catch (error) {
    // The read itself threw, such as from a source whose failureType()
    // throws: each copy still open reports its end too (ADR 0056).
    for (const replication of replications) replication.interrupt();
    throw error;
  }
  // A broken stream the source never ended settles here, after the read.
  for (const replication of replications) replication.settle();
  return {
    outcomes: replications.map((replication) => replication.outcome()),
    escalated,
  };
}

async function transfer<Target extends DestinationTarget, E extends Engine>(
  source: Source,
  destination: Destinations<Target>[E],
  connection: Connection<Target>,
  replications: readonly Replicated<Target, E>[],
  signal: AbortSignal,
  clock: PipelineClock,
  snapshots: SnapshotIndexes,
): Promise<void> {
  if (replications.length === 0) return;
  const byStream = new Map(
    replications.map((replication) => [replication.stream.name, replication]),
  );
  const incremental = (replication: Replicated<Target, E>) =>
    replication.configured.configuration.syncMode === 'incremental';
  signal.throwIfAborted();
  await using load = await raisingLoad(destination, {
    clock,
    connection: connection.name,
    signal,
  });
  // The connection is the consumer group of its copies' checkpoints, which
  // the load keeps (ADR 0038). A full refresh resumes nothing: its extracts
  // get the map states of claims that no run commits.
  const group = new ConsumerGroup(connection.name, load.checkpoints);
  const uncommitted = new ConsumerGroup(
    connection.name,
    new CheckpointStore(new SqliteDatabase(open(':memory:'))),
  );
  // Each copy claims every partition it reads before its target is
  // prepared, since prepare continues the reload a claimed position left
  // open; a newer claim fences the run that held it.
  const reading: Replicated<Target, E>[] = [];
  for (const replication of replications)
    try {
      signal.throwIfAborted();
      if (incremental(replication))
        await claimCheckpoints(
          replication,
          group,
          source,
          destination,
          snapshots,
        );
      else
        replication.resumed = resumptions(
          await claim(replication, uncommitted, source, destination),
        );
      reading.push(replication);
    } catch (error) {
      fail(replication, error, signal);
    }
  if (reading.length === 0) return;
  // Every target is prepared before anything is read; a copy whose target is
  // refused reads nothing.
  const prepared: Replicated<Target, E>[] = [];
  for (const replication of reading)
    try {
      signal.throwIfAborted();
      replication.stage = await load.prepare(
        replication.configured.configuration,
        replication.configured.copy.to,
        {
          writer: replication.configured.copy.writer(source),
          reloading: replication.claims
            .values()
            .some(({ position }) => position?.reloading === true),
        },
      );
      // A target this load creates or reloads holds nothing to resume from,
      // as an Airbyte refresh clears its state.
      if (replication.stage.fresh && incremental(replication)) {
        const stream = checkpointStream(replication.configured);
        await raised(destination, () => group.reset({ stream }));
        await claimCheckpoints(
          replication,
          group,
          source,
          destination,
          snapshots,
        );
      }
      await replication.files.reconcile(replication.stage.values, signal);
      prepared.push(replication);
    } catch (error) {
      if (replication.stage !== undefined)
        await breakStage(replication, error, signal);
      else fail(replication, error, signal);
    }
  if (prepared.length === 0) return;
  const resumed = new Map<string, readonly ResumedPartition[]>(
    prepared.map((replication) => [
      replication.stream.name,
      replication.resumed,
    ]),
  );
  try {
    for await (const message of source.read(
      prepared.map(({ configured }) => configured.configuration),
      resumed,
      { signal, clock },
    )) {
      signal.throwIfAborted();
      const replication = byStream.get(validStream(message));
      if (replication === undefined || !prepared.includes(replication))
        throw new TypeError(
          `Source emitted an unselected stream: ${message.stream}`,
        );
      if (replication.ended)
        throw new TypeError(`Source emitted ${message.stream} after it ended`);
      try {
        if (message instanceof StreamStatus) {
          if (message.status === 'STARTED') {
            if (replication.started)
              throw new TypeError(`Source started ${message.stream} twice`);
            replication.started = true;
            replication.report();
          } else if (message.status === 'FAILED') {
            if (replication.broken) continue;
            await started(replication).discard();
            replication.pending.count = 0;
            replication.pending.deleted = 0;
            replication.failed = true;
            replication.recordFailure(message.partition, message.error);
            await replication.files.reconcile(
              started(replication).values,
              signal,
            );
            replication.report();
          } else {
            replication.ended = true;
            if (replication.broken) {
              replication.settle();
              continue;
            }
            const stage = started(replication);
            // The first commit also makes the prepared target itself durable,
            // so an empty overwrite still clears it.
            if (!replication.failed && !replication.clean)
              await commit(replication, signal);
            // A reload replaces the target only once every partition read.
            if (replication.failures.length === 0 && stage.reloading)
              await completeReload(replication, destination, stage);
            replication.stage = undefined;
            await stage[Symbol.asyncDispose]();
            replication.settle();
          }
          continue;
        }
        if (replication.broken) continue;
        const operation = validOperation(
          replication.stream,
          message,
          replication.deletions,
        );
        if (operation.type === 'STATE') {
          if (!incremental(replication))
            throw new TypeError(
              `Full refresh stream ${message.stream} emitted a checkpoint`,
            );
          const claimed = replication.claims.get(operation.scope);
          if (claimed === undefined)
            throw new TypeError(
              `Source emitted a checkpoint of ${message.stream} for a partition the read did not resume`,
            );
          await commit(replication, signal, (land) =>
            checkpointing(
              replication,
              destination,
              claimed,
              {
                state: operation.state,
                reloading: started(replication).reloading,
                declarations: declarationsOf(replication.stream),
              },
              land,
            ),
          );
          if (!replication.pruned) {
            replication.pruned = true;
            await prune(replication, group, destination);
          }
        } else {
          await started(replication).apply(
            operation.type === 'RECORD'
              ? {
                  ...operation,
                  data: await replication.files.record(operation.data, signal),
                }
              : operation,
          );
          replication.clean = false;
          if (operation.type === 'RECORD') {
            replication.pending.count++;
            replication.emitted.count++;
          } else if (operation.type === 'DELETE') {
            replication.pending.deleted++;
            replication.emitted.deleted++;
          }
          replication.report();
        }
      } catch (error) {
        // The stop ends every stream that is open, this one with them, and
        // asks the source for no further message.
        if (!replication.ended && cancelledBy(signal, error))
          signal.throwIfAborted();
        await breakStage(replication, error, signal);
        replication.cancelled ||= fenced(error);
      }
    }
    for (const replication of prepared)
      if (!replication.ended && !replication.broken)
        await breakStage(
          replication,
          new TypeError(`Source did not end stream ${replication.stream.name}`),
          signal,
        );
  } catch (error) {
    // Together, so a destination whose connection takes a statement before it
    // answered the last one drops the stages of all streams in one round trip.
    await Promise.all(
      prepared
        .filter(({ ended, broken }) => !ended && !broken)
        .map((replication) => breakStage(replication, error, signal)),
    );
  }
}

// Claims each partition the copy reads, and refuses a checkpoint whose
// stream changed a declaration since it was committed: the host decides
// between a reset, which keeps the rows, and a clear (ADR 0006).
async function claim<
  Target extends DestinationTarget,
  E extends Engine,
  F extends Engine,
>(
  replication: Replicated<Target, E>,
  group: ConsumerGroup<F>,
  source: Source,
  destination: Destinations<Target>[E],
): Promise<Map<string, Claimed<PartitionContext<CopyPosition, F>>>> {
  const { configured } = replication;
  const { copy, configuration } = configured;
  const listed: readonly ListedPartition[] =
    configuration.stream.partitionKey === undefined
      ? [{ scope: '0', partition: null }]
      : source.partitionsOf(configuration);
  const stream = checkpointStream(configured);
  const current = declarationsOf(configuration.stream);
  const claims = new Map<string, Claimed<PartitionContext<CopyPosition, F>>>();
  for (const { scope, partition } of listed) {
    const context = await raised(destination, () =>
      group.claim({ stream, partition: scope }, copyPosition),
    );
    const position = context.checkpoint?.position;
    if (position !== undefined) {
      const changed = changedDeclarations(position.declarations, current);
      if (changed.length > 0)
        throw new StreamChangeError(copy.checkpointId(), changed);
    }
    claims.set(scope, { scope, partition, states: context, position });
  }
  return claims;
}

// Claims the partitions of the copy's checkpoint, which the read resumes
// from, each with the snapshot index that the connection kept of it. A claim
// again, after a reset, first releases the claims it replaces.
async function claimCheckpoints<
  Target extends DestinationTarget,
  E extends Engine,
>(
  replication: Replicated<Target, E>,
  group: ConsumerGroup<E>,
  source: Source,
  destination: Destinations<Target>[E],
  snapshots: SnapshotIndexes,
): Promise<void> {
  await releaseClaims(replication);
  const claims = await claim(replication, group, source, destination);
  for (const [scope, { partition, states, position }] of claims)
    replication.claims.set(scope, {
      scope,
      partition,
      states: await snapshots.claimed(states),
      position,
    });
  replication.resumed = resumptions(replication.claims);
}

// Gives the snapshot index of each claim of the copy back to the
// connection's SnapshotIndexes, or disposes it (ADR 0049).
async function releaseClaims<
  Target extends DestinationTarget,
  E extends Engine,
>(replication: Replicated<Target, E>): Promise<void> {
  const claims = [...replication.claims.values()];
  replication.claims.clear();
  for (const { states } of claims) await states[Symbol.asyncDispose]();
}

// What each claimed partition resumes from: its saved state, null for none,
// and the map states of its claim.
function resumptions(
  claims: ReadonlyMap<string, Claimed<PartitionStates>>,
): readonly ResumedPartition[] {
  return Array.from(
    claims.values(),
    ({ scope, partition, position, states }) => ({
      scope,
      partition,
      state: position?.state ?? null,
      states,
    }),
  );
}

// Resets the checkpoints of the partitions of the copy's stream that the
// source no longer lists; their rows stay loaded.
async function prune<Target extends DestinationTarget, E extends Engine>(
  replication: Replicated<Target, E>,
  group: ConsumerGroup<E>,
  destination: Destinations<Target>[E],
): Promise<void> {
  if (replication.stream.partitionKey === undefined) return;
  const stream = checkpointStream(replication.configured);
  await raised(destination, async () => {
    const unlisted: string[] = [];
    for await (const { partition } of group.list({ stream }))
      if (!replication.claims.has(partition)) unlisted.push(partition);
    for (const partition of unlisted) await group.reset({ stream, partition });
  });
}

// The checkpoint of a stage's commit or complete, given the write that the
// stage commits in: with one, position commits in it, exactly once; with
// none, the stage committed already, so land makes what it committed visible
// before position commits, at least once, and a checkpoint that fails then
// hides none of the committed rows.
function checkpointing<Target extends DestinationTarget, E extends Engine>(
  replication: Replicated<Target, E>,
  destination: Destinations<Target>[E],
  claimed: Claimed<ClaimedStates<E>>,
  position: CopyPosition,
  land: () => Promise<void>,
): (write: Write<E> | undefined) => Promise<void> {
  return async (write) => {
    if (write !== undefined) await claimed.states.commit(position, write);
    else {
      await land();
      await durably(replication, destination, () =>
        claimed.states.commit(position, undefined),
      );
    }
    claimed.position = position;
  };
}

// Replaces the target with the hidden one of the reload, and ends the reload
// of each partition that was reloading. The first of them commits with the
// swap, so an unpartitioned stream, or a partition that reloaded alone, ends
// its reload atomically; a crash before the others commit leaves them
// reloading with no hidden target, which reloads them in full. A full refresh
// claims no position, so it has no partition to end.
async function completeReload<
  Target extends DestinationTarget,
  E extends Engine,
>(
  replication: Replicated<Target, E>,
  destination: Destinations<Target>[E],
  stage: Stage<E>,
): Promise<void> {
  const reloaded: {
    claimed: Claimed<ClaimedStates<E>>;
    position: CopyPosition;
  }[] = [];
  for (const claimed of replication.claims.values())
    if (claimed.position?.reloading === true)
      reloaded.push({
        claimed,
        position: { ...claimed.position, reloading: false },
      });
  const [first, ...rest] = reloaded;
  const publish = once(async () => replication.published());
  await stage.complete(
    first === undefined
      ? undefined
      : checkpointing(
          replication,
          destination,
          first.claimed,
          first.position,
          publish,
        ),
  );
  await publish();
  for (const { claimed, position } of rest) {
    await durably(replication, destination, () =>
      claimed.states.commit(position, undefined),
    );
    claimed.position = position;
  }
}

// fn, run at its first call; each later call gives the first call's promise.
function once(fn: () => Promise<void>): () => Promise<void> {
  let running: Promise<void> | undefined;
  return () => (running ??= fn());
}

// A checkpoint commit after the destination committed the rows: a failure
// says so, and the next run replays from the last commit. A fenced commit
// stays fenced.
async function durably<Target extends DestinationTarget, E extends Engine>(
  replication: Replicated<Target, E>,
  destination: Destinations<Target>[E],
  commit: () => Promise<unknown>,
): Promise<void> {
  try {
    await commit();
  } catch (error) {
    if (error instanceof CheckpointFencedError) throw error;
    throw new RaisedFailure(
      new Error(
        `Checkpoint ${replication.configured.copy.checkpointId()} was not saved after the destination committed; the next run replays from the last saved checkpoint`,
        { cause: error },
      ),
      destination.failureType(error),
    );
  }
}

// Whether error is a commit that a newer claim of the checkpoint, or a
// reset, fenced (checkpoint ADR 0008).
function fenced(error: unknown): boolean {
  return (
    (error instanceof RaisedFailure ? error.error : error) instanceof
    CheckpointFencedError
  );
}

// The destination's load, whose calls and whose stages' calls throw what
// fails as a RaisedFailure of the destination. A call that fails once the
// pass's signal aborted failed because the destination stopped its statement,
// so it rejects with the signal's reason (ADR 0050). The dispose of a stage or
// of the load runs after the abort too, and what fails in it is its own
// failure.
async function raisingLoad<Target extends DestinationTarget, E extends Engine>(
  destination: Destinations<Target>[E],
  options: { clock: PipelineClock; connection: string; signal: AbortSignal },
): Promise<Load<Target, E>> {
  const { signal } = options;
  const calling = <T>(call: () => PromiseLike<T>): Promise<T> =>
    raisedUnlessStopped(destination, signal, call);
  const load = await calling(() => destination.load(options));
  return {
    checkpoints: load.checkpoints,
    prepare: async (configuration, target, binding) => {
      const stage = await calling(() =>
        load.prepare(configuration, target, binding),
      );
      return {
        get fresh() {
          return stage.fresh;
        },
        get reloading() {
          return stage.reloading;
        },
        values: async function* (field) {
          try {
            yield* stage.values(field);
          } catch (error) {
            signal.throwIfAborted();
            throw raisedFrom(destination, error);
          }
        },
        complete: (checkpoint) => calling(() => stage.complete(checkpoint)),
        apply: (operation) => calling(() => stage.apply(operation)),
        commit: (checkpoint) => calling(() => stage.commit(checkpoint)),
        discard: () => calling(() => stage.discard()),
        [Symbol.asyncDispose]: () =>
          raised(destination, () => stage[Symbol.asyncDispose]()),
      };
    },
    [Symbol.asyncDispose]: () =>
      raised(destination, () => load[Symbol.asyncDispose]()),
  };
}

// Whether error is the abort of the run's signal, not a failure: the reason
// itself, or the reason that a side rejected with, as a destination's call
// does once the pass's signal stops its statement (ADR 0050).
function cancelledBy(signal: AbortSignal, error: unknown): boolean {
  return (
    signal.aborted &&
    (error instanceof RaisedFailure ? error.error : error) === signal.reason
  );
}

function started<Target extends DestinationTarget, E extends Engine>(
  replication: Replicated<Target, E>,
): Stage<E> {
  if (!replication.started || replication.stage === undefined)
    throw new TypeError(
      `Source sent ${replication.stream.name} a message before starting it`,
    );
  return replication.stage;
}

// Commits what the stage applied, with the checkpoint that checkpoint makes
// of the landing of the committed rows, when one commits with it.
async function commit<Target extends DestinationTarget, E extends Engine>(
  replication: Replicated<Target, E>,
  signal: AbortSignal,
  checkpoint?: (
    land: () => Promise<void>,
  ) => (write: Write<E> | undefined) => Promise<void>,
): Promise<void> {
  await replication.files.flush();
  signal.throwIfAborted();
  const stage = started(replication);
  const land = once(async () => {
    committedRows(replication);
    await replication.files.reconcile(stage.values, signal);
    // The commit ends once its stored files are reconciled: a refresh that
    // starts earlier could read a file the reconcile still needs.
    replication.published();
    replication.report();
  });
  await stage.commit(checkpoint?.(land));
  await land();
}

// What the stage applied since the last commit is committed.
function committedRows<Target extends DestinationTarget, E extends Engine>(
  replication: Replicated<Target, E>,
): void {
  replication.clean = true;
  replication.failed = false;
  replication.committed.count += replication.pending.count;
  replication.committed.deleted += replication.pending.deleted;
  replication.pending.count = 0;
  replication.pending.deleted = 0;
}

// Fails a stream that did not reach its stage; an error that is the abort of
// signal cancels it instead.
function fail<Target extends DestinationTarget, E extends Engine>(
  replication: Replicated<Target, E>,
  error: unknown,
  signal: AbortSignal,
): void {
  replication.cancelled = cancelledBy(signal, error);
  replication.recordFailure(null, error);
  replication.broken = true;
  replication.ended = true;
  replication.settle();
}

// Fails a stream whose stage or checkpoint failed: its uncommitted rows are
// dropped with the stage, what it committed before stays, and its later
// messages are ignored until the source ends it. An error that is the abort
// of signal cancels it instead.
async function breakStage<Target extends DestinationTarget, E extends Engine>(
  replication: Replicated<Target, E>,
  error: unknown,
  signal: AbortSignal,
): Promise<void> {
  replication.cancelled = cancelledBy(signal, error);
  replication.recordFailure(null, error);
  replication.broken = true;
  const { stage } = replication;
  replication.stage = undefined;
  try {
    await stage?.[Symbol.asyncDispose]();
  } catch (cause) {
    replication.recordFailure(null, cause);
  }
}

function validStream(message: unknown): string {
  if (
    message === null ||
    typeof message !== 'object' ||
    !('stream' in message) ||
    typeof message.stream !== 'string'
  )
    throw new TypeError(
      'Source must emit records with stream and data, DELETE, RESET or STATE messages',
    );
  return message.stream;
}

// A STATE's state is checked to be the JSON it is committed as.
function validOperation(
  stream: Stream,
  message: ReadMessage,
  deletions: (message: DeleteMessage) => DeleteOperation,
):
  | WriteOperation
  | {
      readonly type: 'STATE';
      readonly state: Json;
      readonly scope: string;
    } {
  if (
    'type' in message &&
    message.type === 'STATE' &&
    Object.hasOwn(message, 'state') &&
    !Object.hasOwn(message, 'data')
  ) {
    const { state, scope } = message;
    if (!lossless(state))
      throw new TypeError(
        'Checkpoint state must be losslessly JSON serializable',
      );
    wellFormed(state, 'Checkpoint state');
    return { type: 'STATE', state, scope };
  }
  if (
    'type' in message &&
    message.type === 'DELETE' &&
    Object.hasOwn(message, 'key') &&
    !Object.hasOwn(message, 'data')
  )
    return deletions(message);
  if (
    'type' in message &&
    message.type === 'RESET' &&
    Object.hasOwn(message, 'partition') &&
    !Object.hasOwn(message, 'data')
  ) {
    if (!stream.emitsDeletes)
      throw new TypeError(
        `Stream ${stream.name} does not emit deletions, so it cannot reset`,
      );
    if ((message.partition === null) !== (stream.partitionKey === undefined))
      throw new TypeError(
        `A reset of ${stream.name} is scoped to a partition exactly when the stream is partitioned`,
      );
    return { type: 'RESET', partition: message.partition };
  }
  if (
    !('type' in message) &&
    'data' in message &&
    Object.hasOwn(message, 'data')
  ) {
    if (Object.hasOwn(message, 'file'))
      throw new TypeError('Destinations cannot receive source file paths');
    wellFormed(message.data, 'Record');
    return { type: 'RECORD', data: message.data };
  }
  throw new TypeError(
    'Source must emit records with stream and data, DELETE, RESET or STATE messages',
  );
}

// How a copy checks a DELETE. A cursor_newer copy compares the deletion's
// cursor with the cursors of the records of its key and of the stored row,
// so each deletion carries a value of the copy's cursor field. Any other copy
// applies deletions in source order, so none carries a cursor.
function deletionsOf(
  stream: Stream,
  configuration: CopyConfiguration,
): (message: DeleteMessage) => DeleteOperation {
  const { name } = stream;
  const { cursorField } = configuration;
  if (configuration.dedupPolicy !== 'cursor_newer' || cursorField === undefined)
    return (message) => {
      const key = deletionKey(stream, message.key);
      if (Object.hasOwn(message, 'cursor'))
        throw new TypeError(
          `DELETE for ${name} carries a cursor, which only a cursor_newer copy compares; omit cursor`,
        );
      return { type: 'DELETE', key };
    };
  const deduplication = configuration.deduplication();
  return (message) => {
    const key = deletionKey(stream, message.key);
    if (!Object.hasOwn(message, 'cursor'))
      throw new TypeError(
        `DELETE for ${name} must carry cursor, its value of ${cursorField}: the copy deduplicates with cursor_newer`,
      );
    let cursor: string | number;
    try {
      cursor = deduplication.cursor({ [cursorField]: message.cursor });
    } catch (cause) {
      if (!(cause instanceof TypeError)) throw cause;
      throw new TypeError(
        `DELETE for ${name} has an invalid cursor ${cursorField}`,
        { cause },
      );
    }
    return { type: 'DELETE', key, cursor };
  };
}

function deletionKey(
  stream: Stream,
  key: unknown,
): Readonly<Record<string, KeyValue>> {
  const { name, primaryKey, emitsDeletes } = stream;
  if (!emitsDeletes)
    throw new TypeError(`Stream ${name} does not emit deletions`);
  if (
    key === null ||
    typeof key !== 'object' ||
    Array.isArray(key) ||
    Object.getPrototypeOf(key) !== Object.prototype ||
    Object.keys(key).length !== primaryKey.length ||
    !primaryKey.every((field) => Object.hasOwn(key, field))
  )
    throw new TypeError(
      `DELETE for ${name} must carry exactly its primary key ${JSON.stringify(primaryKey)}`,
    );
  const snapshot: Record<string, KeyValue> = {};
  for (const field of primaryKey) {
    const value: unknown = Reflect.get(key, field);
    if (
      !(typeof value === 'string' && value.isWellFormed()) &&
      !(typeof value === 'number' && Number.isFinite(value)) &&
      typeof value !== 'boolean'
    )
      throw new TypeError(`DELETE for ${name} has an invalid ${field}`);
    snapshot[field] = value;
  }
  return Object.freeze(snapshot);
}

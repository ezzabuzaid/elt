import { ConsumerGroup, type Engine } from '@zukhruf/checkpoint';

import { errorMessage } from '../state/sync-history.ts';
import type { PipelineClock } from './clock.ts';
import type { Connection } from './connection.ts';
import { CopyConfiguration } from './copy-configuration.ts';
import type { Destinations } from './destination.ts';
import { FileTransfer } from './file-transfer.ts';
import { RaisedFailure } from './raised-failure.ts';
import type { Source } from './source.ts';
import type { Stream } from './stream.ts';
import { Target as DestinationTarget } from './target.ts';
import type { LoadFailure, WriteCount } from './writer.ts';

// A copy that loaded completely: what the destination committed.
export type CopyResult<Target extends DestinationTarget> = WriteCount & {
  readonly copy: Copy<Target>;
};

// What one copy committed, and what did not load; complete when failures is
// empty. A copy the run's signal stopped is cancelled, as Airbyte cancels a
// sync, and its failures hold the signal's reason.
export type CopyOutcome<Target extends DestinationTarget> =
  CopyResult<Target> & {
    readonly failures: readonly LoadFailure[];
    readonly cancelled: boolean;
  };

// What did not load, naming each distinct failure message once with every
// copy and partition it failed, in order of first appearance, as a log
// aggregator folds repeated lines: a store that refuses five streams gives
// its remedy once.
export function describeFailures<Target extends DestinationTarget>(
  outcomes: readonly CopyOutcome<Target>[],
): string {
  const failed = new Map<string, string[]>();
  for (const { copy, failures } of outcomes)
    for (const { partition, error } of failures)
      failed
        .getOrInsertComputed(errorMessage(error), () => [])
        .push(
          `${copy.id ?? copy.from.name}${partition === null ? '' : ` ${JSON.stringify(partition)}`}`,
        );
  return `The following copies did not load completely: ${Array.from(
    failed,
    ([message, copies]) => `${copies.join(', ')}: ${message}`,
  ).join('; ')}`;
}

// One configured transfer from a source stream to a destination declaration.
export class Copy<Target extends DestinationTarget> {
  readonly configuration: CopyConfiguration;
  readonly to: Target;
  readonly id?: string;

  constructor(
    from: Stream,
    to: Target,
    modes: ConstructorParameters<typeof CopyConfiguration>[1] & {
      id?: string;
    } = {
      syncMode: 'full_refresh',
      destinationSyncMode: 'overwrite',
    },
  ) {
    if (!(to instanceof DestinationTarget))
      throw new TypeError('Copy requires a destination target');
    this.configuration = new CopyConfiguration(from, modes, to.fileReads);
    this.to = to;
    if (modes.id !== undefined && (!modes.id || modes.id.includes('\0')))
      throw new TypeError('Copy id must be nonempty text');
    this.id = modes.id;
    Object.freeze(this);
  }

  get from(): Stream {
    return this.configuration.stream;
  }

  // The target's writer: the declared id names the replication; without one,
  // the source and stream do.
  writer(source: Source): string {
    return JSON.stringify(
      this.id !== undefined
        ? { copy: this.id }
        : { source: source.identity, stream: this.from.name },
    );
  }

  validate(source: Source, destination: Destinations<Target>[Engine]): void {
    source.validate(this.configuration);
    destination.validate(this.configuration, this.to);
    if (this.configuration.syncMode === 'incremental' && this.id === undefined)
      throw new TypeError('Incremental copies require a stable id');
  }

  // The id that names an incremental copy's checkpoint in what a run says
  // of it; validate requires one.
  checkpointId(): string {
    if (this.id === undefined)
      throw new TypeError('Incremental copies require a stable id');
    return this.id;
  }

  // The stream of the copy's checkpoints in its connection's consumer group:
  // the copy, its source, its target's location and its selection, so a copy
  // whose input changes identity has a new checkpoint, as Kafka Connect keys
  // an offset by its source partition (checkpoint ADR 0003). The old one stays
  // until a reset.
  checkpointStream(
    source: Source,
    destination: Destinations<Target>[Engine],
  ): string {
    return JSON.stringify({
      copy: this.id,
      source: source.identity,
      target: destination.location(this.to),
      selection: selection(this.configuration),
    });
  }

  // Forgets the copy's progress but keeps its rows, as Airbyte's refresh that
  // keeps records: the next run reads from no checkpoint. It also accepts a
  // stream whose declarations changed, keeping its rows under them. The reset
  // fences a live run of the copy (checkpoint ADR 0009). A full refresh keeps
  // no checkpoint.
  async reset(
    { name, source, destination }: Connection<Target>,
    clock: PipelineClock,
  ): Promise<void> {
    this.validate(source, destination);
    if (this.configuration.syncMode !== 'incremental') return;
    await resetCheckpoints(
      destination,
      name,
      this.checkpointStream(source, destination),
      clock,
    );
  }

  // Airbyte's Clear: forgets the copy's checkpoint, then empties the target,
  // so the next run reloads from scratch. The reset comes first: it fences a
  // live run, whose commits then land nothing, and a crash between the two
  // leaves rows with no checkpoint, which the next run reads again.
  async clear(
    connection: Connection<Target>,
    clock: PipelineClock,
  ): Promise<void> {
    const { name, source, destination } = connection;
    const writer = this.writer(source);
    const files = new FileTransfer(
      source,
      this.configuration.fileReads,
      destination.location(this.to),
      writer,
    );
    // A clear records no failure, so it throws what a file storage raised as
    // the storage threw it.
    try {
      await this.reset(connection, clock);
      await destination.clear(
        this.configuration,
        this.to,
        { writer, clock, connection: name },
        (values) => files.reconcile(values),
      );
    } catch (error) {
      throw error instanceof RaisedFailure ? error.error : error;
    }
  }
}

// Resets the checkpoints of a stream in a consumer group of the destination's
// own engine.
async function resetCheckpoints<
  Target extends DestinationTarget,
  E extends Engine,
>(
  destination: Destinations<Target>[E],
  group: string,
  stream: string,
  clock: PipelineClock,
): Promise<void> {
  await using checkpoints = await destination.checkpoints({ clock });
  await new ConsumerGroup(group, checkpoints.store).reset({ stream });
}

// What a copy selects of its stream, apart from the stream's shape: a change
// gives the copy a new checkpoint. A key the stream declares is part of its
// shape.
function selection(configuration: CopyConfiguration): object {
  const {
    stream,
    fileReads,
    syncMode,
    destinationSyncMode,
    cursorField,
    primaryKey,
    dedupPolicy,
  } = configuration;
  return {
    fileReads,
    syncMode,
    destinationSyncMode,
    cursorField,
    dedupPolicy,
    primaryKey: stream.primaryKey.length > 0 ? undefined : primaryKey,
  };
}

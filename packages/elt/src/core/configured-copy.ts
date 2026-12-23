import { ConsumerGroup, type Engine } from '@zukhruf/checkpoint';

import type { PipelineClock } from './clock.ts';
import type { Connection } from './connection.ts';
import type { CopyConfiguration } from './copy-configuration.ts';
import type { Copy } from './copy.ts';
import type { Destinations } from './destination.ts';
import { FileTransfer } from './file-transfer.ts';
import { RaisedFailure } from './raised-failure.ts';
import type { Target as DestinationTarget } from './target.ts';
import type { Clearing, FieldValues } from './writer.ts';

// A copy with the connection that declares it: what a pipeline knows of the
// copy before its source describes a stream.
export type ConnectionCopy<Target extends DestinationTarget> = {
  readonly connection: Connection<Target>;
  readonly copy: Copy<Target>;
};

// A copy of a connection as one run configured it: the host's declaration
// and its configuration against the stream that the source describes at the
// start of the run, as Airbyte's platform pairs each stream that a connection
// selects with its configured stream for one job (Connection.configure).
export type ConfiguredCopy<Target extends DestinationTarget> =
  ConnectionCopy<Target> & { readonly configuration: CopyConfiguration };

// The stream of the copy's checkpoints in its connection's consumer group:
// the copy, its source, its target's location and its selection, so a copy
// whose input changes identity has a new checkpoint, as Kafka Connect keys
// an offset by its source partition (checkpoint ADR 0003). The old one stays
// until a reset.
export function checkpointStream<Target extends DestinationTarget>({
  connection: { source, destination },
  copy,
  configuration,
}: ConfiguredCopy<Target>): string {
  return JSON.stringify({
    copy: copy.id,
    source: source.identity,
    target: destination.location(copy.to),
    selection: selection(configuration),
  });
}

// Forgets the copy's progress but keeps its rows, as Airbyte's refresh that
// keeps records: the next run reads from no checkpoint. It also accepts a
// stream whose declarations changed, keeping its rows under them. The reset
// fences a live run of the copy (checkpoint ADR 0009). A full refresh keeps
// no checkpoint.
export async function resetCopy<Target extends DestinationTarget>(
  configured: ConfiguredCopy<Target>,
  clock: PipelineClock,
): Promise<void> {
  if (configured.configuration.syncMode !== 'incremental') return;
  const { name, destination } = configured.connection;
  await resetCheckpoints(
    destination,
    name,
    checkpointStream(configured),
    clock,
  );
}

// Airbyte's Clear: forgets the copy's checkpoint and empties the target in
// one transaction, so the next run reloads from scratch (ADR 0054). The reset
// fences a live run, whose commits then land nothing. A full refresh keeps no
// checkpoint, so its reset only runs the write.
export async function clearCopy<Target extends DestinationTarget>(
  configured: ConfiguredCopy<Target>,
  clock: PipelineClock,
): Promise<void> {
  const {
    connection: { source, destination },
    copy,
    configuration,
  } = configured;
  const writer = copy.writer(source);
  const files = new FileTransfer(
    source,
    configuration.fileReads,
    destination.location(copy.to),
    writer,
  );
  // A clear records no failure, so it throws what a file storage raised as
  // the storage threw it.
  try {
    await emptyTarget(destination, configured, { writer, clock }, (values) =>
      files.reconcile(values),
    );
  } catch (error) {
    throw error instanceof RaisedFailure ? error.error : error;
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

// Empties the target of a copy, with the reset of its checkpoint in a store of
// the destination's own engine.
async function emptyTarget<Target extends DestinationTarget, E extends Engine>(
  destination: Destinations<Target>[E],
  configured: ConfiguredCopy<Target>,
  { writer, clock }: Pick<Clearing<E>, 'writer' | 'clock'>,
  committed: (values: FieldValues) => Promise<void>,
): Promise<void> {
  const {
    connection: { name },
    copy,
    configuration,
  } = configured;
  await using checkpoints = await destination.checkpoints({ clock });
  const group = new ConsumerGroup(name, checkpoints.store);
  const stream = checkpointStream(configured);
  await destination.clear(
    configuration,
    copy.to,
    {
      writer,
      clock,
      connection: name,
      reset: (write) => group.reset({ stream }, { write }),
    },
    committed,
  );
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

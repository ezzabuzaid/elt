import { errorMessage } from '../state/sync-history.ts';
import type { CopyModes } from './copy-configuration.ts';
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

// One transfer that a host declares from a source stream to a destination
// target: the name of the stream, the target, and the modes it selects, as
// an Airbyte connection keeps a sync configuration for each stream it selects
// by its name. A Stream of the source names itself. It holds nothing that the
// stream's schema decides: the pipeline configures it at the start of each
// run with the stream of that name that the source discovers then
// (ConfiguredCopy, ADR 0047, ADR 0048).
export class Copy<Target extends DestinationTarget> {
  readonly from: Pick<Stream, 'name'>;
  readonly to: Target;
  readonly modes: CopyModes;
  readonly id?: string;

  constructor(
    from: Pick<Stream, 'name'>,
    to: Target,
    { id, ...modes }: CopyModes & { readonly id?: string } = {
      syncMode: 'full_refresh',
      destinationSyncMode: 'overwrite',
    },
  ) {
    if (!from.name || from.name.includes('\0'))
      throw new TypeError('Copy requires the name of a stream');
    if (!(to instanceof DestinationTarget))
      throw new TypeError('Copy requires a destination target');
    if (id !== undefined && (!id || id.includes('\0')))
      throw new TypeError('Copy id must be nonempty text');
    // Only the name: the stream that the source discovers at the start of a
    // run gives the schema.
    this.from = Object.freeze({ name: from.name });
    this.to = to;
    this.modes = Object.freeze(modes);
    this.id = id;
    Object.freeze(this);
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

  // The id that names an incremental copy's checkpoint in what a run says
  // of it; configuring the copy requires one.
  checkpointId(): string {
    if (this.id === undefined)
      throw new TypeError('Incremental copies require a stable id');
    return this.id;
  }
}

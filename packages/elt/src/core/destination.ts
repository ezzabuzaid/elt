import { isDeepStrictEqual } from 'node:util';

import type { CheckpointStore } from '@zukhruf/checkpoint';

import type { PipelineClock } from './clock.ts';
import type { CopyConfiguration } from './copy-configuration.ts';
import type { FailureType } from './source.ts';
import type { Target as DestinationTarget } from './target.ts';
import type { Clearing, FieldValues, Stage, Writer } from './writer.ts';

// Recognized warehouse modes; each destination advertises only its implemented subset.
export type DestinationSyncMode =
  'append' | 'overwrite' | 'append_dedup' | 'overwrite_dedup';

// One run's hold on a destination: the run is its only writer until the load
// is disposed. As in Airbyte, a checkpoint is a commit point, and a stage
// commits only its own stream's operations, so a failed stream never publishes
// rows. prepare refuses a target another writer owns (writer names the copy
// across runs) before anything is read, and publishes nothing: a target
// appears no later than its first commit. A stored target the stream no longer
// fits is evolved to it, keeping its rows, as Airbyte's destinations alter a
// table rather than reload it, unless an overwrite would replace those rows
// anyway, which reloads it (see reloadMode); reloading continues the reload
// the copy's last run left open. The load keeps the copies' checkpoints on
// its own connection, as W writes there, so a stage commits its rows in the
// write of the checkpoint commit (ADR 0038).
export type Load<
  Target extends DestinationTarget,
  W = unknown,
> = AsyncDisposable & {
  readonly checkpoints: CheckpointStore<W>;
  prepare(
    configuration: CopyConfiguration,
    target: Target,
    binding: {
      readonly writer: string;
      readonly reloading: boolean;
    },
  ): Promise<Stage<W>>;
};

// W is the write that a commit of the destination's checkpoints runs in its
// transaction (ADR 0038).
export abstract class Destination<
  Target extends DestinationTarget,
  W = unknown,
> {
  abstract readonly supportedDestinationSyncModes: readonly DestinationSyncMode[];

  // The stored object a target names, as an address inside its destination:
  // no path, host or credential, so a destination moved or reached another
  // way keeps it. Targets at one location share its writer, and a copy's
  // checkpoint and stored files belong to it rather than to the target's
  // columns, which evolve with the stream.
  abstract location(target: Target): string;

  // Validate declarations without storage I/O; destinations check their own targets.
  validate(configuration: CopyConfiguration, target: Target): void {
    this.createWriter(configuration, target);
  }

  protected validateConfiguration(
    configuration: CopyConfiguration,
    target: Target,
  ): void {
    configuration.validateSelection();
    if (!isDeepStrictEqual(configuration.fileReads, target.fileReads))
      throw new TypeError('Copy file reads must match the destination target');
    if (
      !this.supportedDestinationSyncModes.includes(
        configuration.destinationSyncMode,
      )
    )
      throw new TypeError(
        `Destination does not support ${configuration.destinationSyncMode}`,
      );
  }

  // Select and validate a loading strategy without acquiring storage resources.
  abstract createWriter(
    configuration: CopyConfiguration,
    target: Target,
  ): Writer;

  // A destination that records the time of a load reads it from clock. One
  // that records which connection made a load reads its name from connection.
  abstract load(options: {
    clock: PipelineClock;
    connection: string;
  }): Promise<Load<Target, W>>;

  // The copies' checkpoints on a connection of their own, for a reset or a
  // clear; disposing the result closes the connection. A connection that
  // waits or keeps itself alive does it on clock.
  abstract checkpoints(options: {
    clock: PipelineClock;
  }): Promise<AsyncDisposable & { readonly store: CheckpointStore<W> }>;

  // What kind of failure an error that this destination raised is: what its
  // load, its Load or a Stage threw. Only the destination knows which of its
  // store's errors mean that a person must change the setup, as Airbyte's
  // destination raises its own config_error.
  abstract failureType(error: unknown): FailureType;

  async clear(
    configuration: CopyConfiguration,
    target: Target,
    clearing: Clearing,
    committed?: (values: FieldValues) => Promise<void>,
  ): Promise<void> {
    await this.createWriter(configuration, target).clear(clearing, committed);
  }
}

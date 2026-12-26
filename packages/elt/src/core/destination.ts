import { isDeepStrictEqual } from 'node:util';

import {
  type CheckpointStore,
  ConsumerGroup,
  type Engine,
} from '@zukhruf/checkpoint';

import type { PipelineClock } from './clock.ts';
import type { CopyConfiguration } from './copy-configuration.ts';
import type { CopyRecord } from './retired-copy.ts';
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
// its own database, whose transaction the write of a checkpoint commit gets,
// so a stage commits its rows in that write (ADR 0038).
export type Load<
  Target extends DestinationTarget,
  E extends Engine,
> = AsyncDisposable & {
  readonly checkpoints: CheckpointStore<E>;
  prepare(
    configuration: CopyConfiguration,
    target: Target,
    binding: {
      readonly writer: string;
      readonly reloading: boolean;
    },
  ): Promise<Stage<E>>;
};

// E is the engine of the database that keeps the destination's checkpoints,
// whose transaction the write of a checkpoint commit gets (ADR 0038).
export abstract class Destination<
  Target extends DestinationTarget,
  E extends Engine,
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
  ): Writer<E>;

  // A destination that records the time of a load reads it from clock. One
  // that records which connection made a load reads its name from connection.
  // signal is the pass's: once it aborts, the statement that the load or a
  // stage runs stops, its transaction rolls back, and the call rejects with
  // signal.reason, as Go's database/sql cancels a query on the context of
  // QueryContext (ADR 0050). A statement of SQLite blocks the thread, so the
  // signal cannot abort while it runs.
  abstract load(options: {
    clock: PipelineClock;
    connection: string;
    signal: AbortSignal;
  }): Promise<Load<Target, E>>;

  // The copies' checkpoints on a connection of their own, for a reset or a
  // clear; disposing the result closes the connection. A connection that
  // waits or keeps itself alive does it on clock.
  abstract checkpoints(options: {
    clock: PipelineClock;
  }): Promise<AsyncDisposable & { readonly store: CheckpointStore<E> }>;

  // Resets the checkpoints of a stream in a consumer group, on a connection
  // of their own.
  async resetCheckpoints({
    group,
    stream,
    clock,
  }: {
    group: string;
    stream: string;
    clock: PipelineClock;
  }): Promise<void> {
    await using checkpoints = await this.checkpoints({ clock });
    await new ConsumerGroup(group, checkpoints.store).reset({ stream });
  }

  // What kind of failure an error that this destination raised is: what its
  // load, its Load or a Stage threw. Only the destination knows which of its
  // store's errors mean that a person must change the setup, as Airbyte's
  // destination raises its own config_error.
  abstract failureType(error: unknown): FailureType;

  async clear(
    configuration: CopyConfiguration,
    target: Target,
    clearing: Clearing<E>,
    committed?: (values: FieldValues) => Promise<void>,
  ): Promise<void> {
    await this.createWriter(configuration, target).clear(clearing, committed);
  }

  // What the connection loaded here, by the record that the first commit of
  // each load writes with the owner of its target, each with the count of the
  // rows that readers see. It needs no source, so it answers for a connection
  // that no host can build any more (ADR 0064). A destination that keeps no
  // such record rejects, as an empty answer would say that nothing is left.
  async recordedCopies(
    _connection: string,
  ): Promise<
    readonly { readonly record: CopyRecord; readonly rows: number }[]
  > {
    throw new TypeError(
      `${this.constructor.name} does not record which connection loaded a target, so it cannot tell its retired copies`,
    );
  }

  // Drops the target of a recorded copy, with its history, its open reload and
  // its reader relation, in the write of reset, and forgets the rows, as a
  // clear does. A target that a relation of the host still reads is emptied in
  // place of dropped. Gives false, and changes nothing, when another copy took
  // the target over. The record stays until forgetCopy.
  async dropCopy(
    record: CopyRecord,
    _dropping: Pick<Clearing<E>, 'clock' | 'reset'>,
  ): Promise<boolean> {
    throw new TypeError(
      `${this.constructor.name} cannot drop the target ${record.relation}`,
    );
  }

  // Forgets the record of a copy, unless another copy took its target over.
  async forgetCopy(record: CopyRecord): Promise<void> {
    throw new TypeError(
      `${this.constructor.name} keeps no record of ${record.relation}`,
    );
  }
}

// The destination of each engine, by its name. A connection holds one of an
// engine that it does not name, Destinations<Target>[Engine], and the core
// takes Destinations<Target>[E], so one call types the load, the stages and
// the checkpoints of a destination by its own engine, as the store of
// @zukhruf/checkpoint picks its driver (TypeScript #47109).
export type Destinations<Target extends DestinationTarget> = {
  readonly [E in Engine]: Destination<Target, E>;
};

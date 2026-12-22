import { CheckpointStore } from '@zukhruf/checkpoint';

import type {
  CopyConfiguration,
  FailureType,
  Load,
  PipelineClock,
} from '@eltjs/elt';
import { Destination } from '@eltjs/elt';

import { AppendWriter } from './append-writer.ts';
import { failureType } from './failure-type.ts';
import { LakeFolder } from './lake-folder.ts';
import { LakeState } from './lake-state.ts';
import { OverwriteWriter } from './overwrite-writer.ts';
import { ParquetTable } from './parquet-table.ts';
import type { ParquetWriter } from './parquet-writer.ts';

// The lake folder of each Parquet destination. Only ParquetSyncHistory asks:
// the package does not export it.
export const lakes = new WeakMap<object, LakeFolder>();

// Tables as plain Parquet files in one local folder, whose state is a SQLite
// file beside them (ADR 0003).
export class ParquetDestination extends Destination<ParquetTable, 'sqlite'> {
  readonly supportedDestinationSyncModes = Object.freeze([
    'overwrite',
    'append',
  ] as const);
  readonly #lake: LakeFolder;

  constructor({ url }: { url: string | URL }) {
    super();
    this.#lake = new LakeFolder(url);
    lakes.set(this, this.#lake);
    Object.freeze(this);
  }

  override location(target: ParquetTable): string {
    return target.location;
  }

  table(name: string): ParquetTable {
    return new ParquetTable(name);
  }

  override createWriter(
    configuration: CopyConfiguration,
    target: ParquetTable,
  ): ParquetWriter {
    this.validateConfiguration(configuration, target);
    if (!(target instanceof ParquetTable))
      throw new TypeError('Parquet requires Parquet table targets');
    return configuration.destinationSyncMode === 'append'
      ? new AppendWriter(configuration, this.#lake, target)
      : new OverwriteWriter(configuration, this.#lake, target);
  }

  override async load({
    clock,
  }: {
    clock: PipelineClock;
  }): Promise<Load<ParquetTable, 'sqlite'>> {
    await using opened = new AsyncDisposableStack();
    const state = opened.use(new LakeState(this.#lake));
    const drafts = opened.use(await this.#lake.loads.open(clock));
    await state.sweep(clock);
    const resources = opened.move();
    return {
      checkpoints: new CheckpointStore(state.database),
      prepare: async (configuration, target, { writer }) => {
        const tableWriter = this.createWriter(configuration, target);
        await state.finish(target, clock);
        return tableWriter.prepare(state, drafts, writer);
      },
      [Symbol.asyncDispose]: () => resources.disposeAsync(),
    };
  }

  override async checkpoints(): Promise<
    AsyncDisposable & { readonly store: CheckpointStore<'sqlite'> }
  > {
    const state = new LakeState(this.#lake);
    return {
      store: new CheckpointStore(state.database),
      [Symbol.asyncDispose]: async () => state[Symbol.dispose](),
    };
  }

  override failureType(error: unknown): FailureType {
    return failureType(error);
  }
}

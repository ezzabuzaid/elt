import { CheckpointStore } from '@zukhruf/checkpoint';

import type { CopyConfiguration, FailureType, Load } from '@eltjs/elt';
import { Destination } from '@eltjs/elt';

import { failureType } from './failure-type.ts';
import { LakeFolder } from './lake-folder.ts';
import { LakeState } from './lake-state.ts';
import { OverwriteWriter } from './overwrite-writer.ts';
import { ParquetTable } from './parquet-table.ts';

// Tables as plain Parquet files in one local folder, whose state is a SQLite
// file beside them (ADR 0003).
export class ParquetDestination extends Destination<ParquetTable, 'sqlite'> {
  readonly supportedDestinationSyncModes = Object.freeze([
    'overwrite',
  ] as const);
  readonly #lake: LakeFolder;

  constructor({ url }: { url: string | URL }) {
    super();
    this.#lake = new LakeFolder(url);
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
  ): OverwriteWriter {
    this.validateConfiguration(configuration, target);
    if (!(target instanceof ParquetTable))
      throw new TypeError('Parquet requires Parquet table targets');
    return new OverwriteWriter(configuration, this.#lake, target);
  }

  override async load(): Promise<Load<ParquetTable, 'sqlite'>> {
    const state = new LakeState(this.#lake);
    return {
      checkpoints: new CheckpointStore(state.database),
      prepare: async (configuration, target, { writer }) =>
        this.createWriter(configuration, target).prepare(state, writer),
      [Symbol.asyncDispose]: async () => state[Symbol.dispose](),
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

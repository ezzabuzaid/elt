import type { Write } from '@zukhruf/checkpoint';

import type { Stage, WriteOperation } from '@eltjs/elt';

import { Draft } from './draft.ts';
import type { LakeFolder } from './lake-folder.ts';
import type { LakeState } from './lake-state.ts';
import type { ParquetColumn } from './parquet-column.ts';
import type { ParquetTable } from './parquet-table.ts';

// One full refresh of a table: its records go into one draft, which replaces
// the table at the commit (ADR 0001). A refresh with no records has a draft
// too, which leaves the table empty.
export class OverwriteStage implements Stage<'sqlite'> {
  // The commit keeps none of the rows of the table.
  readonly fresh = true;
  // The draft is hidden until the commit, so an overwrite never reloads.
  readonly reloading = false;
  readonly #lake: LakeFolder;
  readonly #state: LakeState;
  readonly #table: ParquetTable;
  readonly #columns: readonly ParquetColumn[];
  readonly #writer: string;
  #draft: Draft;

  constructor(
    lake: LakeFolder,
    state: LakeState,
    table: ParquetTable,
    columns: readonly ParquetColumn[],
    writer: string,
  ) {
    this.#lake = lake;
    this.#state = state;
    this.#table = table;
    this.#columns = columns;
    this.#writer = writer;
    this.#draft = new Draft(lake.draft(), columns);
  }

  // No column of a table refers to a stored file, so none has a value to keep.
  async *values(): AsyncGenerator<never> {}

  async apply(operation: WriteOperation): Promise<void> {
    if (operation.type !== 'RECORD')
      throw new TypeError(
        `An overwrite takes records, not a ${operation.type}`,
      );
    await this.#draft.add(operation.data);
  }

  async commit(
    checkpoint?: (write: Write<'sqlite'> | undefined) => Promise<void>,
  ): Promise<void> {
    await this.#draft.finish();
    this.#state.replace(this.#table, this.#writer, this.#draft.path);
    await this.#lake.sync(this.#table.name);
    await checkpoint?.(undefined);
  }

  async complete(): Promise<void> {}

  async discard(): Promise<void> {
    await this.#draft.remove();
    this.#draft = new Draft(this.#lake.draft(), this.#columns);
  }

  // After a commit the draft is the table, and no file has its path.
  async [Symbol.asyncDispose](): Promise<void> {
    await this.#draft.remove();
  }
}

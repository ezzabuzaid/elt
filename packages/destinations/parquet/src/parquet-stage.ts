import type { Write } from '@zukhruf/checkpoint';

import type { Stage, WriteOperation } from '@eltjs/elt';

import type { Draft } from './draft.ts';
import type { DraftFile } from './drafts-folder.ts';
import type { LakeState, TableWrite } from './lake-state.ts';
import type { OpenDrafts } from './open-drafts.ts';
import type { ParquetColumn } from './parquet-column.ts';

// Saves the checkpoint of a commit, and in its transaction what write does.
export type Checkpoint = (write: Write<'sqlite'> | undefined) => Promise<void>;

// The open load of a table. Its records go into one draft for each commit,
// which becomes a file of the table (ADR 0002): the draft is finished, the
// transaction of the checkpoint records it, and a rename places it.
export abstract class ParquetStage implements Stage<'sqlite'> {
  // Whether the table holds none of the copy's earlier rows.
  abstract readonly fresh: boolean;
  readonly reloading = false;
  protected readonly state: LakeState;
  protected readonly write: TableWrite;
  readonly #drafts: OpenDrafts;
  readonly #columns: readonly ParquetColumn[];
  // Takes the records of the next commit.
  #draft: Draft;

  constructor(
    state: LakeState,
    drafts: OpenDrafts,
    write: TableWrite,
    columns: readonly ParquetColumn[],
  ) {
    this.state = state;
    this.write = write;
    this.#drafts = drafts;
    this.#columns = columns;
    this.#draft = drafts.create(columns);
  }

  // Records, in the open transaction, that a finished draft becomes a file of
  // the table.
  protected abstract record(draft: DraftFile): void;

  // No column of a table refers to a stored file, so none has a value to keep.
  async *values(): AsyncGenerator<never> {}

  async apply(operation: WriteOperation): Promise<void> {
    // Only a DELETE can come, of a full refresh: elt drops its RESET, and
    // refuses an incremental append of a stream that emits deletions.
    if (operation.type !== 'RECORD')
      throw new TypeError(
        `Parquet takes records only, not a ${operation.type} of stream ${this.write.stream}`,
      );
    await this.#draft.add(operation.data);
  }

  // Whether no record came since the last commit.
  protected get empty(): boolean {
    return this.#draft.empty;
  }

  async commit(checkpoint?: Checkpoint): Promise<void> {
    await this.#draft.finish();
    await this.#drafts.sync();
    const file = { load: this.#drafts.load, draft: this.#draft.name };
    // Once the table may wait for the draft, the stage lets go of it, so no
    // discard removes it. The next load removes one that no table waits for.
    await this.save(checkpoint, () => {
      this.record(file);
      this.#draft = this.#drafts.create(this.#columns);
    });
    await this.state.place(file);
  }

  // Records what a commit decided in the transaction of its checkpoint, or in
  // one of its own for a full refresh, which has no checkpoint.
  protected async save(
    checkpoint: Checkpoint | undefined,
    record: () => void,
  ): Promise<void> {
    if (checkpoint === undefined) this.state.database.transaction(record);
    else
      await checkpoint(() => {
        record();
        return undefined;
      });
  }

  async complete(): Promise<void> {}

  async discard(): Promise<void> {
    await this.#draft.remove();
    this.#draft = this.#drafts.create(this.#columns);
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.#draft.remove();
  }
}

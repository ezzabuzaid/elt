import type { DraftFile } from './drafts-folder.ts';
import type { LakeState, TableWrite } from './lake-state.ts';
import type { OpenDrafts } from './open-drafts.ts';
import type { ParquetColumn } from './parquet-column.ts';
import { type Checkpoint, ParquetStage } from './parquet-stage.ts';

// A load that adds rows to a table: each commit that has rows adds one file,
// under the next number of the table.
export class AppendStage extends ParquetStage {
  readonly fresh: boolean;

  constructor(
    state: LakeState,
    drafts: OpenDrafts,
    write: TableWrite,
    columns: readonly ParquetColumn[],
    { fresh }: { fresh: boolean },
  ) {
    super(state, drafts, write, columns);
    this.fresh = fresh;
  }

  // A commit with no rows adds no file, and still makes the copy the owner of
  // the table, so the next load resumes from its checkpoint.
  override async commit(checkpoint?: Checkpoint): Promise<void> {
    if (this.empty)
      await this.save(checkpoint, () => this.state.appendNothing(this.write));
    else await super.commit(checkpoint);
  }

  protected override record(draft: DraftFile): void {
    this.state.append(this.write, draft);
  }
}

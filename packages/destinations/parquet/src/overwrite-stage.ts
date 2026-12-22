import type { DraftFile } from './drafts-folder.ts';
import { ParquetStage } from './parquet-stage.ts';

// One full refresh of a table: its one commit replaces every file of the
// table (ADR 0001), and leaves the table empty when there are no rows.
export class OverwriteStage extends ParquetStage {
  // The commit keeps none of the rows of the table.
  readonly fresh = true;

  protected override record(draft: DraftFile): void {
    this.state.overwrite(this.write, draft);
  }
}

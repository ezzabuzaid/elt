import type { Stage } from '@eltjs/elt';

import { AppendStage } from './append-stage.ts';
import type { LakeState } from './lake-state.ts';
import type { OpenDrafts } from './open-drafts.ts';
import { ParquetWriter } from './parquet-writer.ts';

export class AppendWriter extends ParquetWriter {
  override prepare(
    state: LakeState,
    drafts: OpenDrafts,
    writer: string,
  ): Stage<'sqlite'> {
    const write = this.write(writer);
    const stored = state.appending(write);
    return new AppendStage(state, drafts, write, this.columns, stored);
  }
}

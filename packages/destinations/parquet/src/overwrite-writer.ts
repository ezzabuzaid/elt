import type { Stage } from '@eltjs/elt';

import type { LakeState } from './lake-state.ts';
import type { OpenDrafts } from './open-drafts.ts';
import { OverwriteStage } from './overwrite-stage.ts';
import { ParquetWriter } from './parquet-writer.ts';

export class OverwriteWriter extends ParquetWriter {
  override prepare(
    state: LakeState,
    drafts: OpenDrafts,
    writer: string,
  ): Stage<'sqlite'> {
    const write = this.write(writer);
    state.overwriting(write);
    return new OverwriteStage(state, drafts, write, this.columns);
  }
}

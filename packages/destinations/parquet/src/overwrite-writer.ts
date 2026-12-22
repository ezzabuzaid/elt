import type {
  Clearing,
  CopyConfiguration,
  FieldValues,
  Stage,
} from '@eltjs/elt';
import { Writer } from '@eltjs/elt';

import type { LakeFolder } from './lake-folder.ts';
import { LakeState } from './lake-state.ts';
import { OverwriteStage } from './overwrite-stage.ts';
import type { ParquetColumn } from './parquet-column.ts';
import { parquetColumns } from './parquet-columns.ts';
import type { ParquetTable } from './parquet-table.ts';

export class OverwriteWriter extends Writer {
  readonly #lake: LakeFolder;
  readonly #table: ParquetTable;
  readonly #columns: readonly ParquetColumn[];

  constructor(
    configuration: CopyConfiguration,
    lake: LakeFolder,
    table: ParquetTable,
  ) {
    super(configuration.stream);
    this.#lake = lake;
    this.#table = table;
    this.#columns = parquetColumns(configuration.stream.jsonSchema);
    Object.freeze(this);
  }

  // Refuses a table that another writer owns before anything is read.
  prepare(state: LakeState, writer: string): Stage<'sqlite'> {
    state.refuse(this.#table, writer);
    return new OverwriteStage(
      this.#lake,
      state,
      this.#table,
      this.#columns,
      writer,
    );
  }

  override async clear(
    { writer }: Clearing,
    committed?: (values: FieldValues) => Promise<void>,
  ): Promise<void> {
    using state = new LakeState(this.#lake);
    state.clear(this.#table, writer);
    await committed?.(async function* () {});
  }
}

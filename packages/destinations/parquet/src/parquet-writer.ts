import type {
  Clearing,
  CopyConfiguration,
  FieldValues,
  Stage,
} from '@eltjs/elt';
import { Writer } from '@eltjs/elt';

import { columnTypes } from './column-types.ts';
import type { LakeFolder } from './lake-folder.ts';
import { LakeState, type TableWrite } from './lake-state.ts';
import type { OpenDrafts } from './open-drafts.ts';
import type { ParquetColumn } from './parquet-column.ts';
import { parquetColumns } from './parquet-columns.ts';
import type { ParquetTable } from './parquet-table.ts';

// How a copy loads a table, whatever its loading mode.
export abstract class ParquetWriter extends Writer<'sqlite'> {
  protected readonly columns: readonly ParquetColumn[];
  readonly #lake: LakeFolder;
  readonly #table: ParquetTable;

  constructor(
    configuration: CopyConfiguration,
    lake: LakeFolder,
    table: ParquetTable,
  ) {
    super(configuration.stream);
    this.columns = parquetColumns(configuration.stream.jsonSchema);
    this.#lake = lake;
    this.#table = table;
    Object.freeze(this);
  }

  // Opens the load of the table, and refuses, before anything is read, a table
  // that it cannot write.
  abstract prepare(
    state: LakeState,
    drafts: OpenDrafts,
    writer: string,
  ): Stage<'sqlite'>;

  // What a copy of the name writer writes.
  protected write(writer: string): TableWrite {
    return {
      table: this.#table,
      writer,
      stream: this.stream.name,
      types: columnTypes(this.columns),
    };
  }

  override async clear(
    { writer, reset }: Clearing<'sqlite'>,
    committed?: (values: FieldValues) => Promise<void>,
  ): Promise<void> {
    using state = new LakeState(this.#lake);
    await state.empty(this.#table, writer, reset);
    await committed?.(async function* () {});
  }
}

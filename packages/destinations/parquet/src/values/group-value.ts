import type { FieldRepetitionType, SchemaElement } from 'hyparquet';

import type { ParquetColumn } from '../parquet-column.ts';
import { ParquetValue } from './parquet-value.ts';

// An object of fields, as a Parquet group.
export class GroupValue extends ParquetValue {
  readonly requirement = 'an object';
  readonly #columns: readonly ParquetColumn[];

  constructor(columns: readonly ParquetColumn[]) {
    super();
    this.#columns = columns;
  }

  override elements(
    name: string,
    repetition: FieldRepetitionType,
  ): readonly SchemaElement[] {
    return [
      {
        name,
        repetition_type: repetition,
        num_children: this.#columns.length,
      },
      ...this.#columns.flatMap((column) => column.elements),
    ];
  }

  override encode(value: unknown) {
    if (value === null || typeof value !== 'object' || Array.isArray(value))
      return undefined;
    return Object.fromEntries(
      this.#columns.map((column) => [column.name, column.encode(value)]),
    );
  }
}

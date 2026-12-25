import type { FieldRepetitionType, SchemaElement } from 'hyparquet';

import { ParquetValue } from './parquet-value.ts';

// An array, as the three levels of a Parquet LIST:
// https://parquet.apache.org/docs/file-format/types/logicaltypes/#lists
export class ListValue extends ParquetValue {
  readonly requirement: string;
  readonly #item: ParquetValue;
  readonly #itemNullable: boolean;

  constructor(item: ParquetValue, itemNullable: boolean) {
    super();
    this.#item = item;
    this.#itemNullable = itemNullable;
    this.requirement = `an array whose every item is ${item.requirement}${itemNullable ? ' or null' : ''}`;
  }

  override elements(
    name: string,
    repetition: FieldRepetitionType,
  ): readonly SchemaElement[] {
    return [
      {
        name,
        repetition_type: repetition,
        num_children: 1,
        converted_type: 'LIST',
        logical_type: { type: 'LIST' },
      },
      { name: 'list', repetition_type: 'REPEATED', num_children: 1 },
      ...this.#item.elements(
        'element',
        this.#itemNullable ? 'OPTIONAL' : 'REQUIRED',
      ),
    ];
  }

  override encode(value: unknown) {
    if (!Array.isArray(value)) return undefined;
    const items = value
      .map((item: unknown) => (item === null ? null : this.#item.encode(item)))
      .filter((item) => item !== undefined);
    return items.length === value.length ? items : undefined;
  }
}

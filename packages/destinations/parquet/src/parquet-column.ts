import type { SchemaElement } from 'hyparquet';

import type { EncodedValue, ParquetValue } from './values/parquet-value.ts';

// A field of a record, or of an object in an array, as the file holds it.
export class ParquetColumn {
  readonly field: string;
  readonly name: string;
  readonly #value: ParquetValue;
  // Whether the field may be null, and whether a record may leave it out.
  readonly #nullable: boolean;
  readonly #optional: boolean;

  constructor(
    field: string,
    name: string,
    value: ParquetValue,
    { nullable, optional }: { nullable: boolean; optional: boolean },
  ) {
    this.field = field;
    this.name = name;
    this.#value = value;
    this.#nullable = nullable;
    this.#optional = optional;
  }

  get elements(): readonly SchemaElement[] {
    return this.#value.elements(
      this.name,
      this.#nullable || this.#optional ? 'OPTIONAL' : 'REQUIRED',
    );
  }

  encode(record: object): EncodedValue | null {
    if (!Object.hasOwn(record, this.field)) {
      if (this.#optional) return null;
      throw new TypeError(
        `Record is missing field ${JSON.stringify(this.field)}`,
      );
    }
    const value: unknown = Reflect.get(record, this.field);
    if (value === null && this.#nullable) return null;
    const encoded = this.#value.encode(value);
    if (encoded === undefined)
      throw new TypeError(
        `Field ${JSON.stringify(this.field)} requires ${this.#value.requirement}${this.#nullable ? ' or null' : ' (not null)'}`,
      );
    return encoded;
  }
}

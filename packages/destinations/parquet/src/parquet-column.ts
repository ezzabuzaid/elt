import type { SchemaElement } from 'hyparquet';

import type { SchemaColumn, Shape } from '@eltjs/elt';

import type { EncodedValue, ParquetValue } from './values/parquet-value.ts';

// A field of a record, or of an object inside one, as the file holds it.
export class ParquetColumn {
  readonly field: string;
  readonly name: string;
  readonly shape: Shape;
  readonly elements: readonly SchemaElement[];
  readonly #value: ParquetValue;
  // Whether the field may be null, and whether a record may leave it out.
  readonly #nullable: boolean;
  readonly #optional: boolean;

  constructor(
    { field, shape, nullable, optional }: SchemaColumn,
    name: string,
    value: ParquetValue,
  ) {
    this.field = field;
    this.name = name;
    this.shape = shape;
    this.elements = value.elements(
      name,
      nullable || optional ? 'OPTIONAL' : 'REQUIRED',
    );
    this.#value = value;
    this.#nullable = nullable;
    this.#optional = optional;
  }

  // Whether the writer may keep the smallest and the largest value of the
  // column, or of each column inside it, in the footer of the file, which every
  // reader loads first. It cuts long text there, and never a JSON value.
  get statistics(): boolean {
    return this.elements.every(
      ({ converted_type }) => converted_type !== 'JSON',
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
    // Only the shape sees an undeclared key of an object, which would be lost
    // with no error. A scalar is not asked: an integer may come as a bigint,
    // which its shape refuses. A value that fits its shape can still have a time
    // that nanoseconds in 64 bits do not reach.
    const fits = this.shape.kind === 'scalar' || this.shape.accepts(value);
    const encoded = fits ? this.#value.encode(value) : undefined;
    if (encoded === undefined)
      throw new TypeError(
        `Field ${JSON.stringify(this.field)} requires ${fits ? this.#value.requirement : this.shape.spelling}${this.#nullable ? ' or null' : ' (not null)'}`,
      );
    return encoded;
  }
}

import type { ParquetType } from '@eltjs/codec-parquet';

import {
  Field,
  type TypeOf,
  UnstorableValue,
  type ValueReader,
  misread,
  orNull,
} from './field.ts';

// A float of up to 64 bits. A number holds each value of a narrower one.
export class FloatField extends Field {
  readonly meaning = 'a floating-point number';
  readonly #type: TypeOf<'float'>;

  constructor(type: TypeOf<'float'>) {
    super();
    this.#type = type;
  }

  schema(nullable: boolean) {
    return { type: orNull('number', nullable) };
  }

  protected typedReader(type: ParquetType): ValueReader | undefined {
    if (type.kind !== 'float' || type.bitWidth > this.#type.bitWidth)
      return undefined;
    return (value) => {
      if (typeof value !== 'number') return misread(value);
      // The fingerprint of a record is JSON, which has none of them.
      if (!Number.isFinite(value) || Object.is(value, -0))
        throw new UnstorableValue(
          `elt has no number for ${value === 0 ? '-0' : value}`,
        );
      return value;
    };
  }
}

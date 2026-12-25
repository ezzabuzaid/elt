import { ParquetDecimal, type ParquetType } from '@eltjs/codec-parquet';

import {
  Field,
  type TypeOf,
  UnstorableValue,
  type ValueReader,
  misread,
  orNull,
} from './field.ts';

export class DecimalField extends Field {
  readonly meaning: string;
  readonly #precision: number;
  readonly #scale: number;

  constructor({ precision, scale }: TypeOf<'decimal'>) {
    super();
    this.#precision = precision;
    this.#scale = scale;
    this.meaning = `a decimal of ${precision} digits, ${scale} of them after the point, as text`;
  }

  schema(nullable: boolean) {
    return {
      type: orNull('string', nullable),
      format: 'decimal',
      precision: this.#precision,
      scale: this.#scale,
    } as const;
  }

  protected typedReader(type: ParquetType): ValueReader | undefined {
    if (
      type.kind !== 'decimal' ||
      type.scale > this.#scale ||
      type.precision - type.scale > this.#precision - this.#scale
    )
      return undefined;
    const factor = 10n ** BigInt(this.#scale - type.scale);
    const end = 10n ** BigInt(type.precision);
    return (value) => {
      if (!(value instanceof ParquetDecimal)) return misread(value);
      const { unscaled } = value;
      // The bytes of a decimal can hold more digits than its column declares.
      if (unscaled >= end || unscaled <= -end)
        throw new UnstorableValue(
          `${String(value)} has more than the ${type.precision} digits that its column declares`,
        );
      return String(new ParquetDecimal(unscaled * factor, this.#scale));
    };
  }
}

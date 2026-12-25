import type { ParquetType } from '@eltjs/codec-parquet';

import {
  Field,
  type TypeOf,
  type ValueReader,
  misread,
  orNull,
} from './field.ts';
import { timeText, unitDigits, unitNanoseconds } from './time-text.ts';

export class TimestampField extends Field {
  readonly meaning: string;
  readonly #type: TypeOf<'timestamp'>;

  constructor(type: TypeOf<'timestamp'>) {
    super();
    this.#type = type;
    this.meaning = type.isAdjustedToUTC
      ? 'an instant in UTC'
      : 'a date and a time of day in no zone';
  }

  schema(nullable: boolean) {
    return {
      type: orNull('string', nullable),
      format: this.#type.isAdjustedToUTC ? 'date-time' : 'date-time-local',
      precision: unitDigits[this.#type.unit],
    } as const;
  }

  protected typedReader(type: ParquetType): ValueReader | undefined {
    const { isAdjustedToUTC, unit } = this.#type;
    const digits = unitDigits[unit];
    if (
      type.kind !== 'timestamp' ||
      type.isAdjustedToUTC !== isAdjustedToUTC ||
      unitDigits[type.unit] > digits
    )
      return undefined;
    const nanoseconds = unitNanoseconds[type.unit];
    return (value) => {
      if (typeof value !== 'bigint') return misread(value);
      const text = timeText(value * nanoseconds, digits);
      return isAdjustedToUTC ? text : text.slice(0, -1);
    };
  }
}

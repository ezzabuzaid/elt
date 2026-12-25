import type { ParquetType } from '@eltjs/codec-parquet';

import {
  Field,
  type TypeOf,
  UnstorableValue,
  type ValueReader,
  misread,
  orNull,
} from './field.ts';
import {
  dayNanoseconds,
  timeText,
  unitDigits,
  unitNanoseconds,
} from './time-text.ts';

export class TimeField extends Field {
  readonly meaning: string;
  readonly #type: TypeOf<'time'>;

  constructor(type: TypeOf<'time'>) {
    super();
    this.#type = type;
    this.meaning = type.isAdjustedToUTC
      ? 'a time of day in UTC'
      : 'a time of day in no zone';
  }

  // elt has no format for a time of day in a zone.
  schema(nullable: boolean) {
    return {
      type: orNull('string', nullable),
      format: 'time-local',
      precision: unitDigits[this.#type.unit],
    } as const;
  }

  protected typedReader(type: ParquetType): ValueReader | undefined {
    const digits = unitDigits[this.#type.unit];
    if (
      type.kind !== 'time' ||
      type.isAdjustedToUTC !== this.#type.isAdjustedToUTC ||
      unitDigits[type.unit] > digits
    )
      return undefined;
    const nanoseconds = unitNanoseconds[type.unit];
    return (value) => {
      if (typeof value !== 'number' && typeof value !== 'bigint')
        return misread(value);
      const time = BigInt(value) * nanoseconds;
      if (time < 0n || time >= dayNanoseconds)
        throw new UnstorableValue('it is not a time from 00:00 to 24:00');
      return timeText(time, digits).slice(11, -1);
    };
  }
}

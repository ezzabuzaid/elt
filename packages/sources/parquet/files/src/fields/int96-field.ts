import { ParquetInt96, type ParquetType } from '@eltjs/codec-parquet';

import { Field, type ValueReader, misread, orNull } from './field.ts';
import { dayNanoseconds, timeText } from './time-text.ts';

// The Julian day of 1970-01-01.
const epochDay = 2_440_588n;

export class Int96Field extends Field {
  readonly meaning =
    'a date and a time of day that the files store as INT96, which does not say its zone';

  schema(nullable: boolean) {
    return {
      type: orNull('string', nullable),
      format: 'date-time-local',
      precision: 9,
    } as const;
  }

  protected typedReader({ kind }: ParquetType): ValueReader | undefined {
    if (kind !== 'int96') return undefined;
    return (value) =>
      value instanceof ParquetInt96
        ? timeText(
            (BigInt(value.julianDay) - epochDay) * dayNanoseconds +
              value.nanoseconds,
            9,
          ).slice(0, -1)
        : misread(value);
  }
}

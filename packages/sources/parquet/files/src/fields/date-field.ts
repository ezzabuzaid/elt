import type { ParquetType } from '@eltjs/codec-parquet';

import { Field, type ValueReader, misread, orNull } from './field.ts';
import { dayNanoseconds, timeText } from './time-text.ts';

export class DateField extends Field {
  readonly meaning = 'a day of the calendar';

  schema(nullable: boolean) {
    return { type: orNull('string', nullable), format: 'date' } as const;
  }

  protected typedReader({ kind }: ParquetType): ValueReader | undefined {
    if (kind !== 'date') return undefined;
    return (value) =>
      typeof value === 'number'
        ? timeText(BigInt(value) * dayNanoseconds, 0).slice(0, 10)
        : misread(value);
  }
}

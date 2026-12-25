import { ParquetInterval, type ParquetType } from '@eltjs/codec-parquet';

import { Field, type ValueReader, misread, orNull } from './field.ts';

export class IntervalField extends Field {
  readonly meaning =
    'an interval, whose three counts do not convert into each other';

  schema(nullable: boolean) {
    return {
      type: orNull('object', nullable),
      properties: {
        months: { type: 'integer' },
        days: { type: 'integer' },
        milliseconds: { type: 'integer' },
      },
      required: ['months', 'days', 'milliseconds'],
    } as const;
  }

  protected typedReader({ kind }: ParquetType): ValueReader | undefined {
    if (kind !== 'interval') return undefined;
    return (value) => {
      if (!(value instanceof ParquetInterval)) return misread(value);
      const { months, days, milliseconds } = value;
      return { months, days, milliseconds };
    };
  }
}

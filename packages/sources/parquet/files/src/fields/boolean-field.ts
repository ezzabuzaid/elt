import type { ParquetType } from '@eltjs/codec-parquet';

import { Field, type ValueReader, misread, orNull } from './field.ts';

export class BooleanField extends Field {
  readonly meaning = 'true or false';

  schema(nullable: boolean) {
    return { type: orNull('boolean', nullable) };
  }

  protected typedReader({ kind }: ParquetType): ValueReader | undefined {
    if (kind !== 'boolean') return undefined;
    return (value) => (typeof value === 'boolean' ? value : misread(value));
  }
}

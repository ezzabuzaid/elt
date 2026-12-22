import type { SchemaElement } from 'hyparquet';

import type { DeclaredFormat } from '@eltjs/elt';

import { ScalarValue } from './scalar-value.ts';

// The physical type that holds the digits of a decimal, as the Parquet format
// gives it: https://parquet.apache.org/docs/file-format/types/logicaltypes/#decimal
const storage = (precision: number): Omit<SchemaElement, 'name'> => {
  if (precision <= 9) return { type: 'INT32' };
  if (precision <= 18) return { type: 'INT64' };
  return { type: 'FIXED_LEN_BYTE_ARRAY', type_length: 16 };
};

// A decimal of a precision up to 38, whose digits are one integer.
export class DecimalValue extends ScalarValue {
  readonly requirement: string;
  protected readonly type: Omit<SchemaElement, 'name' | 'repetition_type'>;
  readonly #format: Extract<DeclaredFormat, { name: 'decimal' }>;

  constructor(
    format: Extract<DeclaredFormat, { name: 'decimal' }>,
    precision: number,
    scale: number,
  ) {
    super();
    this.#format = format;
    this.requirement = `a canonical decimal(${precision},${scale})`;
    this.type = {
      ...storage(precision),
      converted_type: 'DECIMAL',
      logical_type: { type: 'DECIMAL', precision, scale },
      precision,
      scale,
    };
  }

  override encode(value: unknown): bigint | undefined {
    // The format accepts only text with every digit of the scale, so the text
    // without its point is the integer.
    return typeof value === 'string' && this.#format.accepts(value)
      ? BigInt(value.replace('.', ''))
      : undefined;
  }
}

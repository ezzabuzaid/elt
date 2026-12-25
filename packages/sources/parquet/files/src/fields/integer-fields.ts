import type { ParquetType } from '@eltjs/codec-parquet';

import {
  Field,
  type TypeOf,
  type ValueReader,
  misread,
  orNull,
} from './field.ts';

// An integer of up to 32 bits.
export class NumberIntegerField extends Field {
  readonly meaning = 'an integer';
  readonly #type: TypeOf<'integer'>;

  constructor(type: TypeOf<'integer'>) {
    super();
    this.#type = type;
  }

  schema(nullable: boolean) {
    return { type: orNull('integer', nullable) };
  }

  protected typedReader(type: ParquetType): ValueReader | undefined {
    if (!holdsInteger(this.#type, type)) return undefined;
    return (value) => (typeof value === 'number' ? value : misread(value));
  }
}

// An integer of 64 bits, which a number rounds past 2^53. An unsigned one can
// also pass the largest int64.
export class TextIntegerField extends Field {
  readonly meaning: string;
  readonly #type: TypeOf<'integer'>;

  constructor(type: TypeOf<'integer'>) {
    super();
    this.#type = type;
    this.meaning = type.signed
      ? 'an integer of 64 bits, as text'
      : 'an unsigned integer of 64 bits, as text';
  }

  schema(nullable: boolean) {
    const type = orNull('string', nullable);
    return this.#type.signed
      ? ({ type, format: 'int64' } as const)
      : ({ type, format: 'decimal', precision: 20, scale: 0 } as const);
  }

  protected typedReader(type: ParquetType): ValueReader | undefined {
    if (!holdsInteger(this.#type, type)) return undefined;
    return (value) =>
      typeof value === 'number' || typeof value === 'bigint'
        ? String(value)
        : misread(value);
  }
}

// A signed integer holds an unsigned one that is narrower, and an unsigned one
// holds no signed one.
function holdsInteger(field: TypeOf<'integer'>, type: ParquetType): boolean {
  if (type.kind !== 'integer') return false;
  return field.signed === type.signed
    ? type.bitWidth <= field.bitWidth
    : field.signed && type.bitWidth < field.bitWidth;
}

import type { ParquetType } from '@eltjs/codec-parquet';

import { Field, type ValueReader, misread, orNull } from './field.ts';

const meanings = {
  string: 'text',
  enum: 'a name of an enumeration',
  uuid: 'a UUID',
} as const;

export class TextField extends Field {
  readonly meaning: string;
  readonly #kind: keyof typeof meanings;

  constructor(kind: keyof typeof meanings) {
    super();
    this.#kind = kind;
    this.meaning = meanings[kind];
  }

  schema(nullable: boolean) {
    return { type: orNull('string', nullable) };
  }

  protected typedReader({ kind }: ParquetType): ValueReader | undefined {
    if (kind !== this.#kind) return undefined;
    return (value) => (typeof value === 'string' ? value : misread(value));
  }
}

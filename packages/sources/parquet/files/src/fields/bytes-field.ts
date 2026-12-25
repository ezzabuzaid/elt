import { isDeepStrictEqual } from 'node:util';

import type { ParquetType } from '@eltjs/codec-parquet';

import {
  Field,
  type TypeOf,
  type ValueReader,
  misread,
  orNull,
} from './field.ts';

type BytesType = TypeOf<'bytes' | 'bson' | 'geometry' | 'geography'>;

export class BytesField extends Field {
  readonly meaning: string;
  readonly #type: BytesType;

  constructor(type: BytesType) {
    super();
    this.#type = type;
    this.meaning = `${content(type)}, as base64`;
  }

  schema(nullable: boolean) {
    return {
      type: orNull('string', nullable),
      contentEncoding: 'base64',
    } as const;
  }

  // Bytes of any length are bytes, and a shape in another reference system is
  // another shape.
  protected typedReader(type: ParquetType): ValueReader | undefined {
    if (
      !isDeepStrictEqual(type, this.#type) &&
      !(type.kind === 'bytes' && this.#type.kind === 'bytes')
    )
      return undefined;
    return (value) =>
      value instanceof Uint8Array ? value.toBase64() : misread(value);
  }
}

function content(type: BytesType): string {
  switch (type.kind) {
    case 'bytes':
      return 'bytes';
    case 'bson':
      return 'a BSON document';
    case 'geometry':
    case 'geography':
      return `the WKB of a ${type.kind} in the reference system ${type.crs}`;
  }
}

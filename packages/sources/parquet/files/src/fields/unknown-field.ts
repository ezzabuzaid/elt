import type { ParquetType } from '@eltjs/codec-parquet';

import { Field, type TypeOf } from './field.ts';

// A value whose annotation nobody here knows, as what the files store.
export class UnknownField extends Field {
  readonly meaning: string;
  readonly #annotation: TypeOf<'unknown'>['annotation'];
  readonly #stored: Field;

  constructor(annotation: TypeOf<'unknown'>['annotation'], stored: Field) {
    super();
    this.#annotation = annotation;
    this.#stored = stored;
    this.meaning = `${stored.meaning}, which the files annotate as ${annotation}`;
  }

  schema(nullable: boolean) {
    return this.#stored.schema(nullable);
  }

  protected typedReader(type: ParquetType) {
    return type.kind === 'unknown' && type.annotation === this.#annotation
      ? this.#stored.reader(type.type)
      : undefined;
  }
}

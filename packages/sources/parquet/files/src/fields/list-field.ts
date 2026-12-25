import type { ParquetType } from '@eltjs/codec-parquet';

import { Field, type ValueReader, misread, orNull } from './field.ts';
import type { Member } from './member.ts';

export class ListField extends Field {
  readonly meaning = 'a list';
  readonly #item: Member;

  constructor(item: Member) {
    super();
    this.#item = item;
  }

  schema(nullable: boolean) {
    return { type: orNull('array', nullable), items: this.#item.schema };
  }

  protected typedReader(type: ParquetType): ValueReader | undefined {
    if (type.kind !== 'list') return undefined;
    const read = this.#item.reader(type.element);
    return (
      read &&
      ((value) => (Array.isArray(value) ? value.map(read) : misread(value)))
    );
  }
}

import type {
  ParquetGroup,
  ParquetType,
  ParquetValue,
} from '@eltjs/codec-parquet';

import { Field, type ValueReader, misread, orNull } from './field.ts';
import { type Member, memberReaders } from './member.ts';

const meanings = {
  group: 'an object',
  variant:
    'a VARIANT as the files store it: its metadata, its value and, when it is shredded, its typed_value',
} as const;

export class GroupField extends Field {
  readonly meaning: string;
  readonly #kind: keyof typeof meanings;
  readonly #members: ReadonlyMap<string, Member>;

  constructor(
    kind: keyof typeof meanings,
    members: ReadonlyMap<string, Member>,
  ) {
    super();
    this.#kind = kind;
    this.#members = members;
    this.meaning = meanings[kind];
  }

  schema(nullable: boolean) {
    return {
      type: orNull('object', nullable),
      properties: Object.fromEntries(
        [...this.#members].map(([name, member]) => [name, member.schema]),
      ),
      required: [...this.#members.keys()],
    };
  }

  protected typedReader(type: ParquetType): ValueReader | undefined {
    if (type.kind !== this.#kind) return undefined;
    const readers = memberReaders(this.#members, type.fields);
    return (
      readers &&
      ((value) =>
        isGroup(value)
          ? Object.fromEntries(
              [...readers].map(([name, read]) => [
                name,
                read(value[name] ?? null),
              ]),
            )
          : misread(value))
    );
  }
}

function isGroup(value: ParquetValue): value is ParquetGroup {
  return (
    typeof value === 'object' &&
    value !== null &&
    Object.getPrototypeOf(value) === Object.prototype
  );
}

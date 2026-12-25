import type { ParquetType } from '@eltjs/codec-parquet';

import { Field, type ValueReader } from './field.ts';
import { GroupField } from './group-field.ts';
import { ListField } from './list-field.ts';
import { Member } from './member.ts';

// A list of the entries, so that a key can be of any type, and a key that
// repeats loses no value.
export class MapField extends Field {
  readonly meaning =
    'a map, as a list of its keys and values in the order of the file. The last value of a key that repeats is the one that counts';
  readonly #entries: ListField;

  constructor(key: Member, value: Member) {
    super();
    const entry = new GroupField(
      'group',
      new Map([
        ['key', key],
        ['value', value],
      ]),
    );
    this.#entries = new ListField(new Member(entry, false));
  }

  schema(nullable: boolean) {
    return this.#entries.schema(nullable);
  }

  protected typedReader(type: ParquetType): ValueReader | undefined {
    if (type.kind !== 'map') return undefined;
    return this.#entries.reader({
      kind: 'list',
      element: {
        name: 'entry',
        nullable: false,
        type: {
          kind: 'group',
          fields: [
            { ...type.key, name: 'key' },
            { ...type.value, name: 'value' },
          ],
        },
      },
    });
  }
}

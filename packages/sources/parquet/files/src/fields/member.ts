import type { ParquetField, ParquetValue } from '@eltjs/codec-parquet';
import type { FieldSchema, JsonValue } from '@eltjs/elt';

import type { Field } from './field.ts';

export type MemberReader = (value: ParquetValue) => JsonValue;

// A field in its place: a column, the item of a list, a part of a group.
export class Member {
  readonly nullable: boolean;
  readonly field: Field;

  constructor(field: Field, nullable: boolean) {
    this.field = field;
    this.nullable = nullable;
  }

  get schema(): FieldSchema {
    return {
      ...this.field.schema(this.nullable),
      description: this.field.meaning,
    };
  }

  // Undefined for a field of a file with a value that this one cannot hold.
  reader({ nullable, type }: ParquetField): MemberReader | undefined {
    if (nullable && !this.nullable) return undefined;
    const read = this.field.reader(type);
    return read && ((value) => (value === null ? null : read(value)));
  }
}

// What reads each member of the fields that a file has. A member that the file
// does not have is null. Undefined for a file with a field that no member holds,
// or without one that is never null.
export function memberReaders(
  members: ReadonlyMap<string, Member>,
  fields: readonly ParquetField[],
): ReadonlyMap<string, MemberReader> | undefined {
  if (fields.some(({ name }) => !members.has(name))) return undefined;
  const byName = new Map(fields.map((field) => [field.name, field]));
  const readers = new Map<string, MemberReader>();
  for (const [name, member] of members) {
    const field = byName.get(name);
    let read: MemberReader | undefined;
    if (field !== undefined) read = member.reader(field);
    else if (member.nullable) read = () => null;
    if (read === undefined) return undefined;
    readers.set(name, read);
  }
  return readers;
}

import type { ParquetField, ParquetType } from '@eltjs/codec-parquet';

import { BooleanField } from './fields/boolean-field.ts';
import { BytesField } from './fields/bytes-field.ts';
import { DateField } from './fields/date-field.ts';
import { DecimalField } from './fields/decimal-field.ts';
import type { Field } from './fields/field.ts';
import { FloatField } from './fields/float-field.ts';
import { GroupField } from './fields/group-field.ts';
import { Int96Field } from './fields/int96-field.ts';
import {
  NumberIntegerField,
  TextIntegerField,
} from './fields/integer-fields.ts';
import { IntervalField } from './fields/interval-field.ts';
import { JsonField } from './fields/json-field.ts';
import { ListField } from './fields/list-field.ts';
import { MapField } from './fields/map-field.ts';
import { Member } from './fields/member.ts';
import { NullField } from './fields/null-field.ts';
import { TextField } from './fields/text-field.ts';
import { TimeField } from './fields/time-field.ts';
import { TimestampField } from './fields/timestamp-field.ts';
import { UnknownField } from './fields/unknown-field.ts';

// The members of a stream for the columns of its files, by name.
export function declaredMembers(
  fields: readonly ParquetField[],
): ReadonlyMap<string, Member> {
  return new Map(fields.map((field) => [field.name, declaredMember(field)]));
}

function declaredMember({ type, nullable }: ParquetField): Member {
  return new Member(declaredField(type), nullable);
}

function declaredField(type: ParquetType): Field {
  switch (type.kind) {
    case 'boolean':
      return new BooleanField();
    case 'integer':
      return type.bitWidth === 64
        ? new TextIntegerField(type)
        : new NumberIntegerField(type);
    case 'float':
      return new FloatField(type);
    case 'decimal':
      return new DecimalField(type);
    case 'date':
      return new DateField();
    case 'time':
      return new TimeField(type);
    case 'timestamp':
      return new TimestampField(type);
    case 'int96':
      return new Int96Field();
    case 'interval':
      return new IntervalField();
    case 'string':
    case 'enum':
    case 'uuid':
      return new TextField(type.kind);
    case 'json':
      return new JsonField();
    case 'bson':
    case 'bytes':
    case 'geometry':
    case 'geography':
      return new BytesField(type);
    case 'null':
      return new NullField();
    case 'list':
      return new ListField(declaredMember(type.element));
    case 'map':
      return new MapField(declaredMember(type.key), declaredMember(type.value));
    case 'group':
    case 'variant':
      return new GroupField(type.kind, declaredMembers(type.fields));
    case 'unknown':
      return new UnknownField(type.annotation, declaredField(type.type));
  }
}

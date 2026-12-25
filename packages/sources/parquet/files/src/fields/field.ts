import type { ParquetType, ParquetValue } from '@eltjs/codec-parquet';
import type { FieldSchema, JsonValue } from '@eltjs/elt';

// Gives what a record holds for a value of a file that is not null.
export type ValueReader = (value: NonNullable<ParquetValue>) => JsonValue;

// A value of a file that elt has no exact value for.
export class UnstorableValue extends Error {
  override readonly name = 'UnstorableValue';
}

// What a stream declares for one type that the files of a folder have together,
// and how it reads each value of a file into it.
export abstract class Field {
  // What a value is, for the descriptions of the stream, and not how a record
  // spells it: a destination stores base64 as the bytes.
  abstract readonly meaning: string;

  abstract schema(nullable: boolean): FieldSchema;

  // Undefined for a type with a value that the field cannot hold. A file can
  // have a narrower type than the field, and its values are of its own type.
  reader(type: ParquetType): ValueReader | undefined {
    return type.kind === 'null' ? misread : this.typedReader(type);
  }

  protected abstract typedReader(
    type: Exclude<ParquetType, { kind: 'null' }>,
  ): ValueReader | undefined;
}

export type TypeOf<Kind extends ParquetType['kind']> = Extract<
  ParquetType,
  { kind: Kind }
>;

// For a value that is not of the type that its file declares: a defect of the
// codec, and no value of a user.
export function misread(value: ParquetValue): never {
  throw new TypeError(
    `A Parquet value is a ${typeof value}, which its column does not hold`,
  );
}

export function orNull<Type extends string>(
  type: Type,
  nullable: boolean,
): Type | readonly [Type, 'null'] {
  return nullable ? [type, 'null'] : type;
}

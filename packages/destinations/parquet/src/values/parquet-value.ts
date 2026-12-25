import type { FieldRepetitionType, SchemaElement } from 'hyparquet';

// A value as hyparquet-writer takes it.
export type EncodedValue =
  | string
  | number
  | bigint
  | boolean
  | Uint8Array
  | readonly (EncodedValue | null)[]
  | { readonly [name: string]: EncodedValue | null };

// What a column, an item of a list or a field of a group holds.
export abstract class ParquetValue {
  // What a value must be, as an error says it.
  abstract readonly requirement: string;

  // The elements of the file's schema that hold the value under a name: the
  // value's own, then those inside it.
  abstract elements(
    name: string,
    repetition: FieldRepetitionType,
  ): readonly SchemaElement[];

  // The value as the file holds it; undefined for one that is not of this type.
  abstract encode(value: unknown): EncodedValue | undefined;
}

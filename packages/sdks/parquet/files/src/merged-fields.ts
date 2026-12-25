import { isDeepStrictEqual } from 'node:util';

import type { ParquetField, ParquetType } from '@eltjs/codec-parquet';

import {
  ParquetColumnConflictError,
  type ParquetColumnPath,
  type ParquetTypeInFile,
} from './parquet-column-errors.ts';

export interface FieldsInFile {
  readonly file: string;
  readonly fields: readonly ParquetField[];
}

interface FieldInFile {
  readonly file: string;
  readonly field: ParquetField;
}

type Kind = ParquetType['kind'];
type TypeOf<K extends Kind> = Extract<ParquetType, { kind: K }>;

// The fields of every file, united by name in the order of first appearance. A
// field that a file does not have is null in its rows. `holder` is the value that
// has the fields, and undefined for the columns of the files.
export function mergedFields(
  files: readonly FieldsInFile[],
  holder?: ParquetColumnPath,
): ParquetField[] {
  const byName = new Map<string, [FieldInFile, ...FieldInFile[]]>();
  for (const { file, fields } of files)
    for (const field of fields) {
      const same = byName.get(field.name);
      if (same === undefined) byName.set(field.name, [{ file, field }]);
      else same.push({ file, field });
    }
  return [...byName.values()].map(([first, ...others]) => {
    const field = mergedField(first, others, holder);
    return others.length + 1 < files.length
      ? { ...field, nullable: true }
      : field;
  });
}

function mergedField(
  first: FieldInFile,
  others: readonly FieldInFile[],
  holder: ParquetColumnPath | undefined,
): ParquetField {
  const all = [first, ...others];
  const { name } = first.field;
  // A column that has only nulls says nothing of the type of the others.
  const typed = all
    .map(({ file, field: { type } }) => ({ file, type }))
    .filter(({ type }) => type.kind !== 'null');
  const [firstTyped, ...othersTyped] = typed;
  return {
    name,
    nullable:
      typed.length < all.length || all.some(({ field }) => field.nullable),
    type:
      firstTyped === undefined
        ? first.field.type
        : new ColumnTypes(
            firstTyped,
            othersTyped,
            holder === undefined ? [name] : [...holder, name],
          ).merged(),
  };
}

// The types that the files give one value, at least one of which is of another
// type than null.
class ColumnTypes {
  readonly #first: ParquetTypeInFile;
  readonly #others: readonly ParquetTypeInFile[];
  readonly #place: ParquetColumnPath;

  constructor(
    first: ParquetTypeInFile,
    others: readonly ParquetTypeInFile[],
    place: ParquetColumnPath,
  ) {
    this.#first = first;
    this.#others = others;
    this.#place = place;
  }

  // The narrowest type that holds every value of each of the types.
  merged(): ParquetType {
    const { type } = this.#first;
    const different = this.#others.find(
      (other) => !isDeepStrictEqual(other.type, type),
    );
    if (different === undefined) return type;
    switch (type.kind) {
      case 'integer':
        return this.#integer();
      case 'float':
        return this.#float();
      case 'decimal':
        return this.#decimal();
      case 'time':
        return {
          kind: 'time',
          physical: { name: 'INT64' },
          ...this.#clock('time', type.isAdjustedToUTC),
        };
      // The count of a finer unit can pass 64 bits, for a time in milliseconds
      // after the year 2262 as nanoseconds. The value of a row is a bigint,
      // which holds it.
      case 'timestamp':
        return {
          kind: 'timestamp',
          physical: { name: 'INT64' },
          ...this.#clock('timestamp', type.isAdjustedToUTC),
        };
      case 'bytes':
        this.#allOfKind('bytes');
        return { kind: 'bytes', physical: { name: 'BYTE_ARRAY' } };
      case 'list':
        return {
          kind: 'list',
          element: this.#member('list', type, (list) => list.element),
        };
      case 'map':
        return {
          kind: 'map',
          key: this.#member('map', type, (map) => map.key),
          value: this.#member('map', type, (map) => map.value),
        };
      case 'group':
        return {
          kind: 'group',
          fields: mergedFields(
            this.#allOfKind('group').map(({ file, type: { fields } }) => ({
              file,
              fields,
            })),
            this.#place,
          ),
        };
      // Two variants of different types are here too. Their fields are not those
      // of a group: a field that one file shreds into `typed_value` is in the
      // `value` of another, and the format lets each file shred in its own way. A
      // reader of united fields would miss the one that is in `value`.
      // https://github.com/apache/parquet-format/blob/master/VariantShredding.md
      default:
        throw this.#conflict(this.#first, different);
    }
  }

  #integer(): TypeOf<'integer'> {
    const all = this.#allOfKind('integer');
    const signed = all.find(({ type }) => type.signed);
    const uint64 = all.find(({ type }) => !type.signed && type.bitWidth === 64);
    if (signed !== undefined && uint64 !== undefined)
      throw this.#conflict(signed, uint64);
    const bits = largest(
      all.map(({ type }) =>
        // A signed integer holds an unsigned one of half its width.
        signed !== undefined && !type.signed
          ? type.bitWidth * 2
          : type.bitWidth,
      ),
    );
    const bitWidth = ([8, 16, 32] as const).find((width) => width >= bits);
    const kind = { kind: 'integer', signed: signed !== undefined } as const;
    return bitWidth === undefined
      ? { ...kind, physical: { name: 'INT64' }, bitWidth: 64 }
      : { ...kind, physical: { name: 'INT32' }, bitWidth };
  }

  #float(): TypeOf<'float'> {
    return this.#allOfKind('float').some(({ type }) => type.bitWidth === 64)
      ? { kind: 'float', physical: { name: 'DOUBLE' }, bitWidth: 64 }
      : { kind: 'float', physical: { name: 'FLOAT' }, bitWidth: 32 };
  }

  // Stored as the format stores a decimal of so many digits. A BYTE_ARRAY has no
  // limit, so every two decimals have one that holds both.
  #decimal(): TypeOf<'decimal'> {
    const types = this.#allOfKind('decimal').map(({ type }) => type);
    const scale = largest(types.map((type) => type.scale));
    const precision =
      scale + largest(types.map((type) => type.precision - type.scale));
    const name =
      precision <= 9 ? 'INT32' : precision <= 18 ? 'INT64' : 'BYTE_ARRAY';
    return { kind: 'decimal', physical: { name }, precision, scale };
  }

  // Two times of one clock that differ do so by their units, so the finer one is
  // never the milliseconds.
  #clock(
    kind: 'time' | 'timestamp',
    isAdjustedToUTC: boolean,
  ): { unit: 'micros' | 'nanos'; isAdjustedToUTC: boolean } {
    const all = this.#allOfKind(kind);
    const other = all.find(
      ({ type }) => type.isAdjustedToUTC !== isAdjustedToUTC,
    );
    if (other !== undefined) throw this.#conflict(this.#first, other);
    const unit = all.some(({ type }) => type.unit === 'nanos')
      ? 'nanos'
      : 'micros';
    return { unit, isAdjustedToUTC };
  }

  #member<K extends 'list' | 'map'>(
    kind: K,
    first: TypeOf<K>,
    member: (type: TypeOf<K>) => ParquetField,
  ): ParquetField {
    return mergedField(
      { file: this.#first.file, field: member(first) },
      this.#allOfKind(kind)
        .slice(1)
        .map(({ file, type }) => ({ file, field: member(type) })),
      this.#place,
    );
  }

  // Each of the types, once all of them are of the kind.
  #allOfKind<K extends Kind>(kind: K): { file: string; type: TypeOf<K> }[] {
    return [this.#first, ...this.#others].map((each) => {
      if (!isOfKind(kind, each.type)) throw this.#conflict(this.#first, each);
      return { file: each.file, type: each.type };
    });
  }

  #conflict(
    one: ParquetTypeInFile,
    other: ParquetTypeInFile,
  ): ParquetColumnConflictError {
    return new ParquetColumnConflictError(this.#place, [one, other]);
  }
}

function isOfKind<K extends Kind>(
  kind: K,
  type: ParquetType,
): type is TypeOf<K> {
  return type.kind === kind;
}

function largest(numbers: readonly number[]): number {
  return numbers.reduce((most, number) => Math.max(most, number), 0);
}

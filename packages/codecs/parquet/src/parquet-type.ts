// How the file stores each value of a leaf.
export type PhysicalType =
  | Stored<'BOOLEAN'>
  | Stored<'INT32'>
  | Stored<'INT64'>
  | Stored<'INT96'>
  | Stored<'FLOAT'>
  | Stored<'DOUBLE'>
  | Stored<'BYTE_ARRAY'>
  | FixedBytes;

export interface Stored<Name extends string> {
  readonly name: Name;
}

export interface FixedBytes<
  Length extends number = number,
> extends Stored<'FIXED_LEN_BYTE_ARRAY'> {
  readonly length: Length;
}

export type ParquetTimeUnit = 'millis' | 'micros' | 'nanos';

interface Leaf<Kind extends string, Physical extends PhysicalType> {
  readonly kind: Kind;
  readonly physical: Physical;
}

// What a leaf of the schema holds. The comment of each kind is the value that a
// row gives for it.
export type ParquetLeafType =
  // boolean
  | Leaf<'boolean', Stored<'BOOLEAN'>>
  // number
  | (Leaf<'integer', Stored<'INT32'>> & {
      readonly bitWidth: 8 | 16 | 32;
      readonly signed: boolean;
    })
  // bigint
  | (Leaf<'integer', Stored<'INT64'>> & {
      readonly bitWidth: 64;
      readonly signed: boolean;
    })
  // number, with NaN, the infinities and -0
  | (Leaf<'float', FixedBytes<2>> & { readonly bitWidth: 16 })
  | (Leaf<'float', Stored<'FLOAT'>> & { readonly bitWidth: 32 })
  | (Leaf<'float', Stored<'DOUBLE'>> & { readonly bitWidth: 64 })
  // ParquetDecimal
  | (Leaf<
      'decimal',
      Stored<'INT32'> | Stored<'INT64'> | Stored<'BYTE_ARRAY'> | FixedBytes
    > & { readonly precision: number; readonly scale: number })
  // number: days since 1970-01-01
  | Leaf<'date', Stored<'INT32'>>
  // number: milliseconds since midnight
  | (Leaf<'time', Stored<'INT32'>> & {
      readonly unit: 'millis';
      readonly isAdjustedToUTC: boolean;
    })
  // bigint: the count of the unit since midnight
  | (Leaf<'time', Stored<'INT64'>> & {
      readonly unit: 'micros' | 'nanos';
      readonly isAdjustedToUTC: boolean;
    })
  // bigint: the count of the unit since 1970-01-01T00:00:00, in UTC when
  // isAdjustedToUTC, else on a wall clock of no zone
  | (Leaf<'timestamp', Stored<'INT64'>> & {
      readonly unit: ParquetTimeUnit;
      readonly isAdjustedToUTC: boolean;
    })
  // ParquetInt96
  | Leaf<'int96', Stored<'INT96'>>
  // ParquetInterval
  | Leaf<'interval', FixedBytes<12>>
  // string
  | Leaf<'string', Stored<'BYTE_ARRAY'>>
  | Leaf<'enum', Stored<'BYTE_ARRAY'>>
  // string: the text of the document, not parsed
  | Leaf<'json', Stored<'BYTE_ARRAY'>>
  // string: 8-4-4-4-12 hexadecimal digits in lower case
  | Leaf<'uuid', FixedBytes<16>>
  // Uint8Array: the BSON document
  | Leaf<'bson', Stored<'BYTE_ARRAY'>>
  // Uint8Array
  | Leaf<'bytes', Stored<'BYTE_ARRAY'> | FixedBytes>
  // Uint8Array: WKB
  | (Leaf<'geometry', Stored<'BYTE_ARRAY'>> & { readonly crs: string })
  | (Leaf<'geography', Stored<'BYTE_ARRAY'>> & {
      readonly crs: string;
      // The algorithm of the edges. SPHERICAL can be wrong: it is what the format
      // gives a type that names none, and hyparquet does not tell a type that
      // names none from one with an algorithm of a newer version of the format.
      readonly algorithm: string;
    })
  // null, always: the annotation UNKNOWN of the format, which Arrow writes for
  // a column that has nulls and no type
  | Leaf<'null', PhysicalType>;

// A named value of the schema: a column, a field of a group, the element of a
// list, or the key or the value of a map.
export interface ParquetField {
  readonly name: string;
  readonly nullable: boolean;
  readonly type: ParquetType;
}

type KnownType =
  | ParquetLeafType
  // ParquetValue[]
  | { readonly kind: 'list'; readonly element: ParquetField }
  // { key, value }[], in the order of the file, with each repeated key
  | {
      readonly kind: 'map';
      readonly key: ParquetField;
      readonly value: ParquetField;
    }
  // ParquetGroup
  | { readonly kind: 'group'; readonly fields: readonly ParquetField[] }
  // ParquetGroup: metadata, value and, when it is shredded, typed_value
  | { readonly kind: 'variant'; readonly fields: readonly ParquetField[] };

export type ParquetType =
  | KnownType
  // An annotation that says nothing of the value. The value is one of `type`,
  // which is what the file stores.
  | {
      readonly kind: 'unknown';
      // The name of an annotation that does not fit what the file stores under
      // it, such as DATE on an INT64 or MAP on a group with no value. For an
      // annotation that this package does not know, the id of its field in the
      // union LogicalType of
      // https://github.com/apache/parquet-format/blob/master/src/main/thrift/parquet.thrift
      readonly annotation: string | number;
      readonly type: KnownType;
    };

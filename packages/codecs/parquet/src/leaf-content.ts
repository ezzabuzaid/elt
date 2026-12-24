import type { Annotation } from './annotation.ts';
import type {
  FixedBytes,
  ParquetLeafType,
  PhysicalType,
  Stored,
} from './parquet-type.ts';
import {
  BigintReader,
  BooleanReader,
  BytesReader,
  DecimalReader,
  Float16Reader,
  Int96Reader,
  IntervalReader,
  type LeafReader,
  NullReader,
  NumberReader,
  TextReader,
  Unsigned32Reader,
  Unsigned64Reader,
  UuidReader,
} from './value-readers.ts';

// What a leaf of the schema holds, and what reads a value of it.
export interface LeafContent {
  readonly type: ParquetLeafType;
  readonly reader: LeafReader;
}

const units = { MILLIS: 'millis', MICROS: 'micros', NANOS: 'nanos' } as const;

// A leaf with no annotation.
export function plainLeaf(physical: PhysicalType): LeafContent {
  switch (physical.name) {
    case 'BOOLEAN':
      return {
        type: { kind: 'boolean', physical },
        reader: new BooleanReader(),
      };
    case 'INT32':
      return {
        type: { kind: 'integer', physical, bitWidth: 32, signed: true },
        reader: new NumberReader(),
      };
    case 'INT64':
      return {
        type: { kind: 'integer', physical, bitWidth: 64, signed: true },
        reader: new BigintReader(),
      };
    case 'INT96':
      return { type: { kind: 'int96', physical }, reader: new Int96Reader() };
    case 'FLOAT':
      return {
        type: { kind: 'float', physical, bitWidth: 32 },
        reader: new NumberReader(),
      };
    case 'DOUBLE':
      return {
        type: { kind: 'float', physical, bitWidth: 64 },
        reader: new NumberReader(),
      };
    case 'BYTE_ARRAY':
    case 'FIXED_LEN_BYTE_ARRAY':
      return { type: { kind: 'bytes', physical }, reader: new BytesReader() };
  }
}

// A leaf with an annotation. Undefined for one that the format does not allow
// on the physical type, and for one that this package does not know.
export function annotatedLeaf(
  annotation: Annotation,
  physical: PhysicalType,
): LeafContent | undefined {
  // The one annotation that the format allows on every physical type.
  if (annotation.type === 'NULL')
    return { type: { kind: 'null', physical }, reader: new NullReader() };
  switch (physical.name) {
    case 'INT32':
      return onInt32(annotation, physical);
    case 'INT64':
      return onInt64(annotation, physical);
    case 'BYTE_ARRAY':
      return onByteArray(annotation, physical);
    case 'FIXED_LEN_BYTE_ARRAY':
      return onFixedBytes(annotation, physical);
    case 'BOOLEAN':
    case 'INT96':
    case 'FLOAT':
    case 'DOUBLE':
      return undefined;
  }
}

function onInt32(
  annotation: Annotation,
  physical: Stored<'INT32'>,
): LeafContent | undefined {
  switch (annotation.type) {
    case 'DATE':
      return { type: { kind: 'date', physical }, reader: new NumberReader() };
    case 'DECIMAL':
      return decimal(annotation, physical);
    case 'TIME': {
      const { unit, isAdjustedToUTC } = annotation;
      if (unit !== 'MILLIS') return undefined;
      return {
        type: { kind: 'time', physical, unit: units[unit], isAdjustedToUTC },
        reader: new NumberReader(),
      };
    }
    case 'INTEGER': {
      const { bitWidth, isSigned: signed } = annotation;
      if (bitWidth !== 8 && bitWidth !== 16 && bitWidth !== 32)
        return undefined;
      return {
        type: { kind: 'integer', physical, bitWidth, signed },
        reader: signed ? new NumberReader() : new Unsigned32Reader(),
      };
    }
    default:
      return undefined;
  }
}

function onInt64(
  annotation: Annotation,
  physical: Stored<'INT64'>,
): LeafContent | undefined {
  switch (annotation.type) {
    case 'DECIMAL':
      return decimal(annotation, physical);
    case 'TIME': {
      const { unit, isAdjustedToUTC } = annotation;
      if (unit === 'MILLIS') return undefined;
      return {
        type: { kind: 'time', physical, unit: units[unit], isAdjustedToUTC },
        reader: new BigintReader(),
      };
    }
    case 'TIMESTAMP': {
      const { unit, isAdjustedToUTC } = annotation;
      return {
        type: {
          kind: 'timestamp',
          physical,
          unit: units[unit],
          isAdjustedToUTC,
        },
        reader: new BigintReader(),
      };
    }
    case 'INTEGER': {
      const { bitWidth, isSigned: signed } = annotation;
      if (bitWidth !== 64) return undefined;
      return {
        type: { kind: 'integer', physical, bitWidth, signed },
        reader: signed ? new BigintReader() : new Unsigned64Reader(),
      };
    }
    default:
      return undefined;
  }
}

function onByteArray(
  annotation: Annotation,
  physical: Stored<'BYTE_ARRAY'>,
): LeafContent | undefined {
  switch (annotation.type) {
    case 'STRING':
      return { type: { kind: 'string', physical }, reader: new TextReader() };
    case 'ENUM':
      return { type: { kind: 'enum', physical }, reader: new TextReader() };
    case 'JSON':
      return { type: { kind: 'json', physical }, reader: new TextReader() };
    case 'BSON':
      return { type: { kind: 'bson', physical }, reader: new BytesReader() };
    case 'DECIMAL':
      return decimal(annotation, physical);
    // The format gives the crs and the algorithm of a type that names none.
    case 'GEOMETRY': {
      const { crs = 'OGC:CRS84' } = annotation;
      return {
        type: { kind: 'geometry', physical, crs },
        reader: new BytesReader(),
      };
    }
    case 'GEOGRAPHY': {
      const { crs = 'OGC:CRS84', algorithm = 'SPHERICAL' } = annotation;
      return {
        type: { kind: 'geography', physical, crs, algorithm },
        reader: new BytesReader(),
      };
    }
    default:
      return undefined;
  }
}

function onFixedBytes(
  annotation: Annotation,
  physical: FixedBytes,
): LeafContent | undefined {
  const { name, length } = physical;
  if (annotation.type === 'DECIMAL') return decimal(annotation, physical);
  if (annotation.type === 'UUID' && length === 16)
    return {
      type: { kind: 'uuid', physical: { name, length: 16 } },
      reader: new UuidReader(),
    };
  if (annotation.type === 'FLOAT16' && length === 2)
    return {
      type: { kind: 'float', physical: { name, length: 2 }, bitWidth: 16 },
      reader: new Float16Reader(),
    };
  if (annotation.type === 'INTERVAL' && length === 12)
    return {
      type: { kind: 'interval', physical: { name, length: 12 } },
      reader: new IntervalReader(),
    };
  return undefined;
}

// The format wants a precision of 1 at least, and a scale from 0 to the
// precision.
function decimal(
  { precision, scale }: Extract<Annotation, { type: 'DECIMAL' }>,
  physical: Extract<ParquetLeafType, { kind: 'decimal' }>['physical'],
): LeafContent | undefined {
  if (!(precision >= 1 && scale >= 0 && scale <= precision)) return undefined;
  return {
    type: { kind: 'decimal', physical, precision, scale },
    reader: new DecimalReader(scale),
  };
}

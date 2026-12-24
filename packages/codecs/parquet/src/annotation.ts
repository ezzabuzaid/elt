import type { LogicalType, SchemaElement } from 'hyparquet';

// An annotation that this package does not know, by the id of its field in the
// union LogicalType of the format.
interface NewAnnotation {
  readonly type: 'NEW';
  readonly fieldId: number;
}

export type Annotation = Exclude<LogicalType, { type: 'FILE' }> | NewAnnotation;

// The annotation of an element, in one form: a writer sets the logical type,
// the older converted type, or both.
export function annotationIn(element: SchemaElement): Annotation | undefined {
  const { logical_type: logical } = element;
  if (logical !== undefined && 'type' in logical && logical.type !== 'FILE')
    return logical;
  return convertedIn(element) ?? newIn(logical);
}

// What a type of the kind `unknown` says of its annotation.
export function unknownAnnotation(annotation: Annotation): string | number {
  if (annotation.type === 'NEW') return annotation.fieldId;
  // The format has the name UNKNOWN for what hyparquet calls NULL.
  return annotation.type === 'NULL' ? 'UNKNOWN' : annotation.type;
}

function newIn(logical: LogicalType | undefined): NewAnnotation | undefined {
  if (logical === undefined) return undefined;
  // hyparquet names one field that this package does not know: FILE, the 19th.
  if ('type' in logical) return { type: 'NEW', fieldId: 19 };
  // It gives a field that it does not know itself as { field_<id>: … }.
  const [field] = Object.keys(logical);
  return field === undefined
    ? undefined
    : { type: 'NEW', fieldId: Number(field.slice('field_'.length)) };
}

function convertedIn(element: SchemaElement): Annotation | undefined {
  switch (element.converted_type) {
    case undefined:
      return undefined;
    case 'UTF8':
      return { type: 'STRING' };
    case 'MAP_KEY_VALUE':
      return { type: 'MAP' };
    case 'DECIMAL':
      return {
        type: 'DECIMAL',
        precision: element.precision ?? 0,
        scale: element.scale ?? 0,
      };
    case 'TIME_MILLIS':
      return { type: 'TIME', isAdjustedToUTC: true, unit: 'MILLIS' };
    case 'TIME_MICROS':
      return { type: 'TIME', isAdjustedToUTC: true, unit: 'MICROS' };
    case 'TIMESTAMP_MILLIS':
      return { type: 'TIMESTAMP', isAdjustedToUTC: true, unit: 'MILLIS' };
    case 'TIMESTAMP_MICROS':
      return { type: 'TIMESTAMP', isAdjustedToUTC: true, unit: 'MICROS' };
    case 'INT_8':
      return { type: 'INTEGER', bitWidth: 8, isSigned: true };
    case 'INT_16':
      return { type: 'INTEGER', bitWidth: 16, isSigned: true };
    case 'INT_32':
      return { type: 'INTEGER', bitWidth: 32, isSigned: true };
    case 'INT_64':
      return { type: 'INTEGER', bitWidth: 64, isSigned: true };
    case 'UINT_8':
      return { type: 'INTEGER', bitWidth: 8, isSigned: false };
    case 'UINT_16':
      return { type: 'INTEGER', bitWidth: 16, isSigned: false };
    case 'UINT_32':
      return { type: 'INTEGER', bitWidth: 32, isSigned: false };
    case 'UINT_64':
      return { type: 'INTEGER', bitWidth: 64, isSigned: false };
    case 'MAP':
    case 'LIST':
    case 'ENUM':
    case 'DATE':
    case 'JSON':
    case 'BSON':
    case 'INTERVAL':
      return { type: element.converted_type };
  }
}

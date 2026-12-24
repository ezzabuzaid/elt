import {
  type DeclaredFormat,
  type SchemaColumn,
  type SchemaColumnType,
  type Stream,
  type StructField,
  schemaColumns,
} from '@eltjs/elt';

import { ParquetColumn } from './parquet-column.ts';
import { identifiers } from './parquet-identifiers.ts';
import { BooleanValue } from './values/boolean-value.ts';
import { BytesValue } from './values/bytes-value.ts';
import { DateValue } from './values/date-value.ts';
import { DecimalTextValue } from './values/decimal-text-value.ts';
import { DecimalValue } from './values/decimal-value.ts';
import { GroupValue } from './values/group-value.ts';
import { Int64TextValue } from './values/int64-text-value.ts';
import { IntegerValue } from './values/integer-value.ts';
import { ListValue } from './values/list-value.ts';
import type { ParquetValue } from './values/parquet-value.ts';
import { RealValue } from './values/real-value.ts';
import { TextValue } from './values/text-value.ts';
import { TimeValue } from './values/time-value.ts';
import { TimestampValue } from './values/timestamp-value.ts';

function formattedValue(format: DeclaredFormat): ParquetValue {
  switch (format.name) {
    case 'date-time':
    case 'date-time-local':
      return new TimestampValue(format);
    case 'time-local':
      return new TimeValue(format);
    case 'date':
      return new DateValue();
    case 'int64':
      return new Int64TextValue(format);
    case 'base64':
      return new BytesValue(format);
    case 'decimal': {
      const { precision, scale } = format;
      return precision === undefined || scale === undefined || precision > 38
        ? new DecimalTextValue(format)
        : new DecimalValue(format, precision, scale);
    }
  }
}

function scalarValue(type: SchemaColumnType): ParquetValue {
  switch (type) {
    case 'text':
      return new TextValue();
    case 'integer':
      return new IntegerValue();
    case 'real':
      return new RealValue();
    case 'boolean':
      return new BooleanValue();
    default:
      return formattedValue(type);
  }
}

// The object that each item of a list is, as the column of each field.
function groupValue(fields: readonly StructField[]): GroupValue {
  return new GroupValue(
    namedColumns(
      fields.map(({ name, shape, nullable }) => ({
        field: name,
        shape,
        nullable,
        optional: false,
      })),
    ),
  );
}

function columnValue({ field, shape }: SchemaColumn): ParquetValue {
  if (shape.kind === 'scalar') return scalarValue(shape.type);
  if (shape.kind === 'list' && !shape.itemNullable) {
    const { item } = shape;
    if (item.kind === 'scalar') return new ListValue(scalarValue(item.type));
    if (
      item.kind === 'struct' &&
      item.fields.every((part) => part.shape.kind === 'scalar')
    )
      return new ListValue(groupValue(item.fields));
  }
  throw new TypeError(
    `Parquet stores a list of scalars or of objects of scalars; field ${field} is ${shape.spelling}`,
  );
}

function namedColumns(
  columns: readonly SchemaColumn[],
): readonly ParquetColumn[] {
  return identifiers
    .columns(columns)
    .map(
      ([column, name]) =>
        new ParquetColumn(column.field, name, columnValue(column), column),
    );
}

// The columns that hold the fields of a stream, in the order of its
// properties.
export const parquetColumns = (schema: Stream['jsonSchema']) =>
  namedColumns(schemaColumns(schema, 'Parquet'));

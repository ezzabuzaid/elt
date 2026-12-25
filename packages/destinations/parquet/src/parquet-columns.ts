import {
  type DeclaredFormat,
  type SchemaColumn,
  type SchemaColumnType,
  type Shape,
  type Stream,
  schemaColumns,
} from '@eltjs/elt';

import { readable } from './nesting-limit.ts';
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
import { OpenValue } from './values/open-value.ts';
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

function shapeValue(shape: Shape): ParquetValue {
  switch (shape.kind) {
    case 'scalar':
      return scalarValue(shape.type);
    case 'list':
      return new ListValue(shapeValue(shape.item), shape.itemNullable);
    case 'struct':
      return new GroupValue(
        namedColumns(
          shape.fields.map(({ name, ...part }) => ({
            field: name,
            ...part,
            optional: false,
          })),
        ),
      );
    case 'open':
      return new OpenValue(shape);
  }
}

const namedColumns = (
  columns: readonly SchemaColumn[],
): readonly ParquetColumn[] =>
  identifiers
    .columns(columns)
    .map(
      ([column, name]) =>
        new ParquetColumn(column, name, shapeValue(column.shape)),
    );

// The columns that hold the fields of a stream, in the order of its
// properties.
export function parquetColumns(
  schema: Stream['jsonSchema'],
): readonly ParquetColumn[] {
  const columns = namedColumns(schemaColumns(schema, 'Parquet'));
  for (const column of columns)
    if (!readable(column))
      throw new TypeError(
        `Field ${JSON.stringify(column.field)} nests lists and objects deeper than DuckDB reads`,
      );
  return columns;
}

import { type DeclaredFormat, type Stream, schemaColumns } from '@eltjs/elt';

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

type Schema = Stream['jsonSchema'];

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

// The object that each item of an array field is.
function groupValue(schema: Schema, field: string): ParquetValue {
  const items = schema.properties?.[field]?.items;
  if (items?.type !== 'object')
    throw new TypeError(
      `Parquet holds an object only as an item of an array, not as field ${field}`,
    );
  return new GroupValue(parquetColumns(items));
}

// The columns that hold the fields of a schema, in the order of its
// properties.
export function parquetColumns(schema: Schema): readonly ParquetColumn[] {
  const value = ({
    field,
    type,
  }: ReturnType<typeof schemaColumns>[number]): ParquetValue => {
    switch (type) {
      case 'text':
        return new TextValue();
      case 'integer':
        return new IntegerValue();
      case 'real':
        return new RealValue();
      case 'boolean':
        return new BooleanValue();
      case 'object':
        return groupValue(schema, field);
      default:
        return formattedValue(type);
    }
  };
  return identifiers
    .columns(schemaColumns(schema, 'Parquet'))
    .map(
      ([column, name]) =>
        new ParquetColumn(
          column.field,
          name,
          column.array ? new ListValue(value(column)) : value(column),
          column,
        ),
    );
}

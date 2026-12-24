import {
  Int64Format,
  LocalTimestampFormat,
  type SchemaColumn,
  type Stream,
  schemaColumns,
} from '@eltjs/elt';

import {
  SqlServerColumn,
  type SqlServerColumnType,
} from './sql-server-column.ts';

// The type of a column and whether the column is an array of it.
function columnType({ field, shape }: SchemaColumn): {
  readonly type: SqlServerColumnType;
  readonly array: boolean;
} {
  if (shape.kind === 'scalar') return { type: shape.type, array: false };
  if (shape.kind === 'list' && !shape.itemNullable) {
    const { item } = shape;
    if (item.kind === 'scalar') return { type: item.type, array: true };
    if (
      item.kind === 'struct' &&
      item.fields.every((part) => part.shape.kind === 'scalar')
    )
      return { type: 'object', array: true };
  }
  throw new TypeError(
    `SQL Server stores a list of scalars or of objects of scalars; field ${field} is ${shape.spelling}`,
  );
}

// SQL Server column declarations are independent of a source or connection.
export class SqlServerColumns {
  // Scalars and arrays of scalars, as in elt-postgresql: the string formats
  // get their own types, so readers can do date arithmetic without parsing
  // text, and an array is a JSON array of its items.
  static fromSchema(schema: Stream['jsonSchema']): readonly SqlServerColumn[] {
    return schemaColumns(schema, 'SQL Server').map((column) => {
      const { field, nullable, optional } = column;
      const { type, array } = columnType(column);
      return new SqlServerColumn(field, type, {
        nullable,
        optional,
        primaryKey: false,
        array,
      });
    });
  }

  text(field: string): SqlServerColumn {
    return this.#column(field, 'text');
  }

  integer(field: string): SqlServerColumn {
    return this.#column(field, 'integer');
  }

  // A signed 64-bit integer, which a stream spells as decimal text (format
  // int64), so a value past Number.MAX_SAFE_INTEGER keeps every digit.
  int64(field: string): SqlServerColumn {
    return this.#column(field, new Int64Format());
  }

  real(field: string): SqlServerColumn {
    return this.#column(field, 'real');
  }

  boolean(field: string): SqlServerColumn {
    return this.#column(field, 'boolean');
  }

  date(field: string): SqlServerColumn {
    return this.#column(field, 'date');
  }

  timestamp(field: string): SqlServerColumn {
    return this.#column(field, 'timestamp');
  }

  // A wall-clock date and time with no zone and precision digits of a second
  // (format date-time-local), as SQL Server's datetime2 holds it.
  localTimestamp(field: string, precision: number): SqlServerColumn {
    return this.#column(field, new LocalTimestampFormat(precision));
  }

  blob(field: string): SqlServerColumn {
    return this.#column(field, 'blob');
  }

  #column(field: string, type: SqlServerColumnType): SqlServerColumn {
    return new SqlServerColumn(field, type, {
      nullable: true,
      optional: false,
      primaryKey: false,
    });
  }
}

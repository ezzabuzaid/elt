import type { FieldSchema, Properties } from '@eltjs/elt';
import {
  SQLiteChangedError,
  type SQLiteColumn,
  type SQLiteTable,
  type SQLiteValue,
  type StorageClass,
  storageClass,
} from '@eltjs/sdk-sqlite-database';

const typed = {
  integer: { type: 'string', format: 'int64' },
  real: { type: 'number' },
  text: { type: 'string' },
  blob: { type: 'string', contentEncoding: 'base64' },
} as const;

// The one class a column's field holds, or undefined for a column whose cells
// hold several, which is a variant: its value as text with its class beside
// it. A column with no value yet takes its declared affinity; NUMERIC, which
// holds integers and reals, reads as a number.
function single(column: SQLiteColumn): StorageClass | undefined {
  const [held, ...more] = column.classes;
  if (more.length > 0) return undefined;
  if (held !== undefined) return held;
  return column.affinity === 'numeric' ? 'real' : column.affinity;
}

function field(
  { type, ...format }: (typeof typed)[StorageClass],
  column: SQLiteColumn,
  description: string,
): FieldSchema {
  return {
    ...format,
    type: column.notNull ? type : [type, 'null'],
    description,
  };
}

// A cell as text, which reads back to the same value: a real by its
// shortest round-trip digits, with -0 kept, and a blob as base64.
function text(value: Exclude<SQLiteValue, null>): string {
  if (typeof value === 'string') return value;
  if (typeof value === 'bigint') return String(value);
  if (typeof value === 'number')
    return Object.is(value, -0) ? '-0' : String(value);
  return value.toBase64();
}

// A cell of a typed field. Discovery and the read are two moments, so a cell
// of another class fails the read rather than load as a value it was not:
// the text '12' is not the integer 12.
function typedValue(
  held: StorageClass,
  column: SQLiteColumn,
  value: SQLiteValue,
): unknown {
  if (value === null) return null;
  const found = storageClass(value);
  if (found !== held)
    throw new SQLiteChangedError(
      `The column ${column.name} held ${held} values when it was discovered and now holds a ${found} value`,
    );
  return typeof value === 'number' ? value : text(value);
}

// How one column loads: as a field of its one class, or as a variant whose
// class goes in a sibling field.
type ColumnField =
  | {
      readonly kind: 'typed';
      readonly column: SQLiteColumn;
      readonly held: StorageClass;
    }
  | {
      readonly kind: 'variant';
      readonly column: SQLiteColumn;
      readonly sibling: string;
    };

// A table's record fields: one per column, plus <column>_type beside a
// variant column. A column may already hold that name, so the sibling takes
// the next free name: <column>_type_1, then _2. Names compare without case,
// as SQLite compares them. The rule is the SQL Server source's (its ADR 0003).
export class TableFields {
  readonly table: SQLiteTable;
  readonly #columns: readonly ColumnField[];

  constructor(table: SQLiteTable) {
    this.table = table;
    const taken = new Set(table.columns.map(({ name }) => name.toLowerCase()));
    this.#columns = table.columns.map((column): ColumnField => {
      const held = single(column);
      if (held !== undefined) return { kind: 'typed', column, held };
      const base = `${column.name}_type`;
      let sibling = base;
      for (let next = 1; taken.has(sibling.toLowerCase()); next += 1)
        sibling = `${base}_${next}`;
      taken.add(sibling.toLowerCase());
      return { kind: 'variant', column, sibling };
    });
    Object.freeze(this);
  }

  get properties(): Properties {
    return Object.fromEntries(
      this.#columns.flatMap((entry) =>
        entry.kind === 'typed'
          ? [
              [
                entry.column.name,
                field(
                  typed[entry.held],
                  entry.column,
                  `The column ${entry.column.name}.`,
                ),
              ],
            ]
          : [
              [
                entry.column.name,
                field(
                  typed.text,
                  entry.column,
                  `The column ${entry.column.name}, as text: its cells hold values of several SQLite storage classes, and ${entry.sibling} names the class of each.`,
                ),
              ],
              [
                entry.sibling,
                field(
                  typed.text,
                  entry.column,
                  `The SQLite storage class of ${entry.column.name} in this row: integer, real, text or blob.`,
                ),
              ],
            ],
      ),
    );
  }

  // A row's record: each cell of a typed field as its field holds it, and a
  // variant cell as its text with its class beside it.
  record(row: readonly SQLiteValue[]): Record<string, unknown> {
    return Object.fromEntries(
      this.#columns.flatMap((entry, index) => {
        const value = row[index] ?? null;
        if (entry.kind === 'typed')
          return [
            [entry.column.name, typedValue(entry.held, entry.column, value)],
          ];
        return value === null
          ? [
              [entry.column.name, null],
              [entry.sibling, null],
            ]
          : [
              [entry.column.name, text(value)],
              [entry.sibling, storageClass(value)],
            ];
      }),
    );
  }
}

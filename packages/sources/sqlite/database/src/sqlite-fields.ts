import type { FieldSchema, Properties } from '@eltjs/elt';
import {
  MalformedText,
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

// A cell as text, which reads back to the same value: a real by its
// shortest round-trip digits, with -0 and Infinity kept, and a blob or TEXT
// that is not UTF-8 as base64.
function text(value: Exclude<SQLiteValue, null>): string {
  if (typeof value === 'string') return value;
  if (typeof value === 'bigint') return String(value);
  if (typeof value === 'number')
    return Object.is(value, -0) ? '-0' : String(value);
  if (value instanceof MalformedText) return value.bytes.toBase64();
  return value.toBase64();
}

// What a variant's sibling says of a cell: its storage class, or malformed
// text for TEXT whose bytes are not UTF-8, so a reader knows its value is
// base64 and not the text itself.
function variantType(
  value: Exclude<SQLiteValue, null>,
): StorageClass | 'malformed text' {
  return value instanceof MalformedText
    ? 'malformed text'
    : storageClass(value);
}

// How one column loads: its fields in the stream's schema and its cells in a
// record. A field is nullable unless the column is declared NOT NULL.
abstract class ColumnField {
  protected readonly column: SQLiteColumn;

  constructor(column: SQLiteColumn) {
    this.column = column;
  }

  protected field(
    { type, ...format }: (typeof typed)[StorageClass],
    description: string,
  ): FieldSchema {
    return {
      ...format,
      type: this.column.notNull ? type : [type, 'null'],
      description,
    };
  }

  abstract fields(): [string, FieldSchema][];

  abstract cells(value: SQLiteValue): [string, unknown][];
}

// A column whose cells hold one class, or none yet, which takes its declared
// affinity; NUMERIC, which holds integers and reals, reads as a number.
class TypedColumn extends ColumnField {
  readonly #held: StorageClass;

  constructor(column: SQLiteColumn, held: StorageClass) {
    super(column);
    this.#held = held;
  }

  fields(): [string, FieldSchema][] {
    return [
      [
        this.column.name,
        this.field(typed[this.#held], `The column ${this.column.name}.`),
      ],
    ];
  }

  // Discovery and the read are two moments, so a cell its field cannot hold
  // fails the read rather than load as a value it was not: the text '12' is
  // not the integer 12, and JSON has no number for Infinity.
  cells(value: SQLiteValue): [string, unknown][] {
    if (value === null) return [[this.column.name, null]];
    const found = variantType(value);
    if (found !== this.#held)
      throw new SQLiteChangedError(
        `The column ${this.column.name} held ${this.#held} values when it was discovered and now holds a ${found} value`,
      );
    if (typeof value === 'number' && !Number.isFinite(value))
      throw new SQLiteChangedError(
        `The column ${this.column.name} held finite reals when it was discovered and now holds ${value}`,
      );
    return [
      [this.column.name, typeof value === 'number' ? value : text(value)],
    ];
  }
}

// A column no typed field holds: its cells hold several classes, an infinite
// real or TEXT that is not UTF-8. Its value loads as text, with its class in
// the sibling field.
class VariantColumn extends ColumnField {
  readonly #sibling: string;

  constructor(column: SQLiteColumn, sibling: string) {
    super(column);
    this.#sibling = sibling;
  }

  fields(): [string, FieldSchema][] {
    const { name } = this.column;
    return [
      [
        name,
        this.field(
          typed.text,
          `The column ${name}, as text: its cells hold values of several SQLite storage classes, and ${this.#sibling} names the class of each.`,
        ),
      ],
      [
        this.#sibling,
        this.field(
          typed.text,
          `The SQLite storage class of ${name} in this row: integer, real, text or blob; or malformed text, for TEXT whose bytes are not UTF-8, which ${name} holds as base64.`,
        ),
      ],
    ];
  }

  cells(value: SQLiteValue): [string, unknown][] {
    return value === null
      ? [
          [this.column.name, null],
          [this.#sibling, null],
        ]
      : [
          [this.column.name, text(value)],
          [this.#sibling, variantType(value)],
        ];
  }
}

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
      const [held, ...more] = column.classes;
      if (more.length === 0 && !column.infiniteReals && !column.malformedText)
        return new TypedColumn(
          column,
          held ?? (column.affinity === 'numeric' ? 'real' : column.affinity),
        );
      const base = `${column.name}_type`;
      let sibling = base;
      for (let next = 1; taken.has(sibling.toLowerCase()); next += 1)
        sibling = `${base}_${next}`;
      taken.add(sibling.toLowerCase());
      return new VariantColumn(column, sibling);
    });
    Object.freeze(this);
  }

  get properties(): Properties {
    return Object.fromEntries(
      this.#columns.flatMap((column) => column.fields()),
    );
  }

  record(row: readonly SQLiteValue[]): Record<string, unknown> {
    return Object.fromEntries(
      this.#columns.flatMap((column, index) =>
        column.cells(row[index] ?? null),
      ),
    );
  }
}

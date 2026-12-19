import type { FieldSchema, Properties } from '@eltjs/elt';
import {
  type CellKind,
  MalformedText,
  SQLiteChangedError,
  type SQLiteColumn,
  type SQLiteTable,
  type SQLiteValue,
  cellKind,
} from '@eltjs/sdk-sqlite-database';

// The class of a column's main field: its declared affinity, which never
// changes, so neither does the field's type. NUMERIC holds integers and reals
// alike (SQLite stores 1.0 as 1), and a column with no declared type text.
type Main = 'integer' | 'real' | 'numeric' | 'text' | 'blob';

// The class of a side field, which holds the cells a main field cannot.
type Side = 'integer' | 'real' | 'text' | 'blob' | 'malformed';

const main = {
  integer: { type: 'string', format: 'int64' },
  real: { type: 'number' },
  numeric: { type: 'number' },
  text: { type: 'string' },
  blob: { type: 'string', contentEncoding: 'base64' },
} as const;

const side = {
  integer: { type: 'string', format: 'int64' },
  real: { type: 'string' },
  text: { type: 'string' },
  blob: { type: 'string', contentEncoding: 'base64' },
  malformed: { type: 'string', contentEncoding: 'base64' },
} as const;

// The kinds of cell each main field holds; JSON has no number for Infinity
// or an integer past 2^53, and a string holds no bytes that are not UTF-8.
const fits: Readonly<Record<Main, readonly CellKind[]>> = {
  integer: ['integer', 'large integer'],
  real: ['real'],
  numeric: ['integer', 'real'],
  text: ['text'],
  blob: ['blob'],
};

const sideOf: Readonly<Record<CellKind, Side>> = {
  integer: 'integer',
  'large integer': 'integer',
  real: 'real',
  'infinite real': 'real',
  text: 'text',
  'malformed text': 'malformed',
  blob: 'blob',
};

const sideOrder: readonly Side[] = [
  'integer',
  'real',
  'text',
  'blob',
  'malformed',
];

const sideDescription: Readonly<Record<Side, string>> = {
  integer: 'its integer cells',
  real: 'its real cells, as the exact text that reads back to the same number, Infinity and -0 included',
  text: 'its text cells',
  blob: 'its blob cells, as base64',
  malformed:
    'its TEXT cells whose bytes are not UTF-8, as base64 of those bytes',
};

// A cell of a main field: an integer as int64 text, or as a number in a
// number field, a real as a number, and bytes as base64.
function mainCell(value: Exclude<SQLiteValue, null>, into: Main): unknown {
  if (typeof value === 'bigint')
    return into === 'integer' ? String(value) : Number(value);
  if (typeof value === 'number' || typeof value === 'string') return value;
  if (value instanceof MalformedText) return value.bytes.toBase64();
  return value.toBase64();
}

// A cell of a side field: an integer as int64 text, a real as the shortest
// text that reads back to it, -0 and Infinity kept, and bytes as base64.
function sideCell(value: Exclude<SQLiteValue, null>): unknown {
  if (typeof value === 'bigint') return String(value);
  if (typeof value === 'number')
    return Object.is(value, -0) ? '-0' : String(value);
  if (typeof value === 'string') return value;
  if (value instanceof MalformedText) return value.bytes.toBase64();
  return value.toBase64();
}

// One column's fields: its main field, and a side field for each class of
// cell it holds that the main field cannot, named <column>_<class>.
class ColumnFields {
  readonly name: string;
  readonly #column: SQLiteColumn;
  readonly #main: Main;
  readonly #sides: ReadonlyMap<Side, string>;
  readonly #inKey: boolean;

  constructor(
    column: SQLiteColumn,
    sides: ReadonlyMap<Side, string>,
    inKey: boolean,
  ) {
    this.name = column.name;
    this.#column = column;
    this.#main = mainClass(column);
    this.#sides = sides;
    this.#inKey = inKey;
  }

  // A main field is nullable unless the column is declared NOT NULL and no
  // cell goes to a side field, or it is part of the key, which holds no NULL.
  fields(): [string, FieldSchema][] {
    const { type, ...format } = main[this.#main];
    const nullable =
      !this.#inKey && (!this.#column.notNull || this.#sides.size > 0);
    const others = [...this.#sides.values()];
    return [
      [
        this.name,
        {
          ...format,
          type: nullable ? [type, 'null'] : type,
          description:
            others.length === 0
              ? `The column ${this.name}.`
              : `The column ${this.name}; a cell this field cannot hold is in ${others.join(', ')}.`,
        },
      ],
      ...[...this.#sides].map(([sideClass, field]): [string, FieldSchema] => {
        const { type: sideType, ...sideFormat } = side[sideClass];
        return [
          field,
          {
            ...sideFormat,
            type: [sideType, 'null'],
            description: `The column ${this.name}: ${sideDescription[sideClass]}.`,
          },
        ];
      }),
    ];
  }

  // Discovery and the read are two moments, so a cell that neither the main
  // field nor a side field holds fails the read: the next discovery gives it
  // a side field.
  cells(value: SQLiteValue): [string, unknown][] {
    const cells = new Map<string, unknown>([
      [this.name, null],
      ...[...this.#sides.values()].map((field): [string, null] => [
        field,
        null,
      ]),
    ]);
    if (value === null) return [...cells];
    const kind = cellKind(value);
    if (fits[this.#main].includes(kind)) {
      cells.set(this.name, mainCell(value, this.#main));
      return [...cells];
    }
    const field = this.#sides.get(sideOf[kind]);
    if (field === undefined)
      throw new SQLiteChangedError(
        `The column ${this.name} held no ${kind} cell when it was discovered and now holds one`,
      );
    cells.set(field, sideCell(value));
    return [...cells];
  }
}

function mainClass(column: SQLiteColumn): Main {
  return column.declaredType.trim() === '' ? 'text' : column.affinity;
}

// A table's record fields: each column's main field, then its side fields.
// A column may already hold a side field's name, so the side field takes the
// next free name: <column>_<class>_1, then _2. Names compare without case, as
// SQLite compares them. The rule is the SQL Server source's (its ADR 0003).
export class TableFields {
  readonly table: SQLiteTable;
  readonly #keyed: boolean;
  readonly #columns: readonly ColumnFields[];

  // A declared key keys the stream only when its columns hold no NULL and no
  // cell a side field takes, since a key field holds neither: a rowid table's
  // key may hold NULL, by SQLite's quirk, so such a table loads in full.
  constructor(table: SQLiteTable) {
    this.table = table;
    const taken = new Set(table.columns.map(({ name }) => name.toLowerCase()));
    const sides = new Map(
      table.columns.map((column) => {
        const fitting = fits[mainClass(column)];
        const named = new Map<Side, string>();
        for (const sideClass of sideOrder) {
          if (
            ![...column.kinds].some(
              (kind) => !fitting.includes(kind) && sideOf[kind] === sideClass,
            )
          )
            continue;
          const base = `${column.name}_${sideClass}`;
          let field = base;
          for (let next = 1; taken.has(field.toLowerCase()); next += 1)
            field = `${base}_${next}`;
          taken.add(field.toLowerCase());
          named.set(sideClass, field);
        }
        return [column, named] as const;
      }),
    );
    this.#keyed =
      table.primaryKey.length > 0 &&
      table.columns.every(
        (column) =>
          !table.primaryKey.includes(column.name) ||
          (!column.holdsNull && sides.get(column)?.size === 0),
      );
    this.#columns = table.columns.map(
      (column) =>
        new ColumnFields(
          column,
          sides.get(column) ?? new Map(),
          this.#keyed && table.primaryKey.includes(column.name),
        ),
    );
    Object.freeze(this);
  }

  // The stream's key: the table's declared key, or none.
  get primaryKey(): readonly string[] {
    return this.#keyed ? this.table.primaryKey : [];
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

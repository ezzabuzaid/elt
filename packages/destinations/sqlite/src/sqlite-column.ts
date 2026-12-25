import type { SQLInputValue } from 'node:sqlite';

import { quoteIdentifier } from '@zukhruf/sql/sqlite';

import type {
  DeclaredFormat,
  DocumentParser,
  FileReference,
  NestedShape,
} from '@eltjs/elt';
import { FieldShape, FileRead, isCalendarDate, isTimestamp } from '@eltjs/elt';

// STRICT tables accept only these types, so dates and times are their
// canonical ISO text, which sorts in time order, and exact decimals are text.
const storageTypes = {
  text: 'TEXT',
  integer: 'INTEGER',
  int64: 'INTEGER',
  real: 'REAL',
  decimal: 'TEXT',
  blob: 'BLOB',
  boolean: 'INTEGER',
  date: 'TEXT',
  timestamp: 'TEXT',
  local_timestamp: 'TEXT',
  local_time: 'TEXT',
  // A list or an object, as its canonical JSON text.
  json: 'TEXT',
} as const;

type Kind = keyof typeof storageTypes;

// The kind that stores each string format; base64 text loads as its bytes.
const formatKinds = {
  'date-time': 'timestamp',
  date: 'date',
  'date-time-local': 'local_timestamp',
  'time-local': 'local_time',
  int64: 'int64',
  decimal: 'decimal',
  base64: 'blob',
} as const satisfies Record<DeclaredFormat['name'], Kind>;

// The kinds a column holds without a format or a shape. The other kinds hold
// text that only a format or a shape can check, so a column gets them from it.
type PlainKind =
  'text' | 'integer' | 'real' | 'blob' | 'boolean' | 'date' | 'timestamp';
const plainKinds: ReadonlySet<string> = new Set<PlainKind>([
  'text',
  'integer',
  'real',
  'blob',
  'boolean',
  'date',
  'timestamp',
]);

// What a column holds: a kind of its own, a string format, which decides the
// kind, or the shape of a list or an object.
export type SQLiteColumnType = PlainKind | DeclaredFormat | NestedShape;

// GLOB for a fraction of a second with exactly this many digits.
const fraction = (precision: number) =>
  precision === 0 ? '' : `.${'[0-9]'.repeat(precision)}`;

// Whether the first 19 characters name a real second of the calendar.
const realSecond = (name: string) =>
  `strftime('%Y-%m-%dT%H:%M:%S', substr(${name}, 1, 19)) IS substr(${name}, 1, 19)`;

// A CHECK that keeps a value of the kind in its canonical form.
export function canonical(
  kind: Kind,
  name: string,
  format?: DeclaredFormat,
): string {
  switch (kind) {
    case 'boolean':
      return ` CHECK (${name} IN (0, 1))`;
    case 'date':
      return ` CHECK (date(${name}) IS ${name})`;
    case 'timestamp': {
      const precision = format?.name === 'date-time' ? format.precision : 3;
      return precision === 3
        ? ` CHECK (strftime('%Y-%m-%dT%H:%M:%fZ', ${name}) IS ${name})`
        : ` CHECK (${realSecond(name)} AND substr(${name}, 20) GLOB '${fraction(precision)}Z')`;
    }
    case 'local_timestamp':
      return format?.name === 'date-time-local'
        ? ` CHECK (${realSecond(name)} AND substr(${name}, 20) GLOB '${fraction(format.precision)}')`
        : '';
    case 'local_time':
      return format?.name === 'time-local'
        ? ` CHECK (time(substr(${name}, 1, 8)) IS substr(${name}, 1, 8) AND substr(${name}, 9) GLOB '${fraction(format.precision)}')`
        : '';
    default:
      return '';
  }
}

export class SQLiteColumn {
  // The record field the column holds.
  readonly field: string;
  // What SQLite calls the column, which the table it belongs to decides.
  readonly name: string;
  readonly type: SQLiteColumnType;
  readonly kind: Kind;
  readonly isPrimaryKey: boolean;
  readonly nullable: boolean;
  readonly optional: boolean;
  readonly fileRead?: FileRead;

  constructor(
    field: string,
    type: SQLiteColumnType,
    options: {
      nullable: boolean;
      optional: boolean;
      primaryKey: boolean;
      fileRead?: FileRead;
      name?: string;
    },
  ) {
    if (typeof field !== 'string')
      throw new TypeError('A column holds a field named by a string');
    if (typeof type === 'string' && !plainKinds.has(type))
      throw new TypeError('Unsupported SQLite column type');
    this.type = type;
    if (typeof type === 'string') this.kind = type;
    else if (type instanceof FieldShape) this.kind = 'json';
    else this.kind = formatKinds[type.name];
    if (this.kind === 'json' && options.primaryKey)
      throw new TypeError('A list or an object cannot be a key');
    this.fileRead = options.fileRead;
    if (
      this.fileRead !== undefined &&
      (!(this.fileRead instanceof FileRead) || this.fileRead.name !== field)
    )
      throw new TypeError('Column file read must match its field');
    this.field = field;
    this.name = options.name ?? field;
    this.isPrimaryKey = options.primaryKey;
    this.nullable = !options.primaryKey && options.nullable;
    this.optional = !options.primaryKey && options.optional;
    Object.freeze(this);
  }

  primaryKey(): SQLiteColumn {
    return new SQLiteColumn(this.field, this.type, {
      nullable: false,
      optional: false,
      primaryKey: true,
      fileRead: this.fileRead,
      name: this.name,
    });
  }

  notNull(): SQLiteColumn {
    return new SQLiteColumn(this.field, this.type, {
      nullable: false,
      optional: false,
      primaryKey: this.isPrimaryKey,
      fileRead: this.fileRead,
      name: this.name,
    });
  }

  from(file: FileReference): SQLiteColumn {
    if (this.kind !== 'text')
      throw new TypeError(
        'Files require a TEXT column of parsed text or stored references',
      );
    return new SQLiteColumn(this.field, this.kind, {
      nullable: this.nullable,
      optional: this.optional,
      primaryKey: this.isPrimaryKey,
      fileRead: new FileRead(this.field, file, this.fileRead?.parser),
      name: this.name,
    });
  }

  parse(parser: DocumentParser): SQLiteColumn {
    if (this.kind !== 'text')
      throw new TypeError('Document parsing requires a TEXT column');
    if (this.fileRead === undefined)
      throw new TypeError('Select a source file before selecting a parser');
    return new SQLiteColumn(this.field, this.kind, {
      nullable: this.nullable,
      optional: this.optional,
      primaryKey: this.isPrimaryKey,
      fileRead: new FileRead(this.field, this.fileRead.file, parser),
      name: this.name,
    });
  }

  // This column as the table names it.
  named(name: string): SQLiteColumn {
    return new SQLiteColumn(this.field, this.type, {
      nullable: this.nullable,
      optional: this.optional,
      primaryKey: this.isPrimaryKey,
      fileRead: this.fileRead,
      name,
    });
  }

  get quotedName(): string {
    return quoteIdentifier(this.name);
  }

  get storageType(): string {
    return storageTypes[this.kind];
  }

  // Whether SQLite keeps this column as the rowid of its table: the one
  // PRIMARY KEY of a rowid table, declared INTEGER and not DESC
  // (https://www.sqlite.org/lang_createtable.html#rowid), as definition
  // declares a key stored as INTEGER.
  get isRowidAlias(): boolean {
    return this.isPrimaryKey && this.storageType === 'INTEGER';
  }

  // The column's type as readers see it in the catalog.
  // A list or an object has the spelling of its shape, and a scalar its kind
  // with the precision and scale its format declares, as SQL writes them; a
  // timestamp of milliseconds is the plain kind.
  get dataType(): string {
    const { type } = this;
    if (typeof type === 'string') return type;
    if (type instanceof FieldShape) return type.spelling;
    switch (type.name) {
      case 'date-time':
        return type.precision === 3
          ? this.kind
          : `${this.kind}(${type.precision})`;
      case 'date-time-local':
      case 'time-local':
        return `${this.kind}(${type.precision})`;
      case 'decimal':
        return type.precision === undefined
          ? this.kind
          : `${this.kind}(${[type.precision, type.scale ?? []].join(',')})`;
      default:
        return this.kind;
    }
  }

  // A CHECK that keeps the value of the column canonical, or its JSON a list or
  // an object, as its shape is.
  get #check(): string {
    const { type } = this;
    if (typeof type === 'string') return canonical(type, this.quotedName);
    if (type instanceof FieldShape)
      return ` CHECK (json_valid(${this.quotedName}) AND json_type(${this.quotedName}) = '${type.kind === 'list' ? 'array' : 'object'}')`;
    return canonical(this.kind, this.quotedName, type);
  }

  get definition(): string {
    // A field the stream requires stays nullable in storage: rows loaded
    // before it was added have no value for it. Records are still checked for
    // it when they are written (encode).
    return `${this.quotedName} ${this.storageType}${this.isPrimaryKey ? ' PRIMARY KEY NOT NULL' : ''}${this.#check}`;
  }

  encode(record: unknown): SQLInputValue {
    if (record === null || typeof record !== 'object' || Array.isArray(record))
      throw new TypeError(
        `Record is missing field ${JSON.stringify(this.field)}`,
      );
    if (!Object.hasOwn(record, this.field)) {
      if (this.optional) return null;
      throw new TypeError(
        `Record is missing field ${JSON.stringify(this.field)}`,
      );
    }
    const value: unknown = Reflect.get(record, this.field);
    if (value === null && this.nullable) return null;
    const { type } = this;
    if (type instanceof FieldShape) {
      if (type.accepts(value)) return type.json(value, this.field);
      throw new TypeError(
        `Field ${JSON.stringify(this.field)} requires ${type.spelling}${this.nullable ? ' or null' : ' (not null)'}`,
      );
    }
    if (typeof type !== 'string') {
      if (typeof value === 'string' && type.accepts(value)) {
        if (type.name === 'int64') return BigInt(value);
        if (type.name === 'base64') return Buffer.from(value, 'base64');
        return value;
      }
      throw new TypeError(
        `Field ${JSON.stringify(this.field)} requires a canonical ${type.name} value${this.nullable ? ' or null' : ' (not null)'}`,
      );
    }
    switch (type) {
      case 'text':
        if (typeof value === 'string') return value;
        break;
      case 'boolean':
        if (typeof value === 'boolean') return Number(value);
        break;
      case 'integer':
        if (
          (typeof value === 'bigint' &&
            value >= -(2n ** 63n) &&
            value < 2n ** 63n) ||
          (typeof value === 'number' && Number.isSafeInteger(value))
        )
          return value;
        break;
      case 'date':
        if (isCalendarDate(value)) return value;
        break;
      case 'timestamp':
        if (isTimestamp(value)) return value;
        break;
      case 'real':
        if (typeof value === 'number' && Number.isFinite(value)) return value;
        break;
      case 'blob':
        if (value instanceof Uint8Array) return value;
    }
    throw new TypeError(
      `Field ${JSON.stringify(this.field)} requires ${this.kind}${this.nullable ? ' or null' : ' (not null)'}`,
    );
  }
}

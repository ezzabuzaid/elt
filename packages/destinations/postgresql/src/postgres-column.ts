import { quoteIdentifier } from '@zukhruf/sql/postgres';

import {
  type DeclaredFormat,
  type DocumentParser,
  FieldShape,
  FileRead,
  type FileReference,
  type NestedShape,
  isCalendarDate,
  isTimestamp,
} from '@eltjs/elt';

import { storedText } from './postgres-text.ts';

const storageTypes = {
  text: 'TEXT',
  integer: 'BIGINT',
  int64: 'BIGINT',
  real: 'DOUBLE PRECISION',
  decimal: 'NUMERIC',
  boolean: 'BOOLEAN',
  date: 'DATE',
  timestamp: 'TIMESTAMPTZ',
  local_timestamp: 'TIMESTAMP',
  local_time: 'TIME',
  blob: 'BYTEA',
  // A list, a struct or an open object, whole.
  json: 'JSONB',
} as const;

type Kind = keyof typeof storageTypes;

// information_schema.columns.data_type for each storage type.
const dataTypes = {
  text: 'text',
  integer: 'bigint',
  int64: 'bigint',
  real: 'double precision',
  decimal: 'numeric',
  boolean: 'boolean',
  date: 'date',
  timestamp: 'timestamp with time zone',
  local_timestamp: 'timestamp without time zone',
  local_time: 'time without time zone',
  blob: 'bytea',
  json: 'jsonb',
} as const satisfies Record<Kind, string>;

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

// The kinds a column holds without a format. The other kinds hold text that
// only a format can check, so a column gets them from its format.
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
// kind, or the shape of a nested value, which is one jsonb value.
export type PostgresColumnType = PlainKind | DeclaredFormat | NestedShape;

// Postgres keeps time to the microsecond.
const finestPrecision = 6;

// A value the batch insert can carry through JSON and cast back to the column
// type. A nested value is its JSON text.
export type EncodedValue = string | number | boolean | null;

// ISO years count astronomically, so year 0000 is 1 BC, which Postgres spells
// as year 0001 with a BC suffix; every other year reads the same in both.
function postgresYear(value: string): string {
  return value.startsWith('0000-') ? `0001${value.slice(4)} BC` : value;
}

export class PostgresColumn {
  // The record field the column holds.
  readonly field: string;
  // What Postgres calls the column, which the table it belongs to decides.
  readonly name: string;
  readonly type: PostgresColumnType;
  readonly kind: Kind;
  readonly isPrimaryKey: boolean;
  readonly nullable: boolean;
  readonly optional: boolean;
  readonly fileRead?: FileRead;

  constructor(
    field: string,
    type: PostgresColumnType,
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
      throw new TypeError('Unsupported Postgres column type');
    this.type = type;
    if (typeof type === 'string') this.kind = type;
    else if (type instanceof FieldShape) this.kind = 'json';
    else this.kind = formatKinds[type.name];
    if (this.kind === 'json' && options.primaryKey)
      throw new TypeError('A nested column cannot be a key');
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

  primaryKey(): PostgresColumn {
    return new PostgresColumn(this.field, this.type, {
      nullable: false,
      optional: false,
      primaryKey: true,
      fileRead: this.fileRead,
      name: this.name,
    });
  }

  notNull(): PostgresColumn {
    return new PostgresColumn(this.field, this.type, {
      nullable: false,
      optional: false,
      primaryKey: this.isPrimaryKey,
      fileRead: this.fileRead,
      name: this.name,
    });
  }

  from(file: FileReference): PostgresColumn {
    if (this.kind !== 'text')
      throw new TypeError(
        'Files require a TEXT column of parsed text or stored references',
      );
    return new PostgresColumn(this.field, this.kind, {
      nullable: this.nullable,
      optional: this.optional,
      primaryKey: this.isPrimaryKey,
      fileRead: new FileRead(this.field, file, this.fileRead?.parser),
      name: this.name,
    });
  }

  parse(parser: DocumentParser): PostgresColumn {
    if (this.kind !== 'text')
      throw new TypeError('Document parsing requires a TEXT column');
    if (this.fileRead === undefined)
      throw new TypeError('Select a source file before selecting a parser');
    return new PostgresColumn(this.field, this.kind, {
      nullable: this.nullable,
      optional: this.optional,
      primaryKey: this.isPrimaryKey,
      fileRead: new FileRead(this.field, this.fileRead.file, parser),
      name: this.name,
    });
  }

  // This column as the table names it.
  named(name: string): PostgresColumn {
    return new PostgresColumn(this.field, this.type, {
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

  get #format(): DeclaredFormat | null {
    const { type } = this;
    return typeof type !== 'string' && 'name' in type ? type : null;
  }

  // A time finer than microseconds keeps its exact text, which sorts in time
  // order under the "C" collation, since its values share one width.
  get #exactText(): boolean {
    const format = this.#format;
    return (
      (format?.name === 'date-time' ||
        format?.name === 'date-time-local' ||
        format?.name === 'time-local') &&
      format.precision > finestPrecision
    );
  }

  // The type of the column, with the precision and scale a decimal declares.
  get storageType(): string {
    const format = this.#format;
    if (this.#exactText) return 'TEXT';
    if (format?.name === 'decimal' && format.precision !== undefined)
      return `NUMERIC(${[format.precision, format.scale ?? []].join(', ')})`;
    return storageTypes[this.kind];
  }

  get dataType(): string {
    return this.#exactText ? 'text' : dataTypes[this.kind];
  }

  // This column's value read back from element index of a JSON batch row. A
  // JSON null is NULL.
  valueFrom(row: string, index: number): string {
    return `(${row}->>${index})::${this.storageType}`;
  }

  // A field the stream requires stays nullable in storage: rows loaded before
  // it was added have no value for it. Records are still checked for it when
  // they are written (encode).
  get definition(): string {
    return `${this.quotedName} ${this.storageType}${this.isPrimaryKey ? ' PRIMARY KEY' : ''}`;
  }

  encode(record: unknown): EncodedValue {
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
    const encoded = this.#encoded(value);
    if (encoded !== undefined) return encoded;
    const expected =
      this.type instanceof FieldShape ? this.type.spelling : this.kind;
    throw new TypeError(
      `Field ${JSON.stringify(this.field)} requires ${expected}${this.nullable ? ' or null' : ' (not null)'}`,
    );
  }

  // A value in its batch encoding, or undefined when the type rejects it.
  #encoded(value: unknown): string | number | boolean | undefined {
    const { type } = this;
    if (typeof type !== 'string') {
      if (type instanceof FieldShape)
        return type.accepts(value)
          ? type.json(value, this.field, storedText)
          : undefined;
      if (typeof value !== 'string' || !type.accepts(value)) return undefined;
      switch (type.name) {
        case 'base64':
          return `\\x${Buffer.from(value, 'base64').toHex()}`;
        case 'date':
        case 'date-time':
        case 'date-time-local':
          return this.#exactText ? value : postgresYear(value);
        default:
          return value;
      }
    }
    switch (type) {
      case 'text':
        if (typeof value === 'string') return storedText(value);
        break;
      case 'boolean':
        if (typeof value === 'boolean') return value;
        break;
      case 'integer':
        if (
          typeof value === 'bigint' &&
          value >= -(2n ** 63n) &&
          value < 2n ** 63n
        )
          return String(value);
        if (typeof value === 'number' && Number.isSafeInteger(value))
          return value;
        break;
      case 'real':
        if (typeof value === 'number' && Number.isFinite(value)) return value;
        break;
      case 'date':
        if (isCalendarDate(value)) return postgresYear(value);
        break;
      case 'timestamp':
        if (isTimestamp(value)) return postgresYear(value);
        break;
      case 'blob':
        if (value instanceof Uint8Array) return `\\x${value.toHex()}`;
        break;
    }
    return undefined;
  }
}

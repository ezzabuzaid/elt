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

import { quote } from './sql-server-identifiers.ts';

// The type of each kind, as SQL Server spells it in sys.columns.
const storageTypes = {
  text: 'nvarchar(max)',
  integer: 'bigint',
  int64: 'bigint',
  real: 'float',
  decimal: 'nvarchar(max)',
  boolean: 'bit',
  date: 'date',
  timestamp: 'datetimeoffset(7)',
  local_timestamp: 'datetime2(7)',
  local_time: 'time(7)',
  blob: 'varbinary(max)',
  // The JSON text of a list, a struct or an open object: the json type stores
  // 2.5e-20 as 0 and refuses 1e37 (probes of 2026-12-24, #10127).
  json: 'nvarchar(max)',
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
// kind, or the shape of a list, a struct or an open object.
export type SqlServerColumnType = PlainKind | DeclaredFormat | NestedShape;

// SQL Server keeps time to 100 nanoseconds, and a decimal to 38 digits.
const finestPrecision = 7;
const mostDigits = 38;

// OPENJSON, JSON_VALUE and JSON_QUERY read 128 levels of lists and objects and
// fail past them with error 13606, though ISJSON takes some values of 129
// (probe of 2026-12-24 on SQL Server 2025 CU11).
const mostLevels = 128;

// A value that the JSON batch carries, which OPENJSON casts to the column.
export type EncodedValue = string | number | boolean | null;

function kindOf(type: SqlServerColumnType): Kind {
  if (typeof type === 'string') return type;
  return type instanceof FieldShape ? 'json' : formatKinds[type.name];
}

export class SqlServerColumn {
  // The record field the column holds.
  readonly field: string;
  // What SQL Server calls the column, which the table it belongs to decides.
  readonly name: string;
  readonly type: SqlServerColumnType;
  readonly kind: Kind;
  readonly isPrimaryKey: boolean;
  readonly nullable: boolean;
  readonly optional: boolean;
  readonly fileRead?: FileRead;

  constructor(
    field: string,
    type: SqlServerColumnType,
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
      throw new TypeError('Unsupported SQL Server column type');
    this.type = type;
    if (type instanceof FieldShape) {
      if (options.primaryKey)
        throw new TypeError(
          `Field ${field} is ${type.spelling}, which cannot be a key`,
        );
      if (type.declaredLevels > mostLevels)
        throw new TypeError(
          `Field ${JSON.stringify(field)} nests ${type.declaredLevels} levels, and SQL Server reads JSON of at most ${mostLevels}`,
        );
    }
    this.fileRead = options.fileRead;
    if (
      this.fileRead !== undefined &&
      (!(this.fileRead instanceof FileRead) || this.fileRead.name !== field)
    )
      throw new TypeError('Column file read must match its field');
    this.field = field;
    this.name = options.name ?? field;
    this.kind = kindOf(type);
    this.isPrimaryKey = options.primaryKey;
    this.nullable = !options.primaryKey && options.nullable;
    this.optional = !options.primaryKey && options.optional;
    Object.freeze(this);
  }

  primaryKey(): SqlServerColumn {
    return new SqlServerColumn(this.field, this.type, {
      nullable: false,
      optional: false,
      primaryKey: true,
      fileRead: this.fileRead,
      name: this.name,
    });
  }

  notNull(): SqlServerColumn {
    return new SqlServerColumn(this.field, this.type, {
      nullable: false,
      optional: false,
      primaryKey: this.isPrimaryKey,
      fileRead: this.fileRead,
      name: this.name,
    });
  }

  from(file: FileReference): SqlServerColumn {
    if (this.kind !== 'text')
      throw new TypeError(
        'Files require a TEXT column of parsed text or stored references',
      );
    return new SqlServerColumn(this.field, this.kind, {
      nullable: this.nullable,
      optional: this.optional,
      primaryKey: this.isPrimaryKey,
      fileRead: new FileRead(this.field, file, this.fileRead?.parser),
      name: this.name,
    });
  }

  parse(parser: DocumentParser): SqlServerColumn {
    if (this.kind !== 'text')
      throw new TypeError('Document parsing requires a TEXT column');
    if (this.fileRead === undefined)
      throw new TypeError('Select a source file before selecting a parser');
    return new SqlServerColumn(this.field, this.kind, {
      nullable: this.nullable,
      optional: this.optional,
      primaryKey: this.isPrimaryKey,
      fileRead: new FileRead(this.field, this.fileRead.file, parser),
      name: this.name,
    });
  }

  // This column as the table names it.
  named(name: string): SqlServerColumn {
    return new SqlServerColumn(this.field, this.type, {
      nullable: this.nullable,
      optional: this.optional,
      primaryKey: this.isPrimaryKey,
      fileRead: this.fileRead,
      name,
    });
  }

  get quotedName(): string {
    return quote(this.name);
  }

  // A time finer than 100 nanoseconds keeps its exact text, which sorts in
  // time order, since its values share one width.
  get #exactText(): boolean {
    const { type } = this;
    return (
      typeof type !== 'string' &&
      !(type instanceof FieldShape) &&
      (type.name === 'date-time' ||
        type.name === 'date-time-local' ||
        type.name === 'time-local') &&
      type.precision > finestPrecision
    );
  }

  // The type of the column, with the precision and scale that its format
  // declares, as sys.columns spells it.
  get storageType(): string {
    if (this.#exactText) return 'nvarchar(max)';
    const { type } = this;
    if (typeof type === 'string' || type instanceof FieldShape)
      return storageTypes[this.kind];
    switch (type.name) {
      case 'decimal':
        return type.precision !== undefined && type.precision <= mostDigits
          ? `decimal(${type.precision},${type.scale ?? 0})`
          : storageTypes.decimal;
      case 'date-time':
        return `datetimeoffset(${type.precision})`;
      case 'date-time-local':
        return `datetime2(${type.precision})`;
      case 'time-local':
        return `time(${type.precision})`;
      default:
        return storageTypes[this.kind];
    }
  }

  // The type that OPENJSON reads the value as from the JSON batch: the bytes
  // of a blob travel as base64 text, which BASE64_DECODE takes only as
  // varchar (ADR 0011).
  get batchType(): string {
    if (this.kind === 'blob') return 'varchar(max)';
    return this.storageType;
  }

  // The value that the batch carries in its column alias, as the column
  // stores it.
  stored(alias: string): string {
    if (this.kind === 'blob') return `BASE64_DECODE(${alias})`;
    return alias;
  }

  // A field the stream requires stays nullable in storage: rows loaded before
  // it was added have no value for it. Records are still checked for it when
  // they are written (encode).
  get definition(): string {
    const { type } = this;
    const check =
      type instanceof FieldShape
        ? ` CHECK (ISJSON(${this.quotedName}, ${type.kind === 'list' ? 'ARRAY' : 'OBJECT'}) = 1)`
        : '';
    return `${this.quotedName} ${this.storageType} ${this.isPrimaryKey ? 'NOT NULL' : 'NULL'}${check}`;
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
    const { type } = this;
    const encoded =
      type instanceof FieldShape
        ? this.#nested(type, value)
        : this.#scalar(type, value);
    if (encoded !== undefined) return encoded;
    throw new TypeError(
      `Field ${JSON.stringify(this.field)} requires ${type instanceof FieldShape ? type.spelling : this.kind}${this.nullable ? ' or null' : ' (not null)'}`,
    );
  }

  // The JSON text of a nested value, or undefined when the shape rejects it.
  #nested(shape: NestedShape, value: unknown): string | undefined {
    if (shape.accepts(value, mostLevels)) return shape.json(value, this.field);
    if (shape.accepts(value))
      throw new TypeError(
        `Field ${JSON.stringify(this.field)} nests deeper than the ${mostLevels} levels of JSON that SQL Server reads`,
      );
    return undefined;
  }

  // One scalar in its batch encoding, or undefined when the type rejects it.
  #scalar(
    type: PlainKind | DeclaredFormat,
    value: unknown,
  ): string | number | boolean | undefined {
    if (typeof type !== 'string') {
      if (typeof value !== 'string' || !type.accepts(value)) return undefined;
      return type.name === 'base64'
        ? Buffer.from(value, 'base64').toBase64()
        : value;
    }
    switch (type) {
      case 'text':
        if (typeof value === 'string') return value;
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
        if (isCalendarDate(value)) return value;
        break;
      case 'timestamp':
        if (isTimestamp(value)) return value;
        break;
      case 'blob':
        if (value instanceof Uint8Array) return value.toBase64();
    }
    return undefined;
  }
}

import { isUtf8 } from 'node:buffer';

import { quoteIdentifier } from '@zukhruf/sql/sqlite';
import { Snapshot } from '@zukhruf/sqlite-snapshot';

import { SQLiteChangedError } from './sqlite-changed-error.ts';
import type {
  RowLocator,
  SQLiteColumn,
  SQLiteTable,
  StorageClass,
} from './sqlite-table.ts';

// TEXT whose bytes are not UTF-8, which SQLite keeps as the app wrote them.
// No string holds them, so the bytes are the value.
export class MalformedText {
  readonly bytes: Uint8Array;

  constructor(bytes: Uint8Array) {
    this.bytes = bytes;
    Object.freeze(this);
  }
}

// A cell as SQLite holds it: an integer as a bigint, so one past 2^53 keeps
// every digit, and TEXT that is not UTF-8 as its bytes.
export type SQLiteValue =
  null | bigint | number | string | Uint8Array | MalformedText;

// The class SQLite stores a value as, which typeof() names.
export function storageClass(value: Exclude<SQLiteValue, null>): StorageClass {
  if (typeof value === 'bigint') return 'integer';
  if (typeof value === 'number') return 'real';
  if (typeof value === 'string' || value instanceof MalformedText)
    return 'text';
  return 'blob';
}

// A cell as node:sqlite returns it, before any TEXT is read again as bytes.
function value(cell: unknown): Exclude<SQLiteValue, MalformedText> {
  if (
    cell === null ||
    typeof cell === 'bigint' ||
    typeof cell === 'number' ||
    typeof cell === 'string' ||
    cell instanceof Uint8Array
  )
    return cell;
  throw new TypeError(`SQLite returned a ${typeof cell} cell`);
}

function affinity(declaredType: string): SQLiteColumn['affinity'] {
  const type = declaredType.toUpperCase();
  if (type.includes('INT')) return 'integer';
  if (/CHAR|CLOB|TEXT/.test(type)) return 'text';
  if (type === '' || type.includes('BLOB')) return 'blob';
  if (/REAL|FLOA|DOUB/.test(type)) return 'real';
  return 'numeric';
}

function namedClass(name: string): StorageClass {
  if (
    name === 'integer' ||
    name === 'real' ||
    name === 'text' ||
    name === 'blob'
  )
    return name;
  throw new TypeError(`SQLite named the storage class ${name}`);
}

// A rowid table answers to rowid, _rowid_ and oid unless a column takes the
// name; a table WITHOUT ROWID, or one whose columns take all three, is found
// by its primary key.
function locator(
  withoutRowid: boolean,
  columns: readonly { readonly name: string; readonly primaryKey: number }[],
): RowLocator {
  const taken = new Set(columns.map(({ name }) => name.toLowerCase()));
  const alias = ['rowid', '_rowid_', 'oid'].find((name) => !taken.has(name));
  if (!withoutRowid && alias !== undefined) return { kind: 'rowid', alias };
  const key = columns
    .filter(({ primaryKey }) => primaryKey > 0)
    .toSorted((a, b) => a.primaryKey - b.primaryKey)
    .map(({ name }) => name);
  return key.length > 0
    ? { kind: 'primary key', columns: key }
    : { kind: 'none' };
}

// One read of a SQLite database file, read-only and pinned to one moment, so
// its tables agree: the discovery of its tables and the reads of their rows.
// Hold it only while reading: an open read stops the file's writer
// checkpointing its WAL.
export class SQLiteRead implements Disposable, AsyncDisposable {
  readonly #snapshot: Snapshot;

  constructor(path: string) {
    this.#snapshot = new Snapshot(path);
  }

  // The user tables, with what each column holds now: a column that is not
  // STRICT holds any class, so only a scan of its cells tells, and only a read
  // of its TEXT finds bytes that are not UTF-8. pragma table_list types the
  // shadow tables of a virtual table as 'shadow', so only SQLite's own
  // sqlite_ tables need a name test. The scan reads every cell, so the signal
  // is checked between tables.
  tables({ signal }: { readonly signal: AbortSignal }): readonly SQLiteTable[] {
    return this.#snapshot
      .all(
        "SELECT name, wr FROM pragma_table_list WHERE schema = 'main' AND type = 'table' AND name NOT LIKE 'sqlite\\_%' ESCAPE '\\' ORDER BY name",
      )
      .map(({ name, wr }) => {
        signal.throwIfAborted();
        const table = String(name);
        const declared = this.#snapshot
          .all(
            'SELECT name, type, "notnull", pk FROM pragma_table_xinfo(?) WHERE hidden <> 1 ORDER BY cid',
            table,
          )
          .map((column) => ({
            name: String(column.name),
            affinity: affinity(String(column.type)),
            notNull: column.notnull === 1,
            primaryKey: Number(column.pk),
          }));
        const [held = {}] = this.#snapshot.all(
          `SELECT ${declared
            .map(({ name: column }, index) => {
              const quoted = quoteIdentifier(column);
              return `group_concat(DISTINCT typeof(${quoted})) AS "${index}", max(typeof(${quoted}) = 'real' AND ${quoted} IN (9e999, -9e999)) AS "infinite ${index}"`;
            })
            .join(', ')} FROM ${quoteIdentifier(table)}`,
        );
        const scanned = {
          name: table,
          locator: locator(wr === 1, declared),
          columns: declared.map(
            ({ primaryKey: _, ...column }, index): SQLiteColumn => ({
              ...column,
              classes: new Set(
                String(held[index] ?? '')
                  .split(',')
                  .filter((name) => name !== '' && name !== 'null')
                  .map(namedClass),
              ),
              infiniteReals: held[`infinite ${index}`] === 1,
              malformedText: false,
            }),
          ),
        };
        const text = scanned.columns.filter(({ classes }) =>
          classes.has('text'),
        );
        const malformed = new Set<string>();
        for (const row of this.rows({ ...scanned, columns: text }))
          row.forEach((cell, index) => {
            const column = text[index];
            if (cell instanceof MalformedText && column !== undefined)
              malformed.add(column.name);
          });
        return {
          ...scanned,
          columns: scanned.columns.map((column) => ({
            ...column,
            malformedText: malformed.has(column.name),
          })),
        };
      });
  }

  // The rows of table, each cell in the order of its columns. node:sqlite
  // reads TEXT as UTF-8 and puts U+FFFD where the bytes are not UTF-8, so only
  // a string that holds U+FFFD can hide bytes: that cell is read again as
  // bytes, by the row's locator, in the same snapshot. A table or a column
  // that its discovery saw and the file no longer holds is a change since
  // discovery, which SQLite reports by those words.
  *rows(table: SQLiteTable): Generator<readonly SQLiteValue[]> {
    const { locator } = table;
    const key =
      locator.kind === 'rowid'
        ? [locator.alias]
        : locator.kind === 'primary key'
          ? locator.columns
          : [];
    const columns = table.columns.map(({ name }) => quoteIdentifier(name));
    let statement;
    try {
      statement = this.#snapshot.prepare(
        `SELECT ${[...columns, ...key.map(quoteIdentifier)]
          .map((name, index) => `${name} AS "${index}"`)
          .join(', ')} FROM ${quoteIdentifier(table.name)}`,
        { readBigInts: true },
      );
    } catch (error) {
      if (
        Error.isError(error) &&
        /^no such (table|column): /.test(error.message)
      )
        throw new SQLiteChangedError(
          `The table ${table.name} changed since its discovery: ${error.message}`,
          { cause: error },
        );
      throw error;
    }
    const where = key
      .map((name) => `${quoteIdentifier(name)} IS ?`)
      .join(' AND ');
    for (const row of statement.iterate())
      yield columns.map((column, index) => {
        const cell = value(row[index]);
        if (typeof cell !== 'string' || !cell.includes('\uFFFD')) return cell;
        if (locator.kind === 'none')
          throw new TypeError(
            `The table ${table.name} has columns named rowid, _rowid_ and oid and no primary key, so its TEXT cell that holds U+FFFD cannot be read again as bytes`,
          );
        const [bytes] = Object.values(
          this.#snapshot
            .prepare(
              `SELECT CAST(${column} AS BLOB) FROM ${quoteIdentifier(table.name)} WHERE ${where}`,
            )
            .get(...key.map((_, at) => value(row[columns.length + at]))) ?? {},
        );
        return bytes instanceof Uint8Array && !isUtf8(bytes)
          ? new MalformedText(bytes)
          : cell;
      });
  }

  [Symbol.dispose](): void {
    this.#snapshot[Symbol.dispose]();
  }

  async [Symbol.asyncDispose](): Promise<void> {
    this[Symbol.dispose]();
  }
}

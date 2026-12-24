import { isUtf8 } from 'node:buffer';

import { quoteIdentifier } from '@zukhruf/sql/sqlite';
import { Snapshot, UnavailableError } from '@zukhruf/sqlite-snapshot';

import { SQLiteChangedError } from './sqlite-changed-error.ts';
import { SQLiteHotJournalError } from './sqlite-hot-journal-error.ts';
import type {
  CellKind,
  RowLocator,
  SQLiteColumn,
  SQLiteRelation,
} from './sqlite-table.ts';
import { SQLiteUnavailableError } from './sqlite-unavailable-error.ts';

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

const safe = (value: bigint) =>
  value <= BigInt(Number.MAX_SAFE_INTEGER) &&
  value >= BigInt(Number.MIN_SAFE_INTEGER);

// What a cell is, by the value a read gives for it.
export function cellKind(value: Exclude<SQLiteValue, null>): CellKind {
  if (typeof value === 'bigint')
    return safe(value) ? 'integer' : 'large integer';
  if (typeof value === 'number')
    return Number.isFinite(value) ? 'real' : 'infinite real';
  if (typeof value === 'string') return 'text';
  if (value instanceof MalformedText) return 'malformed text';
  return 'blob';
}

// The extended result code of an error of node:sqlite, else undefined. A
// primary code is the low byte of its extended codes
// (https://www.sqlite.org/rescode.html).
const resultCode = (error: unknown) =>
  Error.isError(error) &&
  'errcode' in error &&
  typeof error.errcode === 'number'
    ? error.errcode
    : undefined;
const SQLITE_ERROR = 1;
const SQLITE_BUSY = 5;
const SQLITE_NOTADB = 26;
const SQLITE_READONLY_ROLLBACK = 776;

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

// A rowid table answers to rowid, _rowid_ and oid unless a column takes the
// name; a table WITHOUT ROWID, or one whose columns take all three, is found
// by its primary key.
function locator(
  withoutRowid: boolean,
  columns: readonly { readonly name: string }[],
  primaryKey: readonly string[],
): RowLocator {
  const taken = new Set(columns.map(({ name }) => name.toLowerCase()));
  const alias = ['rowid', '_rowid_', 'oid'].find((name) => !taken.has(name));
  if (!withoutRowid && alias !== undefined) return { kind: 'rowid', alias };
  return primaryKey.length > 0
    ? { kind: 'primary key', columns: primaryKey }
    : { kind: 'none' };
}

// One read of a SQLite database file, read-only and pinned to one moment, so
// its tables agree: the discovery of its tables and the reads of their rows.
// Hold it only while reading: an open read stops the file's writer
// checkpointing its WAL.
export class SQLiteRead implements Disposable, AsyncDisposable {
  readonly #snapshot: Snapshot;

  constructor(snapshot: Snapshot) {
    this.#snapshot = snapshot;
  }

  // The user tables, views and virtual tables, with what each column holds
  // now: a column that is not STRICT holds any class, so only a scan of its
  // cells tells, and only a read of its TEXT finds bytes that are not UTF-8.
  // pragma table_list types the shadow tables of a virtual table as 'shadow',
  // so only SQLite's own sqlite_ tables need a name test. The scan reads every
  // cell, so the signal is checked between relations.
  //
  // A view, a virtual table and a generated column are SQL that the file
  // keeps and the read runs. One that names a table, a column, a module or a
  // function the read lacks, or that fails as it runs, fails with
  // SQLITE_ERROR; that relation is left out, so the others still read.
  relations({
    signal,
  }: {
    readonly signal: AbortSignal;
  }): readonly SQLiteRelation[] {
    return this.#snapshot
      .all(
        "SELECT name, type, wr FROM pragma_table_list WHERE schema = 'main' AND type IN ('table', 'view', 'virtual') AND name NOT LIKE 'sqlite\\_%' ESCAPE '\\' ORDER BY name",
      )
      .flatMap(({ name, type, wr }) => {
        signal.throwIfAborted();
        try {
          return [this.#relation(String(name), String(type), wr === 1)];
        } catch (error) {
          if (resultCode(error) === SQLITE_ERROR) return [];
          throw error;
        }
      });
  }

  #relation(name: string, type: string, withoutRowid: boolean): SQLiteRelation {
    const declared = this.#snapshot
      .all(
        'SELECT name, type, "notnull", pk FROM pragma_table_xinfo(?) WHERE hidden <> 1 ORDER BY cid',
        name,
      )
      .map((column) => ({
        name: String(column.name),
        declaredType: String(column.type),
        affinity: affinity(String(column.type)),
        notNull: column.notnull === 1,
        primaryKey: Number(column.pk),
      }));
    const [held = {}] = this.#snapshot.all(
      `SELECT ${declared
        .map(({ name: column }, index) => {
          const q = quoteIdentifier(column);
          const range = `${q} BETWEEN ${Number.MIN_SAFE_INTEGER} AND ${Number.MAX_SAFE_INTEGER}`;
          return [
            `max(typeof(${q}) = 'integer' AND ${range}) AS "integer ${index}"`,
            `max(typeof(${q}) = 'integer' AND NOT ${range}) AS "large integer ${index}"`,
            `max(typeof(${q}) = 'real' AND ${q} NOT IN (9e999, -9e999)) AS "real ${index}"`,
            `max(typeof(${q}) = 'real' AND ${q} IN (9e999, -9e999)) AS "infinite real ${index}"`,
            `count(CASE WHEN typeof(${q}) = 'text' THEN 1 END) AS "text ${index}"`,
            `max(typeof(${q}) = 'blob') AS "blob ${index}"`,
            `max(${q} IS NULL) AS "null ${index}"`,
          ].join(', ');
        })
        .join(', ')} FROM ${quoteIdentifier(name)}`,
    );
    const textCells = (index: number) => Number(held[`text ${index}`] ?? 0);
    const columns = declared.map(
      ({ primaryKey: _, ...column }, index): SQLiteColumn => ({
        ...column,
        holdsNull: held[`null ${index}`] === 1,
        kinds: new Set(
          (
            [
              'integer',
              'large integer',
              'real',
              'infinite real',
              'blob',
            ] as const
          ).filter((kind) => held[`${kind} ${index}`] === 1),
        ),
      }),
    );
    const primaryKey = declared
      .filter((column) => column.primaryKey > 0)
      .toSorted((a, b) => a.primaryKey - b.primaryKey)
      .map((column) => column.name);
    const scanned: SQLiteRelation =
      type === 'table'
        ? {
            kind: 'table',
            name,
            primaryKey,
            locator: locator(withoutRowid, declared, primaryKey),
            columns,
          }
        : { kind: type === 'view' ? 'view' : 'virtual table', name, columns };
    // Only a read of its TEXT tells whether a cell's bytes are UTF-8.
    const text = columns.filter((_, index) => textCells(index) > 0);
    const malformed = new Map<string, number>();
    if (text.length > 0)
      for (const row of this.rows({ ...scanned, columns: text }))
        row.forEach((cell, index) => {
          const column = text[index];
          if (cell instanceof MalformedText && column !== undefined)
            malformed.set(column.name, (malformed.get(column.name) ?? 0) + 1);
        });
    return {
      ...scanned,
      columns: columns.map((column, index) => {
        const bad = malformed.get(column.name) ?? 0;
        return {
          ...column,
          kinds: new Set([
            ...column.kinds,
            ...(textCells(index) > bad ? (['text'] as const) : []),
            ...(bad > 0 ? (['malformed text'] as const) : []),
          ]),
        };
      }),
    };
  }

  // The rows of relation, each cell in the order of its columns. node:sqlite
  // reads TEXT as UTF-8 and puts U+FFFD where the bytes are not UTF-8, so only
  // a string that holds U+FFFD can hide bytes. A table's cell is read again
  // as bytes, by the row's locator, in the same snapshot. A view or a virtual
  // table cannot find a row again, so each of its rows brings each TEXT
  // cell's bytes beside it. A relation or a column that its discovery saw and
  // the file no longer holds is a change since discovery, which SQLite
  // reports by those words.
  *rows(relation: SQLiteRelation): Generator<readonly SQLiteValue[]> {
    const columns = relation.columns.map(({ name }) => quoteIdentifier(name));
    const key =
      relation.kind !== 'table'
        ? []
        : relation.locator.kind === 'rowid'
          ? [relation.locator.alias]
          : relation.locator.kind === 'primary key'
            ? relation.locator.columns
            : [];
    const beside =
      relation.kind === 'table'
        ? key.map(quoteIdentifier)
        : columns.map(
            (column) =>
              `CASE WHEN typeof(${column}) = 'text' THEN CAST(${column} AS BLOB) END`,
          );
    let statement;
    try {
      statement = this.#snapshot.prepare(
        `SELECT ${[...columns, ...beside]
          .map((name, index) => `${name} AS "${index}"`)
          .join(', ')} FROM ${quoteIdentifier(relation.name)}`,
        { readBigInts: true },
      );
    } catch (error) {
      if (
        Error.isError(error) &&
        /^no such (?:table|column): /.test(error.message)
      )
        throw new SQLiteChangedError(
          `The ${relation.kind} ${relation.name} changed since its discovery: ${error.message}`,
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
        if (relation.kind === 'table' && relation.locator.kind === 'none')
          throw new TypeError(
            `The table ${relation.name} has columns named rowid, _rowid_ and oid and no primary key, so its TEXT cell that holds U+FFFD cannot be read again as bytes`,
          );
        const [bytes] =
          relation.kind === 'table'
            ? Object.values(
                this.#snapshot
                  .prepare(
                    `SELECT CAST(${column} AS BLOB) FROM ${quoteIdentifier(relation.name)} WHERE ${where}`,
                  )
                  .get(
                    ...key.map((_, at) => value(row[columns.length + at])),
                  ) ?? {},
              )
            : [row[columns.length + index]];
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

// Opens a read of the file in place. A file that another connection keeps
// locked past the busy timeout, as an app in SQLite's exclusive locking mode
// does while it runs (Chromium), lets no reader in, so the read takes a
// checked copy of the app's last commit instead. A hot journal fails the
// read: only a connection that may write rolls it back, and the read never
// writes the file.
export async function openSQLiteRead(path: string): Promise<SQLiteRead> {
  try {
    try {
      return new SQLiteRead(new Snapshot(path));
    } catch (error) {
      if (((resultCode(error) ?? 0) & 0xff) !== SQLITE_BUSY) throw error;
    }
    return new SQLiteRead(await Snapshot.ofExclusiveOwner(path));
  } catch (error) {
    if (
      error instanceof UnavailableError ||
      resultCode(error) === SQLITE_NOTADB
    )
      throw new SQLiteUnavailableError(path, error);
    if (resultCode(error) === SQLITE_READONLY_ROLLBACK)
      throw new SQLiteHotJournalError(path, error);
    throw error;
  }
}

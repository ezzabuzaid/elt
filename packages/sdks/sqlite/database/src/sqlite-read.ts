import { quoteIdentifier } from '@zukhruf/sql/sqlite';
import { Snapshot } from '@zukhruf/sqlite-snapshot';

import { SQLiteChangedError } from './sqlite-changed-error.ts';
import type { SQLiteTable, StorageClass } from './sqlite-table.ts';

// A cell as SQLite holds it: an integer as a bigint, so one past 2^53 keeps
// every digit.
export type SQLiteValue = null | bigint | number | string | Uint8Array;

// The class SQLite stores a value as, which typeof() names.
export function storageClass(value: Exclude<SQLiteValue, null>): StorageClass {
  if (typeof value === 'bigint') return 'integer';
  if (typeof value === 'number') return 'real';
  if (typeof value === 'string') return 'text';
  return 'blob';
}

function value(cell: unknown): SQLiteValue {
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

// One read of the file, pinned to one moment, so its tables agree. Hold it
// only while reading: an open read stops the file's writer checkpointing its
// WAL.
export class SQLiteRead implements Disposable {
  readonly #snapshot: Snapshot;

  constructor(path: string) {
    this.#snapshot = new Snapshot(path);
  }

  // The rows of table, one at a time, each cell in the order of its columns.
  // A table or a column that its discovery saw and the file no longer holds
  // is a change since discovery, which SQLite reports by those words.
  *rows(table: SQLiteTable): Generator<readonly SQLiteValue[]> {
    const sql = `SELECT ${table.columns
      .map(({ name }, index) => `${quoteIdentifier(name)} AS "${index}"`)
      .join(', ')} FROM ${quoteIdentifier(table.name)}`;
    let statement;
    try {
      statement = this.#snapshot.prepare(sql, { readBigInts: true });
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
    for (const row of statement.iterate())
      yield table.columns.map((_, index) => value(row[index]));
  }

  [Symbol.dispose](): void {
    this.#snapshot[Symbol.dispose]();
  }
}

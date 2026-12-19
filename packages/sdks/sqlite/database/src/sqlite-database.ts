import { quoteIdentifier } from '@zukhruf/sql/sqlite';
import { Snapshot } from '@zukhruf/sqlite-snapshot';

import { SQLiteRead } from './sqlite-read.ts';
import type {
  SQLiteColumn,
  SQLiteTable,
  StorageClass,
} from './sqlite-table.ts';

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

// One SQLite database file, read read-only through a snapshot that pins one
// moment, so the tables of a read agree.
export class SQLiteDatabase {
  readonly #path: string;

  constructor(path: string) {
    this.#path = path;
  }

  read(): SQLiteRead {
    return new SQLiteRead(this.#path);
  }

  // The user tables, with the classes each column holds now: a column that
  // is not STRICT holds any class, so only a scan of its cells tells. pragma
  // table_list types the shadow tables of a virtual table as 'shadow', so
  // only SQLite's own sqlite_ tables need a name test.
  // A scan reads every cell, so the signal is checked between tables.
  tables({ signal }: { readonly signal: AbortSignal }): readonly SQLiteTable[] {
    using snapshot = new Snapshot(this.#path);
    return snapshot
      .all(
        "SELECT name FROM pragma_table_list WHERE schema = 'main' AND type = 'table' AND name NOT LIKE 'sqlite\\_%' ESCAPE '\\' ORDER BY name",
      )
      .map(({ name }) => {
        signal.throwIfAborted();
        const table = String(name);
        const declared = snapshot
          .all(
            'SELECT name, type, "notnull" FROM pragma_table_xinfo(?) WHERE hidden <> 1 ORDER BY cid',
            table,
          )
          .map((column) => ({
            name: String(column.name),
            affinity: affinity(String(column.type)),
            notNull: column.notnull === 1,
          }));
        const [held = {}] = snapshot.all(
          `SELECT ${declared
            .map(
              ({ name: column }, index) =>
                `group_concat(DISTINCT typeof(${quoteIdentifier(column)})) AS "${index}"`,
            )
            .join(', ')} FROM ${quoteIdentifier(table)}`,
        );
        return {
          name: table,
          columns: declared.map((column, index): SQLiteColumn => ({
            ...column,
            classes: new Set(
              String(held[index] ?? '')
                .split(',')
                .filter((name) => name !== '' && name !== 'null')
                .map(namedClass),
            ),
          })),
        };
      });
  }
}

import type { DatabaseSync } from 'node:sqlite';

import { quoteIdentifier } from '@zukhruf/sql/sqlite';

import { type CopyRecord, readStoredFileFields } from '@eltjs/elt';

import { SQLiteHistory } from './sqlite-history.ts';
import { type Retaining, SQLiteLoad, expire } from './sqlite-loads.ts';
import { SQLiteReaderView } from './sqlite-reader-view.ts';
import { SQLiteTable } from './sqlite-table.ts';
import {
  copiesTable,
  descriptions,
  histories,
  reloadsTable,
  shapesTable,
  writersTable,
} from './sqlite-warehouse.ts';

// Records the copy that loads a target, in the transaction of its commit.
export function recordCopy(database: DatabaseSync, copy: CopyRecord): void {
  database
    .prepare(
      `INSERT INTO ${copiesTable} ("target", "connection", "stream", "writer", "relation", "files") VALUES (?, ?, ?, ?, ?, ?)
       ON CONFLICT ("target") DO UPDATE SET "connection" = excluded."connection", "stream" = excluded."stream", "writer" = excluded."writer", "relation" = excluded."relation", "files" = excluded."files"`,
    )
    .run(
      copy.location,
      copy.connection,
      copy.stream,
      copy.writer,
      copy.relation,
      JSON.stringify(copy.files),
    );
}

const stored = (database: DatabaseSync, type: 'table' | 'view', name: string) =>
  database
    .prepare(
      `SELECT 1 FROM sqlite_schema WHERE "type" = ? AND lower("name") = lower(?)`,
    )
    .get(type, name) !== undefined;

// The copies that a connection loaded, with how many rows each target holds.
export function recordedCopies(
  database: DatabaseSync,
  connection: string,
): { readonly record: CopyRecord; readonly rows: number }[] {
  return database
    .prepare(
      `SELECT * FROM ${copiesTable} WHERE "connection" = ? ORDER BY "relation"`,
    )
    .all(connection)
    .map((row) => {
      const relation = String(row.relation);
      const { raw, quotedRaw } = new SQLiteTable(relation);
      return {
        record: {
          connection,
          stream: String(row.stream),
          writer: String(row.writer),
          location: String(row.target),
          relation,
          files: readStoredFileFields(JSON.parse(String(row.files))),
        },
        rows: stored(database, 'table', raw)
          ? Number(
              database
                .prepare(`SELECT count(*) AS "rows" FROM ${quotedRaw}`)
                .get()?.rows,
            )
          : 0,
      };
    });
}

// Drops the target of a copy inside the transaction of database, and gives
// whether it was still the copy's. The rows are forgotten, as a clear forgets
// them. A view that reads the target would break, so the target is emptied then.
export function dropCopy(
  database: DatabaseSync,
  record: CopyRecord,
  retaining: Retaining,
): boolean {
  if (!holds(database, record)) return false;
  const table = new SQLiteTable(record.relation);
  const { name: history } = new SQLiteHistory(table);
  const view = new SQLiteReaderView(table, []);
  const { raw, quotedRaw, location, hiddenName } = table;
  if (stored(database, 'table', raw)) {
    const dropped = SQLiteLoad.once(database, record.connection, retaining);
    // A view that a host made under the reader view's name is the host's.
    const own = view.stored(database) !== null;
    const views = compiling(database).filter(
      (name) => !own || name.toLowerCase() !== table.name.toLowerCase(),
    );
    database.exec('SAVEPOINT elt_drop');
    if (own) view.drop(database);
    database.exec(`DROP TABLE ${quotedRaw}`);
    const left = new Set(compiling(database));
    if (views.every((name) => left.has(name))) {
      database.exec(`DROP TABLE IF EXISTS ${quoteIdentifier(history)}`);
      forgetShapes(database, raw);
      database
        .prepare(`DELETE FROM ${histories} WHERE "target" = ?`)
        .run(location);
      database.exec(
        `DELETE FROM ${descriptions} WHERE "relation" NOT IN (SELECT "name" FROM sqlite_schema)`,
      );
    } else {
      database.exec('ROLLBACK TO elt_drop');
      database.exec(`DELETE FROM ${quotedRaw}`);
    }
    database.exec('RELEASE elt_drop');
    expire(database, dropped, 'clear');
  }
  database.exec(`DROP TABLE IF EXISTS ${quoteIdentifier(hiddenName)}`);
  forgetShapes(database, hiddenName);
  for (const owned of [reloadsTable, writersTable])
    database.prepare(`DELETE FROM ${owned} WHERE "target" = ?`).run(location);
  return true;
}

// Forgets the record of a copy, unless another copy loads its target now.
export function forgetCopy(
  database: DatabaseSync,
  { location, connection, writer }: CopyRecord,
): void {
  database
    .prepare(
      `DELETE FROM ${copiesTable} WHERE "target" = ? AND "connection" = ? AND "writer" = ?`,
    )
    .run(location, connection, writer);
}

// Whether the target is still the copy's: a commit of another copy records
// itself in its place.
function holds(
  database: DatabaseSync,
  { location, connection, writer }: CopyRecord,
): boolean {
  return (
    database
      .prepare(
        `SELECT 1 FROM ${copiesTable} WHERE "target" = ? AND "connection" = ? AND "writer" = ?`,
      )
      .get(location, connection, writer) !== undefined
  );
}

function forgetShapes(database: DatabaseSync, table: string): void {
  database.prepare(`DELETE FROM ${shapesTable} WHERE "table" = ?`).run(table);
}

// The views of the file that compile. SQLite keeps no dependencies of a view,
// so a view that reads a table is one that no longer compiles without it.
function compiling(database: DatabaseSync): string[] {
  return database
    .prepare(`SELECT "name" FROM sqlite_schema WHERE "type" = 'view'`)
    .all()
    .map(({ name }) => String(name))
    .filter((view) => {
      try {
        database.prepare(`SELECT * FROM ${quoteIdentifier(view)} WHERE 0`);
        return true;
      } catch {
        return false;
      }
    });
}

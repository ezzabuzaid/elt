import type { DatabaseSync } from 'node:sqlite';

import { quoteIdentifier } from '@zukhruf/sql/sqlite';
import { open } from '@zukhruf/sqlite-open';
import { transaction } from '@zukhruf/sqlite-transaction';

import type { ReaderRelation } from '@eltjs/elt';

import { isReserved } from './reserved.ts';
import { describeViews } from './sqlite-descriptions.ts';
import {
  catalogView,
  syncHistoryViews,
  viewDefinition,
} from './sqlite-warehouse.ts';

export type SQLiteView = ReaderRelation & { readonly query: string };

function text(value: string, what: string): void {
  if (
    typeof value !== 'string' ||
    !value.trim() ||
    value.includes('\0') ||
    !value.isWellFormed()
  )
    throw new TypeError(`Invalid ${what}`);
}

// The views of the warehouse, which the host applies: a publication leaves
// each one that the file holds to it.
const warehouseViews = new Set(
  [catalogView, ...syncHistoryViews].map(({ name }) => name.toLowerCase()),
);

// The text that SQLite keeps of the view: SQLite keeps a CREATE from the name
// to the last token, so the view is made in an empty database and its text
// read back. prepare compiles the first statement of a text and ignores the
// rest, so a query that holds another statement, such as DDL that it
// appends, is refused.
function madeText(view: SQLiteView): string {
  const element = viewDefinition(view);
  using blank = open(':memory:');
  const statement = blank.prepare(element);
  statement.run();
  if (holds(blank, element.slice(statement.sourceSQL.length)))
    throw new Error(
      `An element of a declaration holds one statement. This element holds more: ${element}`,
    );
  return String(blank.prepare('SELECT "sql" FROM sqlite_schema').get()?.sql);
}

// Whether the text holds a statement. SQLite compiles no statement from a
// text of spaces, comments and semicolons: Node then refuses the prepare, and
// Bun gives a statement that fails when it is read. An error of SQLite means
// that the text holds a statement that does not compile.
function holds(database: DatabaseSync, text: string): boolean {
  try {
    return database.prepare(text).sourceSQL !== '';
  } catch (error) {
    return (
      Error.isError(error) &&
      'code' in error &&
      error.code === 'ERR_SQLITE_ERROR'
    );
  }
}

/**
 * Publish ordinary views and their descriptions on a caller-owned connection,
 * inside its transaction when one is open. Supply trusted SQL and list
 * dependencies before dependents. Only a named view whose stored definition
 * differs is replaced, so a publication that changes nothing leaves the schema
 * as it was.
 */
export function publishSQLiteViews(
  database: DatabaseSync,
  { views }: { views: readonly SQLiteView[] },
): void {
  const names = new Set<string>();
  for (const view of views) {
    text(view.name, 'view name');
    if (isReserved(view.name))
      throw new TypeError('View names starting with _elt_ are reserved');
    if (names.has(view.name.toLowerCase()))
      throw new TypeError('Duplicate view names');
    names.add(view.name.toLowerCase());
    text(view.query, 'view query');
    text(view.description, 'view description');
    for (const [column, description] of Object.entries(view.columns)) {
      text(column, 'column name');
      text(description, 'column description');
    }
  }
  if (views.length === 0) return;

  // A failed definition restores every replaced view, even if the caller
  // catches the error and continues its transaction. With no transaction of
  // the caller, it begins deferred.
  transaction(
    database,
    () => {
      for (const view of views) {
        const made = madeText(view);
        const stored = database
          .prepare(
            'SELECT "type", "name", "sql" FROM sqlite_schema WHERE lower("name") = lower(?)',
          )
          .get(view.name);
        if (stored !== undefined && warehouseViews.has(view.name.toLowerCase()))
          throw new Error(
            `An object of the declaration belongs to another declaration: ${view.name} (view) belongs to '@eltjs/elt-sqlite/warehouse'.`,
          );
        if (stored?.sql === made) continue;
        if (stored !== undefined)
          database.exec(
            `DROP ${String(stored.type).toUpperCase()} ${quoteIdentifier(String(stored.name))}`,
          );
        database.exec(made);
      }
      for (const view of views) {
        const columns = database
          .prepare('SELECT "name" FROM pragma_table_info(?)')
          .all(view.name)
          .map(({ name }) => String(name));
        if (
          columns.length !== Object.keys(view.columns).length ||
          columns.some((name) => !Object.hasOwn(view.columns, name))
        )
          throw new TypeError(
            `View ${quoteIdentifier(view.name)} must describe exactly its output columns: ${columns.join(', ')}`,
          );
      }
      describeViews(database, views);
    },
    { mode: 'deferred' },
  );
}

// Removes a view, so a reader finds no view of a declaration that no longer
// holds; the catalog shows only the descriptions of relations that exist. A
// view over it reads no such table until it is made again, as SQLite
// resolves the names of a view when it is read.
export function withdrawSQLiteView(database: DatabaseSync, name: string): void {
  database.exec(`DROP VIEW IF EXISTS ${quoteIdentifier(name)}`);
}

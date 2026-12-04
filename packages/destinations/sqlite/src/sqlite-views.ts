import type { DatabaseSync } from 'node:sqlite';

import { SqliteDeclaration } from '@zukhruf/schema-drift/sqlite';
import { transaction } from '@zukhruf/sqlite-transaction';

import type { ReaderRelation } from '@eltjs/elt';

import { isReserved } from './reserved.ts';
import { describeViews } from './sqlite-descriptions.ts';
import { quote } from './sqlite-identifiers.ts';
import { viewDefinition } from './sqlite-warehouse.ts';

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
      // A declaration refuses an element of more than one statement, so a
      // query cannot append DDL. Each view is a declaration of its own, so a
      // publication that leaves a view out does not drop it.
      for (const view of views) {
        const declaration = new SqliteDeclaration([viewDefinition(view)], {
          name: `@eltjs/elt-sqlite/view:${view.name.toLowerCase()}`,
        });
        // eslint-disable-next-line island/no-runtime-ddl -- the views a host publishes are its output, not fixed objects (elt-sqlite ADR 0012, elt-postgresql ADR 0014)
        declaration.apply(database, { rows: 'replace' });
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
            `View ${quote(view.name)} must describe exactly its output columns: ${columns.join(', ')}`,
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
  database.exec(`DROP VIEW IF EXISTS ${quote(name)}`);
}

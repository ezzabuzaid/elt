import { type DatabaseSync, constants } from 'node:sqlite';

import { quoteIdentifier } from '@zukhruf/sql/sqlite';
import { SQLITE_ERROR, sqliteResultCode } from '@zukhruf/sqlite-open';

import type { DerivedDataset } from '@eltjs/elt';

import type { SQLiteTable } from './sqlite-table.ts';

// The columns of each relation of a dataset, by its name, as the refresh of
// the dataset makes them. Each dataset whose declaration tells them puts them
// here when it is made; one of another package has none. They are here and not
// in a member of the dataset, which would be public.
export const declaredColumns = new WeakMap<
  DerivedDataset<SQLiteTable>,
  ReadonlyMap<string, readonly string[]>
>();

// Makes a TEMP table that stands for a relation: SQLite resolves a bare name
// to it first, so it does not go on to what a stored view of that name reads.
// A relation has none when it is not there, when SQLite cannot read its
// columns, as those of a stored view over a table that was dropped, or when it
// can make no table of them, such as of a view declared with a NUL in the name
// of one, or with two names that SQLite takes for one. That is the fault of
// that relation, and not of the query that is asked about.
export function standIn(
  database: DatabaseSync,
  name: string,
  columns: () => readonly string[],
): void {
  try {
    const names = columns();
    if (names.length === 0) return;
    database.exec(
      `CREATE TEMP TABLE ${quoteIdentifier(name)} (${names.map((column) => quoteIdentifier(column)).join(', ')})`,
    );
  } catch (error) {
    // quoteIdentifier refuses a NUL with a RangeError.
    if (
      !(error instanceof RangeError) &&
      sqliteResultCode(error)?.code !== SQLITE_ERROR
    )
      throw error;
  }
}

// The names of the relations that a query reads, as SQLite reports each read
// while it prepares the query. It reports the reads of a stored view that the
// query reads too, with main as their schema and the view as their reader.
// Those of a view of made are not the query's, which reads that view; those of
// any other view are, since no dataset stands for it. SQLite names a CTE as a
// reader in the same way, so what a CTE with a name of made reads through the
// schema main is lost. A bare name of a TEMP table has the schema temp, and
// count(*), which reads no column, has none. SQLite reports a CTE of which no
// column is read in that way too, so such a CTE with a name of made is a read
// too many, which costs no list in a right order (ADR 0060 of elt).
export function directReads(
  database: DatabaseSync,
  { query, made }: { query: string; made: (name: string) => boolean },
): string[] {
  const names = new Set<string>();
  database.setAuthorizer((action, table, _column, schema, reader) => {
    if (
      action === constants.SQLITE_READ &&
      table !== null &&
      (schema !== 'main' || reader === null || !made(reader))
    )
      names.add(table);
    return constants.SQLITE_OK;
  });
  try {
    database.prepare(query);
  } finally {
    database.setAuthorizer(null);
  }
  return [...names];
}

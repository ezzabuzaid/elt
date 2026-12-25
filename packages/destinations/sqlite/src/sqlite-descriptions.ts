import type { DatabaseSync } from 'node:sqlite';

import { identifiers } from './sqlite-identifiers.ts';
import type { SQLiteView } from './sqlite-views.ts';
import { descriptions } from './sqlite-warehouse.ts';

export type ColumnDescription = {
  readonly description: string | null;
  readonly dataType?: string;
};

// Replaces what a relation says about itself and its columns when it differs
// from what the file holds; a column without a description says nothing, as a
// Postgres comment set to NULL. A column of the relation that columns does not
// name, as a raw table keeps one that its stream no longer has, keeps its
// description and its type. A column without a stated type keeps the type
// SQLite declares for it, read here because the catalog view cannot: shells
// keep a schema untrusted, which refuses pragma functions inside views. It
// reads before each write, since a write statement takes the write lock of
// the file even when it changes no row: a description that changes nothing
// runs only reads, so it goes on while another connection writes the file.
export function describe(
  database: DatabaseSync,
  relation: string,
  description: string,
  columns: Readonly<Record<string, ColumnDescription>>,
): void {
  const orphaned = database
    .prepare(
      `SELECT 1 FROM ${descriptions} WHERE "relation" NOT IN (SELECT "name" FROM sqlite_schema) LIMIT 1`,
    )
    .get();
  if (orphaned !== undefined)
    database.exec(
      `DELETE FROM ${descriptions} WHERE "relation" NOT IN (SELECT "name" FROM sqlite_schema)`,
    );
  const declared = new Map(
    database
      .prepare('SELECT "name", "type" FROM pragma_table_info(?)')
      .all(relation)
      .map(({ name, type }) => [
        identifiers.key(String(name)),
        String(type).toLowerCase() || null,
      ]),
  );
  const rows: (readonly [
    column: string,
    dataType: string | null,
    description: string,
  ])[] = [['', null, description]];
  for (const [column, { description, dataType }] of Object.entries(columns))
    if (description !== null)
      rows.push([
        column,
        dataType ?? declared.get(identifiers.key(column)) ?? null,
        description,
      ]);
  const named = new Set(
    Object.keys(columns).map((name) => identifiers.key(name)),
  );
  const stored = new Map(
    database
      .prepare(
        `SELECT "relation", "column", "data_type", "description" FROM ${descriptions} WHERE "relation" = ?`,
      )
      .all(relation)
      .map((row) => [String(row.column), row]),
  );
  for (const [column, { data_type: dataType, description }] of stored) {
    const key = identifiers.key(column);
    if (declared.has(key) && !named.has(key))
      rows.push([
        column,
        dataType === null ? null : String(dataType),
        String(description),
      ]);
  }
  if (
    stored.size === rows.length &&
    rows.every(([column, dataType, description]) => {
      const row = stored.get(column);
      return (
        row?.relation === relation &&
        row.data_type === dataType &&
        row.description === description
      );
    })
  )
    return;
  database
    .prepare(`DELETE FROM ${descriptions} WHERE "relation" = ?`)
    .run(relation);
  const insert = database.prepare(
    `INSERT INTO ${descriptions} ("relation", "column", "data_type", "description") VALUES (?, ?, ?, ?)`,
  );
  for (const [column, dataType, description] of rows)
    insert.run(relation, column, dataType, description);
}

// The type recorded for each described column of a relation, by the name as
// SQLite compares it.
export function describedTypes(
  database: DatabaseSync,
  relation: string,
): ReadonlyMap<string, string> {
  return new Map(
    database
      .prepare(
        `SELECT "column", "data_type" FROM ${descriptions} WHERE "relation" = ? AND "data_type" IS NOT NULL`,
      )
      .all(relation)
      .map((row) => [
        identifiers.key(String(row.column)),
        String(row.data_type),
      ]),
  );
}

// Describes each view and each of its columns, as the catalog shows them.
export function describeViews(
  database: DatabaseSync,
  views: readonly SQLiteView[],
): void {
  for (const view of views)
    describe(
      database,
      view.name,
      view.description,
      Object.fromEntries(
        Object.entries(view.columns).map(([column, description]) => [
          column,
          { description },
        ]),
      ),
    );
}

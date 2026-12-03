import type { DatabaseSync } from 'node:sqlite';

import { identifiers } from './sqlite-identifiers.ts';
import type { SQLiteView } from './sqlite-views.ts';
import { descriptions } from './sqlite-warehouse.ts';

export type ColumnDescription = {
  readonly description: string | null;
  readonly dataType?: string;
};

// Replaces what a relation says about itself and its columns; a column
// without a description says nothing, as a Postgres comment set to NULL. A
// column without a stated type keeps the type SQLite declares for it, read
// here because the catalog view cannot: shells keep a schema untrusted, which
// refuses pragma functions inside views.
export function describe(
  database: DatabaseSync,
  relation: string,
  description: string,
  columns: Readonly<Record<string, ColumnDescription>>,
): void {
  database.exec(
    `DELETE FROM ${descriptions} WHERE "relation" NOT IN (SELECT "name" FROM sqlite_schema)`,
  );
  database
    .prepare(`DELETE FROM ${descriptions} WHERE "relation" = ?`)
    .run(relation);
  const declared = new Map(
    database
      .prepare('SELECT "name", "type" FROM pragma_table_info(?)')
      .all(relation)
      .map(({ name, type }) => [
        identifiers.key(String(name)),
        String(type).toLowerCase() || null,
      ]),
  );
  const insert = database.prepare(
    `INSERT INTO ${descriptions} ("relation", "column", "data_type", "description") VALUES (?, ?, ?, ?)`,
  );
  insert.run(relation, '', null, description);
  for (const [column, { description, dataType }] of Object.entries(columns))
    if (description !== null)
      insert.run(
        relation,
        column,
        dataType ?? declared.get(identifiers.key(column)) ?? null,
        description,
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

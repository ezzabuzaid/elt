import type { DatabaseSync } from 'node:sqlite';

import { FieldShape, type StoredColumnShape } from '@eltjs/elt';

import type { SQLiteTable } from './sqlite-table.ts';
import { shapesTable } from './sqlite-warehouse.ts';

// The shapes of the lists and objects that a stored table holds: a target, or
// the hidden target of a reload. The text SQLite keeps of a CREATE TABLE says
// only that such a column holds JSON, so the writer records each shape beside
// the table that it makes, in the transaction that makes it.
export class SQLiteShapes {
  readonly #columns: SQLiteTable['columns'];

  constructor({ columns }: Pick<SQLiteTable, 'columns'>) {
    this.#columns = columns;
  }

  // Each column of the table stored under name, with the shape recorded for it.
  stored(database: DatabaseSync, name: string): StoredColumnShape[] {
    return database
      .prepare(
        `SELECT c."name", c."type", s."shape" FROM pragma_table_info(?) AS c LEFT JOIN ${shapesTable} AS s ON s."table" = ? AND s."column" = c."name"`,
      )
      .all(name, name)
      .map(({ name, type, shape }) => ({
        name: String(name),
        type: String(type),
        shape: shape === null ? null : String(shape),
      }));
  }

  record(database: DatabaseSync, name: string): void {
    this.forget(database, name);
    const insert = database.prepare(
      `INSERT INTO ${shapesTable} ("table", "column", "shape") VALUES (?, ?, ?)`,
    );
    for (const { name: column, type } of this.#columns)
      if (type instanceof FieldShape) insert.run(name, column, type.spelling);
  }

  forget(database: DatabaseSync, name: string): void {
    database.prepare(`DELETE FROM ${shapesTable} WHERE "table" = ?`).run(name);
  }
}

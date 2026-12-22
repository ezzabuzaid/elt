import { SqliteDatabase } from '@zukhruf/database/sqlite';
import { open } from '@zukhruf/sqlite-open';

import { TargetOwnedError } from '@eltjs/elt';

import type { LakeFolder } from './lake-folder.ts';
import type { ParquetTable } from './parquet-table.ts';

// How long a connection waits for the commit of another connection, in
// milliseconds.
const busyTimeout = 30_000;

// The writer of each table, by its location. folder is the name that the
// table folder has on the disk: Linux tells two names that differ in case
// apart, and one location names both. The checkpoint store makes its own
// tables beside this one.
const writers = {
  name: '@eltjs/elt-parquet/writers',
  statements: [
    `CREATE TABLE "_elt_writers" ("target" TEXT PRIMARY KEY, "folder" TEXT NOT NULL, "writer" TEXT NOT NULL) STRICT`,
  ],
};

// A connection to the state file of a lake folder, which says who writes each
// table.
export class LakeState implements Disposable {
  readonly database: SqliteDatabase;
  readonly #lake: LakeFolder;

  constructor(lake: LakeFolder) {
    lake.create();
    this.#lake = lake;
    const connection = open(lake.state, { timeout: busyTimeout });
    this.database = new SqliteDatabase(connection);
    try {
      this.database.provision(writers, { rows: 'keep' });
    } catch (error) {
      connection.close();
      throw error;
    }
  }

  // Refuses a table that another writer owns. A table whose file is gone has
  // no owner, since nothing that the writer wrote remains. Returns the folder
  // that the table's writer is recorded with, if any.
  refuse(table: ParquetTable, writer: string): string | undefined {
    const owner = this.#owner(table);
    if (
      owner !== undefined &&
      owner.writer !== writer &&
      this.#lake.holds(owner.folder)
    )
      throw new TargetOwnedError(table.name, owner.writer, writer);
    return owner?.folder;
  }

  // Replaces a table with a finished draft. The transaction holds the write
  // lock of the state, so of two writers that load one table at once, the
  // second finds the first as its owner.
  replace(table: ParquetTable, writer: string, draft: string): void {
    this.database.transaction(({ connection }) => {
      this.refuse(table, writer);
      connection
        .prepare(
          'INSERT INTO "_elt_writers" ("target", "folder", "writer") VALUES (?, ?, ?) ON CONFLICT ("target") DO UPDATE SET "folder" = excluded."folder", "writer" = excluded."writer"',
        )
        .run(table.location, table.name, writer);
      this.#lake.replace(table.name, draft);
    });
  }

  // Removes the file of a table, which leaves the table with no owner.
  clear(table: ParquetTable, writer: string): void {
    this.database.transaction(() => {
      const folder = this.refuse(table, writer);
      this.#lake.empty(folder ?? table.name);
    });
  }

  [Symbol.dispose](): void {
    this.database.connection.close();
  }

  #owner(table: ParquetTable) {
    const row = this.database.connection
      .prepare(
        'SELECT "folder", "writer" FROM "_elt_writers" WHERE "target" = ?',
      )
      .get(table.location);
    return row === undefined
      ? undefined
      : { folder: String(row.folder), writer: String(row.writer) };
  }
}

import type { DatabaseSync } from 'node:sqlite';

import { open } from '@zukhruf/sqlite-open';

import { DatabaseFiles, type FailureType } from '@eltjs/elt';

import { busyTimeout } from './busy-timeout.ts';
import { failureType } from './sqlite-failure-type.ts';
import { filesTable, warehouse } from './sqlite-warehouse.ts';

// The files of a copy in the SQLite file of its destination, in the reserved
// table _elt_files.
export class SQLiteFiles extends DatabaseFiles<DatabaseSync> {
  override readonly identity = JSON.stringify({ type: 'sqlite-files' });
  readonly #path: string;

  constructor(path: string) {
    super('_elt_files');
    this.#path = path;
    Object.freeze(this);
  }

  // The table is the warehouse declaration's, which the host applied: the
  // connection checks it, and throws SchemaDriftError when an object is
  // missing or stale.
  protected override async connect(): Promise<DatabaseSync> {
    const database = open(this.#path, { timeout: busyTimeout });
    try {
      warehouse.check(database);
      return database;
    } catch (error) {
      database.close();
      throw error;
    }
  }

  // ON CONFLICT names the key of the table, (scope, name, n), so a file the
  // scope holds keeps its chunk 0, and no other constraint is ignored.
  protected override async insert(
    database: DatabaseSync,
    scope: string,
    name: string,
    bytes: Uint8Array,
  ): Promise<void> {
    database
      .prepare(
        `INSERT INTO ${filesTable} ("scope", "name", "n", "bytes") VALUES (?, ?, 0, ?) ON CONFLICT ("scope", "name", "n") DO NOTHING`,
      )
      .run(scope, name, bytes);
  }

  protected override async write(
    database: DatabaseSync,
    scope: string,
    name: string,
    n: number,
    bytes: Uint8Array,
  ): Promise<void> {
    database
      .prepare(
        `INSERT INTO ${filesTable} ("scope", "name", "n", "bytes") VALUES (?, ?, ?, ?)`,
      )
      .run(scope, name, n, bytes);
  }

  protected override async rename(
    database: DatabaseSync,
    scope: string,
    from: string,
    to: string,
  ): Promise<void> {
    database
      .prepare(
        `UPDATE ${filesTable} SET "name" = ?3 WHERE "scope" = ?1 AND "name" = ?2 AND NOT EXISTS (SELECT 1 FROM ${filesTable} WHERE "scope" = ?1 AND "name" = ?3)`,
      )
      .run(scope, from, to);
  }

  protected override async remove(
    database: DatabaseSync,
    scope: string,
    names: readonly string[],
  ): Promise<void> {
    database
      .prepare(
        `DELETE FROM ${filesTable} WHERE "scope" = ? AND "name" IN (SELECT "value" FROM json_each(?))`,
      )
      .run(scope, JSON.stringify(names));
  }

  protected override async names(
    database: DatabaseSync,
    scope: string,
  ): Promise<readonly string[]> {
    return database
      .prepare(`SELECT "name" FROM ${filesTable} WHERE "scope" = ? AND "n" = 0`)
      .all(scope)
      .map(({ name }) => String(name));
  }

  protected override async read(
    database: DatabaseSync,
    scope: string,
    name: string,
    n: number,
    length: number,
  ): Promise<Uint8Array | undefined> {
    // substr gives NULL for an empty BLOB, the one chunk of an empty file.
    const row = database
      .prepare(
        `SELECT coalesce(substr("bytes", 1, ?), x'') AS "bytes" FROM ${filesTable} WHERE "scope" = ? AND "name" = ? AND "n" = ?`,
      )
      .get(length, scope, name, n);
    if (row === undefined) return undefined;
    if (!(row.bytes instanceof Uint8Array))
      throw new TypeError(`Chunk ${n} of stored file ${name} is not a BLOB`);
    return row.bytes;
  }

  override failureType(error: unknown): FailureType {
    return failureType(error);
  }
}

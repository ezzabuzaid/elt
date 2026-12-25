import type { DatabaseSync } from 'node:sqlite';

import { quoteIdentifier } from '@zukhruf/sql/sqlite';
import { SQLITE_ERROR, sqliteResultCode } from '@zukhruf/sqlite-open';

import { columnsOf } from './sqlite-as-of.ts';
import { type ColumnDescription, describe } from './sqlite-descriptions.ts';
import { identifiers } from './sqlite-identifiers.ts';
import type { SQLiteTable } from './sqlite-table.ts';

// The view readers see a target through: exactly the stream's columns and
// loaded_at, none of the internal ones, over the raw table, made, dropped and
// described in the commits of the target.
export class SQLiteReaderView {
  readonly #name: string;
  readonly #raw: string;
  readonly #definition: string;

  // shown: the quoted columns the view lists, in order.
  constructor(table: SQLiteTable, shown: readonly string[]) {
    this.#name = table.name;
    this.#raw = table.quotedRaw;
    this.#definition = this.#over(shown);
    Object.freeze(this);
  }

  // The statement of a reader view of the raw table that shows the quoted
  // columns.
  #over(shown: readonly string[]): string {
    return `CREATE VIEW ${quoteIdentifier(this.#name)} AS SELECT ${shown.join(', ')} FROM ${this.#raw}`;
  }

  // The statement stored under the view's name, or undefined when nothing has
  // the name. Its names are as SQLite compares them: a target named in another
  // ASCII case is the same target.
  #statement(database: DatabaseSync): string | undefined {
    const existing = database
      .prepare('SELECT "sql" FROM sqlite_schema WHERE lower("name") = lower(?)')
      .get(this.#name);
    return existing && identifiers.key(String(existing.sql));
  }

  // The columns that the stored reader view shows, which are those of the
  // stream that made it, or null when the raw table has no reader view: nothing
  // has the name, or a relation that no load made.
  stored(database: DatabaseSync): readonly string[] | null {
    const statement = this.#statement(database);
    if (statement === undefined) return null;
    let columns: string[];
    try {
      columns = columnsOf(database, quoteIdentifier(this.#name));
    } catch (error) {
      // A view that does not compile reads no raw table that is there.
      if (sqliteResultCode(error)?.code !== SQLITE_ERROR) throw error;
      return null;
    }
    // A load shows loaded_at last, after columns that are all the stream's.
    const streamed = columns.slice(0, -1);
    const made = this.#over([...streamed.map(quoteIdentifier), '"loaded_at"']);
    return statement === identifiers.key(made) &&
      !streamed.some((column) => identifiers.owns(column))
      ? columns
      : null;
  }

  // Whether the stored reader view, if there is one, shows the columns of the
  // stream.
  fits(database: DatabaseSync): boolean {
    return (
      this.stored(database) === null ||
      this.#statement(database) === identifiers.key(this.#definition)
    );
  }

  // Refuses, before anything is read, a relation of the view's name that a
  // load did not make, rather than adopting or destroying it: not a view, or a
  // view of another table, or of something other than columns of the raw table.
  // A reader view of other columns is an earlier one, from before the stream
  // changed.
  refuse(database: DatabaseSync): void {
    const statement = this.#statement(database);
    if (
      statement !== undefined &&
      statement !== identifiers.key(this.#definition) &&
      this.stored(database) === null
    )
      throw new TypeError(
        `${quoteIdentifier(this.#name)} is not a view of exactly ${this.#raw}; drop it or delete the database`,
      );
  }

  // Made only when absent: a load that finds a reader view of other columns
  // drops it first, so a commit that changes no column leaves the schema as it
  // is. refuse refused any view not a load's own.
  install(database: DatabaseSync): void {
    if (this.#statement(database) === undefined)
      database.exec(this.#definition);
  }

  drop(database: DatabaseSync): void {
    database.exec(`DROP VIEW IF EXISTS ${quoteIdentifier(this.#name)}`);
  }

  describe(
    database: DatabaseSync,
    description: string,
    columns: Readonly<Record<string, ColumnDescription>>,
  ): void {
    describe(database, this.#name, description, columns);
  }
}

import type { DatabaseSync } from 'node:sqlite';

import type { CheckpointStore } from '@zukhruf/checkpoint';
import { open } from '@zukhruf/sqlite-open';
import { transaction } from '@zukhruf/sqlite-transaction';

import type { ChangeLog, InputLog, Numbering } from '@eltjs/elt';

import { busyTimeout } from './open-destination.ts';
import { quote } from './sqlite-identifiers.ts';
import { readNumbering } from './sqlite-loads.ts';

// A table of from as its log keeps it, in the file that holds it: the raw
// table that names the commit of each row, and the history that names the
// commit that replaced each row.
type LoggedTable = {
  readonly file: string;
  readonly raw: string;
  readonly history: string;
};

// The change log of the inputs of a computed dataset (ADR 0013). Each file
// numbers its own commits, and a table of from can be in another file than
// the dataset, so each input has the epoch and the settled mark of its own
// file: the newest commit of a snapshot, as SQLite writes one transaction at
// a time. The identity of a table or a view is the rowid of its row in
// sqlite_schema; of an input, its file and the identity of its raw table and
// of its history. One read transaction of an input's file answers each
// question of it.
export class SQLiteChangeLog implements ChangeLog {
  readonly dataset: string;
  readonly declaration: string;
  readonly store: CheckpointStore<unknown>;
  // The file of the dataset.
  readonly #database: DatabaseSync;
  readonly #tables: readonly LoggedTable[];
  // Each table, history and view of the dataset.
  readonly #outputs: readonly string[];
  // The table of the dataset's output rows.
  readonly #output: string;

  constructor({
    dataset,
    declaration,
    store,
    database,
    tables,
    outputs,
    output,
  }: {
    readonly dataset: string;
    readonly declaration: string;
    readonly store: CheckpointStore<unknown>;
    readonly database: DatabaseSync;
    readonly tables: readonly LoggedTable[];
    readonly outputs: readonly string[];
    readonly output: string;
  }) {
    this.dataset = dataset;
    this.declaration = declaration;
    this.store = store;
    this.#database = database;
    this.#tables = tables;
    this.#outputs = outputs;
    this.#output = output;
  }

  async inputs(): Promise<readonly InputLog[] | null> {
    const logs: InputLog[] = [];
    for (const { file, raw, history } of this.#tables) {
      const read = numbered(file, [raw, history]);
      if (read === null) return null;
      const { numbering, tables } = read;
      logs.push({
        identity: JSON.stringify([file, tables[raw], tables[history]]),
        epoch: numbering.epoch,
        minValid: numbering.minValid,
      });
    }
    return logs;
  }

  async outputs(): Promise<Readonly<Record<string, string>> | null> {
    const found = identities(this.#database, this.#outputs);
    return found === null
      ? null
      : Object.fromEntries(
          Object.entries(found).map(([name, id]) => [name, String(id)]),
        );
  }

  async marks(): Promise<readonly number[] | null> {
    const marks: number[] = [];
    for (const { file } of this.#tables) {
      const read = numbered(file, []);
      if (read === null) return null;
      marks.push(read.numbering.settled);
    }
    return marks;
  }

  async changedSince(marks: readonly number[]): Promise<boolean> {
    return this.#tables.some(({ file, raw, history }, index) => {
      const mark = marks[index];
      if (mark === undefined)
        throw new TypeError(`The input ${raw} was given no mark`);
      using database = open(file, { readOnly: true, timeout: busyTimeout });
      return (
        database
          .prepare(
            `SELECT EXISTS (SELECT 1 FROM ${quote(raw)} WHERE "committed_in" > ?) OR EXISTS (SELECT 1 FROM ${quote(history)} WHERE "replaced_in" > ?) AS "changed"`,
          )
          .get(mark, mark)?.changed !== 0
      );
    });
  }

  async failed(): Promise<boolean> {
    return (
      this.#database
        .prepare(
          `SELECT EXISTS (SELECT 1 FROM ${quote(this.#output)} WHERE "status" = 'failed') AS "failed"`,
        )
        .get()?.failed !== 0
    );
  }
}

// The numbering of file and the identity of each of names in it, in one
// read transaction; null while the file has no numbering or one of names.
function numbered(
  file: string,
  names: readonly string[],
): {
  readonly numbering: Numbering;
  readonly tables: Readonly<Record<string, number>>;
} | null {
  using database = open(file, { readOnly: true, timeout: busyTimeout });
  return transaction(
    database,
    () => {
      const numbering = readNumbering(database);
      const tables = identities(database, names);
      return numbering === null || tables === null
        ? null
        : { numbering, tables };
    },
    { mode: 'deferred' },
  );
}

// The identity of each of names, a table or a view of database, by name:
// the rowid of its row in sqlite_schema, which a relation dropped and made
// again does not keep unless it was the newest object of the file. null
// when one of them does not exist.
function identities(
  database: DatabaseSync,
  names: readonly string[],
): Record<string, number> | null {
  const rowid = database.prepare(
    `SELECT rowid AS "id" FROM sqlite_schema WHERE "type" IN ('table', 'view') AND lower("name") = lower(?)`,
  );
  const found: Record<string, number> = {};
  for (const name of names) {
    const id = rowid.get(name)?.id;
    if (typeof id !== 'number') return null;
    found[name] = id;
  }
  return found;
}

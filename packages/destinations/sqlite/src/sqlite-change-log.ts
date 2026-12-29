import type { DatabaseSync } from 'node:sqlite';

import type { CheckpointStore, Write } from '@zukhruf/checkpoint';
import { quoteIdentifier } from '@zukhruf/sql/sqlite';
import { open } from '@zukhruf/sqlite-open';
import { transaction } from '@zukhruf/sqlite-transaction';

import type {
  ChangeLog,
  Claim,
  InputLog,
  InputMark,
  Numbering,
  OutputLog,
} from '@eltjs/elt';

import { busyTimeout } from './busy-timeout.ts';
import { holdClaim } from './sqlite-lineage.ts';
import { type SQLiteLoad, readNumbering } from './sqlite-loads.ts';
import { commits, epochs } from './sqlite-warehouse.ts';

// A table of from as its log keeps it, in the file that holds it: the raw
// table that names the commit of each row, and the history that names the
// commit that replaced each row.
type LoggedTable = {
  readonly file: string;
  readonly raw: string;
  readonly history: string;
};

// An input with the tables that log its changes, in their file.
type SQLiteInput = InputLog & LoggedTable;

// The change log of the inputs of a computed dataset (ADR 0013). Each file
// numbers its own commits, and a table of from can be in another file than
// the dataset, so each input has the epoch and the settled mark of its own
// file: the newest commit of a snapshot, as SQLite writes one transaction at
// a time. The identity of a table or a view is the rowid of its row in
// sqlite_schema; of an input, its file and the identity of its raw table and
// of its history. One read transaction of an input's file answers each
// question of it.
export class SQLiteChangeLog implements ChangeLog<SQLiteInput, 'sqlite'> {
  readonly dataset: string;
  readonly declaration: string;
  readonly store: CheckpointStore<'sqlite'>;
  // The load of the refresh, in the file of the dataset.
  readonly #load: SQLiteLoad;
  readonly #claim: Claim;
  readonly #tables: readonly LoggedTable[];
  // Each table, history and view of the dataset.
  readonly #outputs: readonly string[];
  // The table of the dataset's output rows.
  readonly #output: string;

  constructor({
    dataset,
    declaration,
    store,
    load,
    claim,
    tables,
    outputs,
    output,
  }: {
    readonly dataset: string;
    readonly declaration: string;
    readonly store: CheckpointStore<'sqlite'>;
    readonly load: SQLiteLoad;
    readonly claim: Claim;
    readonly tables: readonly LoggedTable[];
    readonly outputs: readonly string[];
    readonly output: string;
  }) {
    this.dataset = dataset;
    this.declaration = declaration;
    this.store = store;
    this.#load = load;
    this.#claim = claim;
    this.#tables = tables;
    this.#outputs = outputs;
    this.#output = output;
  }

  async inputs(): Promise<readonly SQLiteInput[] | null> {
    const logs: SQLiteInput[] = [];
    for (const { file, raw, history } of this.#tables) {
      const read = numbered(file, [raw, history]);
      if (read === null) return null;
      const { numbering, tables } = read;
      logs.push({
        identity: JSON.stringify([file, tables[raw], tables[history]]),
        epoch: numbering.epoch,
        minValid: numbering.minValid,
        file,
        raw,
        history,
        mark: async () => {
          const settled = numbered(file, []);
          return settled === null ? null : settled.numbering.settled;
        },
      });
    }
    return logs;
  }

  async outputs(): Promise<OutputLog> {
    const { database } = this.#load;
    const found = identities(database, this.#outputs);
    const numbering = database
      .prepare(
        `SELECT "epoch", "min_valid", (SELECT coalesce(max("number"), 0) FROM ${commits}) AS "newest" FROM ${epochs}`,
      )
      .get();
    if (numbering === undefined) throw new Error('The file has no epoch');
    return {
      identity: found === null ? null : JSON.stringify(found),
      epoch: String(numbering.epoch),
      minValid: Number(numbering.min_valid),
      mark: Number(numbering.newest),
    };
  }

  async changedSince(
    inputs: readonly InputMark<SQLiteInput>[],
    outputsMark: number,
  ): Promise<boolean> {
    return (
      this.#load.committedSince(outputsMark) ||
      inputs.some(({ input: { file, raw, history }, mark }) => {
        using database = open(file, { readOnly: true, timeout: busyTimeout });
        return (
          database
            .prepare(
              `SELECT EXISTS (SELECT 1 FROM ${quoteIdentifier(raw)} WHERE "committed_in" > ?) OR EXISTS (SELECT 1 FROM ${quoteIdentifier(history)} WHERE "replaced_in" > ?) AS "changed"`,
            )
            .get(mark, mark)?.changed !== 0
        );
      })
    );
  }

  whileOpen(closed: Error): Write<'sqlite'> {
    return () => {
      holdClaim(this.#load.database, this.#claim);
      if (!this.#load.isOpen) throw closed;
      return undefined;
    };
  }

  async failed(): Promise<boolean> {
    return (
      this.#load.database
        .prepare(
          `SELECT EXISTS (SELECT 1 FROM ${quoteIdentifier(this.#output)} WHERE "status" = 'failed') AS "failed"`,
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

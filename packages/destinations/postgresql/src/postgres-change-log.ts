import type { CheckpointStore } from '@zukhruf/checkpoint';

import type { ChangeLog, InputLog } from '@eltjs/elt';

import type { PostgresLoad, Transaction } from './postgres-load.ts';
import { epochs, settledIn } from './postgres-numbering.ts';
import { relations } from './postgres-relations.ts';

// A table of from as its log keeps it: the raw table that names the commit of
// each row, and the history that names the commit that replaced each row.
type LoggedTable = { readonly raw: string; readonly history: string };

// The change log of the inputs of a computed dataset in one Postgres
// database (ADR 0018): the database numbers every commit, so each input has
// its epoch and its settled mark; the identity of an input is the oid of its
// raw table and of its history, and of a relation of the dataset its oid,
// which a relation dropped and made again does not keep. Each statement goes
// out without a wait for the one before.
export class PostgresChangeLog implements ChangeLog {
  readonly dataset: string;
  readonly declaration: string;
  readonly store: CheckpointStore<unknown>;
  readonly #load: PostgresLoad;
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
    tables,
    outputs,
    output,
  }: {
    readonly dataset: string;
    readonly declaration: string;
    readonly store: CheckpointStore<unknown>;
    readonly load: PostgresLoad;
    readonly tables: readonly LoggedTable[];
    readonly outputs: readonly string[];
    readonly output: string;
  }) {
    this.dataset = dataset;
    this.declaration = declaration;
    this.store = store;
    this.#load = load;
    this.#tables = tables;
    this.#outputs = outputs;
    this.#output = output;
  }

  async inputs(): Promise<readonly InputLog[] | null> {
    const { sql } = this.#load;
    const [found, [epoch]] = await Promise.all([
      oids(
        sql,
        this.#tables.flatMap(({ raw, history }) => [raw, history]),
      ),
      sql.unsafe<{ epoch: string; min_valid: number }[]>(
        `SELECT "epoch", "min_valid" FROM ${epochs}`,
      ),
    ]);
    if (epoch === undefined) throw new Error('The database has no epoch');
    if (found === null) return null;
    return this.#tables.map(({ raw, history }) => ({
      identity: JSON.stringify([found[raw], found[history]]),
      epoch: epoch.epoch,
      minValid: epoch.min_valid,
    }));
  }

  outputs(): Promise<Readonly<Record<string, string>> | null> {
    return oids(this.#load.sql, this.#outputs);
  }

  async marks(): Promise<readonly number[]> {
    const mark = await this.#load.transaction((sql) => settledIn(sql));
    return this.#tables.map(() => mark);
  }

  async changedSince(marks: readonly number[]): Promise<boolean> {
    const answers = await Promise.all(
      this.#tables.map(({ raw, history }, index) => {
        const mark = marks[index];
        if (mark === undefined)
          throw new TypeError(`The input ${raw} was given no mark`);
        const since = String(Math.trunc(mark));
        return this.#load.sql.unsafe<{ changed: boolean }[]>(
          `SELECT EXISTS (SELECT 1 FROM ${raw} WHERE "committed_in" > ${since}) OR EXISTS (SELECT 1 FROM ${history} WHERE "replaced_in" > ${since}) AS "changed"`,
        );
      }),
    );
    return answers.some(([answer]) => answer?.changed !== false);
  }

  async failed(): Promise<boolean> {
    const [answer] = await this.#load.sql.unsafe<{ failed: boolean }[]>(
      `SELECT EXISTS (SELECT 1 FROM ${this.#output} WHERE "status" = 'failed') AS "failed"`,
    );
    return answer?.failed !== false;
  }
}

// The oid of each of names, or null when one of them does not exist.
async function oids(
  sql: Transaction,
  names: readonly string[],
): Promise<Record<string, string> | null> {
  const found = await relations(sql, names);
  const named: Record<string, string> = {};
  for (const name of names) {
    const oid = found.get(name)?.oid;
    if (oid === undefined || oid === null) return null;
    named[name] = oid;
  }
  return named;
}

import type { CheckpointStore, Write } from '@zukhruf/checkpoint';

import type {
  ChangeLog,
  Claim,
  InputLog,
  InputMark,
  OutputLog,
} from '@eltjs/elt';

import { holdClaimBy } from './postgres-claim.ts';
import type { PostgresLoad, Transaction } from './postgres-load.ts';
import { numberingNow, settledIn } from './postgres-numbering.ts';
import { relations } from './postgres-relations.ts';

// A table of from as its log keeps it: the raw table that names the commit of
// each row, and the history that names the commit that replaced each row.
type LoggedTable = { readonly raw: string; readonly history: string };

// An input with the tables that log its changes.
type PostgresInput = InputLog & LoggedTable;

// The change log of the inputs of a computed dataset in one Postgres
// database (ADR 0018): the database numbers every commit, so each input has
// its epoch and its settled mark; the identity of an input is the oid of its
// raw table and of its history, and of a relation of the dataset its oid,
// which a relation dropped and made again does not keep. Each statement goes
// out without a wait for the one before.
export class PostgresChangeLog implements ChangeLog<PostgresInput, 'postgres'> {
  readonly dataset: string;
  readonly declaration: string;
  readonly store: CheckpointStore<'postgres'>;
  readonly #load: PostgresLoad;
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
    readonly store: CheckpointStore<'postgres'>;
    readonly load: PostgresLoad;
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

  async inputs(): Promise<readonly PostgresInput[] | null> {
    const { sql } = this.#load;
    const [found, { epoch, minValid }] = await Promise.all([
      oids(
        sql,
        this.#tables.flatMap(({ raw, history }) => [raw, history]),
      ),
      numberingNow(sql),
    ]);
    if (found === null) return null;
    return this.#tables.map(({ raw, history }) => ({
      identity: JSON.stringify([found[raw], found[history]]),
      epoch,
      minValid,
      raw,
      history,
      mark: () => this.#load.transaction((sql) => settledIn(sql)),
    }));
  }

  async outputs(): Promise<OutputLog> {
    const { sql } = this.#load;
    const [found, { epoch, minValid, newest }] = await Promise.all([
      oids(sql, this.#outputs),
      numberingNow(sql),
    ]);
    return {
      identity: found === null ? null : JSON.stringify(found),
      epoch,
      minValid,
      mark: newest,
    };
  }

  async changedSince(
    inputs: readonly InputMark<PostgresInput>[],
    outputsMark: number,
  ): Promise<boolean> {
    const answers = await Promise.all([
      this.#load.committedSince(outputsMark),
      ...inputs.map(async ({ input: { raw, history }, mark }) => {
        const since = String(Math.trunc(mark));
        const [answer] = await this.#load.sql.unsafe<{ changed: boolean }[]>(
          `SELECT EXISTS (SELECT 1 FROM ${raw} WHERE "committed_in" > ${since}) OR EXISTS (SELECT 1 FROM ${history} WHERE "replaced_in" > ${since}) AS "changed"`,
        );
        return answer?.changed !== false;
      }),
    ]);
    return answers.includes(true);
  }

  whileOpen(closed: Error): Write<'postgres'> {
    return async ({ queryable }) => {
      const [, open] = await Promise.all([
        holdClaimBy((text) => queryable.query(text, []), this.#claim),
        this.#load.isOpen(queryable),
      ]);
      if (!open) throw closed;
    };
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

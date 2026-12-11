import type { CheckpointStore } from '@zukhruf/checkpoint';

import type { ChangeLog, InputLog } from '@eltjs/elt';
import type { SqlServerConnection } from '@eltjs/sdk-microsoft-sql-server';

import { settledMark } from './sql-server-numbering.ts';
import { relations } from './sql-server-relations.ts';
import { epochs } from './sql-server-warehouse.ts';

// A table of from as its log keeps it: the raw table that names the commit of
// each row, and the history that names the commit that replaced each row.
type LoggedTable = { readonly raw: string; readonly history: string };

// The change log of the inputs of a computed dataset in one SQL Server
// database (ADR 0021), as in elt-postgresql: the database numbers every
// commit, so each input has its epoch and its settled mark,
// MIN_ACTIVE_ROWVERSION() - 1. The identity of a relation is its object_id
// and its create_date, which a relation dropped and made again does not
// keep; of an input, the identity of its raw table and of its history.
export class SqlServerChangeLog implements ChangeLog {
  readonly dataset: string;
  readonly declaration: string;
  readonly store: CheckpointStore<unknown>;
  readonly #connection: SqlServerConnection;
  readonly #tables: readonly LoggedTable[];
  // Each table, history and view of the dataset.
  readonly #outputs: readonly string[];
  // The table of the dataset's output rows.
  readonly #output: string;

  constructor({
    dataset,
    declaration,
    store,
    connection,
    tables,
    outputs,
    output,
  }: {
    readonly dataset: string;
    readonly declaration: string;
    readonly store: CheckpointStore<unknown>;
    readonly connection: SqlServerConnection;
    readonly tables: readonly LoggedTable[];
    readonly outputs: readonly string[];
    readonly output: string;
  }) {
    this.dataset = dataset;
    this.declaration = declaration;
    this.store = store;
    this.#connection = connection;
    this.#tables = tables;
    this.#outputs = outputs;
    this.#output = output;
  }

  async inputs(): Promise<readonly InputLog[] | null> {
    const found = await named(
      this.#connection,
      this.#tables.flatMap(({ raw, history }) => [raw, history]),
    );
    const [epoch] = await this.#connection.query(
      `SELECT [epoch], CONVERT(nvarchar(20), [min_valid]) AS [min_valid] FROM ${epochs}`,
    );
    if (epoch === undefined) throw new Error('The database has no epoch');
    if (found === null) return null;
    return this.#tables.map(({ raw, history }) => ({
      identity: JSON.stringify([found[raw], found[history]]),
      epoch: String(epoch.epoch),
      minValid: Number(epoch.min_valid),
    }));
  }

  outputs(): Promise<Readonly<Record<string, string>> | null> {
    return named(this.#connection, this.#outputs);
  }

  async marks(): Promise<readonly number[] | null> {
    const mark = await settledMark(this.#connection);
    return mark === null ? null : this.#tables.map(() => mark);
  }

  // One statement answers for every input.
  async changedSince(marks: readonly number[]): Promise<boolean> {
    if (this.#tables.length === 0) return false;
    const parameters: Record<string, string> = {};
    const changes = this.#tables.map(({ raw, history }, index) => {
      const mark = marks[index];
      if (mark === undefined)
        throw new TypeError(`The input ${raw} was given no mark`);
      parameters[`mark${index}`] = String(mark);
      return `EXISTS (SELECT 1 FROM ${raw} WHERE [committed_in] > CAST(@mark${index} AS bigint)) OR EXISTS (SELECT 1 FROM ${history} WHERE [replaced_in] > CAST(@mark${index} AS bigint))`;
    });
    const [answer] = await this.#connection.query(
      `SELECT CASE WHEN ${changes.join(' OR ')} THEN 1 ELSE 0 END AS [changed]`,
      parameters,
    );
    return answer?.changed !== 0;
  }

  async failed(): Promise<boolean> {
    const [answer] = await this.#connection.query(
      `SELECT CASE WHEN EXISTS (SELECT 1 FROM ${this.#output} WHERE [status] = N'failed') THEN 1 ELSE 0 END AS [failed]`,
    );
    return answer?.failed !== 0;
  }
}

// The identity of each of names, or null when one of them does not exist.
async function named(
  connection: SqlServerConnection,
  names: readonly string[],
): Promise<Record<string, string> | null> {
  const found = await relations(connection, names);
  const identities: Record<string, string> = {};
  for (const name of names) {
    const identity = found.get(name)?.identity;
    if (identity === undefined || identity === null) return null;
    identities[name] = identity;
  }
  return identities;
}

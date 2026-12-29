import type { CheckpointStore, Write } from '@zukhruf/checkpoint';

import type {
  ChangeLog,
  Claim,
  InputLog,
  InputMark,
  OutputLog,
} from '@eltjs/elt';

import { holdClaim } from './sql-server-lineage.ts';
import type { SqlServerLoad } from './sql-server-load.ts';
import { committedSince, isOpen, settledMark } from './sql-server-numbering.ts';
import { identityOf } from './sql-server-relations.ts';
import { marts } from './sql-server-schemas.ts';
import { epochs } from './sql-server-warehouse.ts';

// A table of from as its log keeps it: the raw table that names the commit of
// each row, and the history that names the commit that replaced each row.
type LoggedTable = { readonly raw: string; readonly history: string };

// An input with the tables that log its changes.
type SqlServerInput = InputLog & LoggedTable;

// The change log of the inputs of a computed dataset in one SQL Server
// database (ADR 0021), as in elt-postgresql: the database numbers every
// commit, so each input has its epoch and its settled mark,
// MIN_ACTIVE_ROWVERSION() - 1. The identity of a relation is its object_id
// and its create_date, which a relation dropped and made again does not
// keep; of an input, the identity of its raw table and of its history.
export class SqlServerChangeLog implements ChangeLog<
  SqlServerInput,
  'sqlserver'
> {
  readonly dataset: string;
  readonly declaration: string;
  readonly store: CheckpointStore<'sqlserver'>;
  readonly #load: SqlServerLoad;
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
    readonly store: CheckpointStore<'sqlserver'>;
    readonly load: SqlServerLoad;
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

  async inputs(): Promise<readonly SqlServerInput[] | null> {
    const { found, epoch, minValid } = await this.#logged(
      this.#tables.flatMap(({ raw, history }) => [raw, history]),
    );
    if (found === null) return null;
    return this.#tables.map(({ raw, history }) => ({
      identity: JSON.stringify([found[raw], found[history]]),
      epoch,
      minValid,
      raw,
      history,
      mark: () => settledMark(this.#load.dataSource),
    }));
  }

  async outputs(): Promise<OutputLog> {
    const { found, epoch, minValid, newest } = await this.#logged(
      this.#outputs,
    );
    return {
      identity: found === null ? null : JSON.stringify(found),
      epoch,
      minValid,
      mark: newest,
    };
  }

  // One statement answers for the outputs and for every input.
  async changedSince(
    inputs: readonly InputMark<SqlServerInput>[],
    outputsMark: number,
  ): Promise<boolean> {
    const parameters: Record<string, string> = {
      dataset: this.dataset,
      outputs: String(outputsMark),
    };
    const changes = inputs.map(({ input: { raw, history }, mark }, index) => {
      parameters[`mark${index}`] = String(mark);
      return `EXISTS (SELECT 1 FROM ${raw} WHERE [committed_in] > CAST(@mark${index} AS bigint)) OR EXISTS (SELECT 1 FROM ${history} WHERE [replaced_in] > CAST(@mark${index} AS bigint))`;
    });
    const [answer] = await this.#load.dataSource.query(
      `SELECT CASE WHEN ${[committedSince('@dataset', '@outputs'), ...changes].join(' OR ')} THEN 1 ELSE 0 END AS [changed]`,
      parameters,
    );
    return answer?.changed !== 0;
  }

  whileOpen(closed: Error): Write<'sqlserver'> {
    return async ({ queryable }) => {
      await holdClaim(queryable, this.#claim, `${marts}.${this.dataset}`);
      if (!(await isOpen(queryable, this.#load.id))) throw closed;
    };
  }

  async failed(): Promise<boolean> {
    const [answer] = await this.#load.dataSource.query(
      `SELECT CASE WHEN EXISTS (SELECT 1 FROM ${this.#output} WHERE [status] = N'failed') THEN 1 ELSE 0 END AS [failed]`,
      {},
    );
    return answer?.failed !== 0;
  }

  // The identity of each of names, or null when one of them does not exist,
  // with the epoch and min_valid of the numbering and the newest number that
  // the database gave out, also to a commit that did not end.
  async #logged(names: readonly string[]): Promise<{
    readonly found: Readonly<Record<string, string>> | null;
    readonly epoch: string;
    readonly minValid: number;
    readonly newest: number;
  }> {
    const rows = await this.#load.dataSource.query(
      `SELECT r.[value] AS [name], ${identityOf('o')} AS [identity], e.[epoch], CONVERT(nvarchar(20), e.[min_valid]) AS [min_valid], CONVERT(nvarchar(20), CAST(@@DBTS AS bigint)) AS [newest]
       FROM ${epochs} AS e CROSS JOIN OPENJSON(@names) AS r
       LEFT JOIN sys.objects AS o ON o.[object_id] = OBJECT_ID(r.[value])
       ORDER BY CAST(r.[key] AS int)`,
      { names: JSON.stringify(names) },
    );
    const [first] = rows;
    if (first === undefined) throw new Error('The database has no epoch');
    const found = rows.every(({ identity }) => typeof identity === 'string')
      ? Object.fromEntries(
          rows.map(({ name, identity }) => [String(name), String(identity)]),
        )
      : null;
    return {
      found,
      epoch: String(first.epoch),
      minValid: Number(first.min_valid),
      newest: Number(first.newest),
    };
  }
}

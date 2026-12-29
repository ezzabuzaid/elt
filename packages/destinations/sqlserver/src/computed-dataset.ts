import { hash } from 'node:crypto';

import { Lock } from '@zukhruf/async';
import { CheckpointStore } from '@zukhruf/checkpoint';
import { SqlServerDatabase } from '@zukhruf/database/sqlserver';
import type { MssqlDataSource } from '@zukhruf/sql/mssql';
import {
  type SqlServerQueryable,
  SqlServerTableDoesNotExistError,
} from '@zukhruf/sql/sqlserver';

import {
  type Claim,
  type ConnectionCopy,
  DerivedDataset,
  type FailureType,
  type LoadedRow,
  type OutputRow,
  type PipelineClock,
  type PreparedOutputs,
  type Reads,
  type RefreshTrigger,
  type Rule,
  type RuleColumns,
  type StoredOutput,
  type TableOutputRow,
  TableRule,
  computedColumns,
  computedDefinition,
  knownReads,
  refreshComputed,
  refuseTakenColumns,
  reservedColumns,
  reusedRow,
} from '@eltjs/elt';

import { SqlServerChangeLog } from './sql-server-change-log.ts';
import { refreshDependents } from './sql-server-dependents.ts';
import { SqlServerDerivedStatus } from './sql-server-derived-status.ts';
import { TargetDescriptions } from './sql-server-descriptions.ts';
import {
  SqlServerDestination,
  openDatasetLoad,
  sameDatabase,
} from './sql-server-destination.ts';
import { storedColumns } from './sql-server-fit.ts';
import { TargetHistory, rowHash } from './sql-server-history.ts';
import { identifiers, quote, rawTable } from './sql-server-identifiers.ts';
import { type SqlServerIndex, TableIndexes } from './sql-server-indexes.ts';
import { holdClaim } from './sql-server-lineage.ts';
import type { SqlServerLoad } from './sql-server-load.ts';
import { expireBefore } from './sql-server-numbering.ts';
import { SqlServerPartsTable } from './sql-server-parts-table.ts';
import { TargetReaderView } from './sql-server-reader-view.ts';
import { relations } from './sql-server-relations.ts';
import {
  type Declared,
  batchValue,
  keyHash,
  ruleBatchType,
  ruleColumnType,
  ruleSelected,
  ruleStored,
  storedRuleValues,
  storedValue,
} from './sql-server-rule-columns.ts';
import {
  inMarts,
  inWarehouse,
  marts,
  warehouse,
} from './sql-server-schemas.ts';
import { forgetShapes } from './sql-server-shapes.ts';
import { recordSkipped } from './sql-server-skipped.ts';
import type { SqlServerTable } from './sql-server-table.ts';
import { View, made } from './view.ts';

// The columns of each table of the dataset that the destination writes for
// itself beside the rule's: the row number, its clustered key (ADR 0003),
// and the key hash, which is unique (ADR 0004).
const ownColumns = ['_elt_row', '_elt_key_hash'];

// A table of the dataset as its declaration makes it, with its history and
// the view readers query.
type DeclaredTable = Pick<
  SqlServerPartsTable,
  'raw' | 'table' | 'declared' | 'statement' | 'history' | 'view' | 'indexes'
>;

// Reads the rows that a refresh reuses of the stored rows of keys, in the
// transaction that prepares the outputs.
type Reused<Row> = (
  connection: SqlServerQueryable,
  stored: ReadonlyMap<string, StoredOutput>,
  keys: readonly string[],
) => Promise<ReadonlyMap<string, Row>>;

// A relation of from as a refresh reads it: a view before the dataset, which
// keeps no log of its changes, or a table a copy loads, read through its
// reader view, whose raw table and history are its log.
type InputRelation = ViewInput | TableInput;
type ViewInput = { readonly kind: 'view'; readonly reader: string };
type TableInput = {
  readonly kind: 'table';
  readonly reader: string;
  readonly raw: string;
  readonly history: string;
};

// Data computed on write from what the pipeline's copies load into one SQL
// Server database, as in elt-postgresql: a rule makes one output row for each
// input, such as the vector of each passage. The pipeline refreshes it as its
// copies commit, through refreshComputed of elt. Readers query the view
// marts.<name>, over the table raw_<name> in _warehouse, which a refresh
// makes again when its declaration changes, since it is rebuilt from the
// inputs. Each transaction of a refresh that changes a row is a numbered
// commit, each row names the commit that last wrote it, and the history
// keeps each row that a commit replaced or removed, so the view reads as of a
// position as the copies' reader views do.
// A table rule gives many parts for one input: the dataset keeps one output
// row for each key in raw_<name>, with no rule column, and its parts in
// raw_<name>_parts, which readers query through marts.<name>_parts. The
// commit that writes an output row writes its parts, and the two tables are
// one declaration, so a change to either makes both again.
// Each table has the nonclustered indexes that its declaration names:
// indexes for the raw table, and partIndexes for the parts table of a table
// rule. A vector index has no reader on a table of _warehouse (ADR 0014), so
// neither list takes one. Each refresh
// makes or drops the difference in place, before it writes a row (ADR 0013).
// A refresh selects only the columns the rule reads. When from holds only
// tables, it gives refreshComputed of elt the change log of its inputs (ADR
// 0021), and keeps its position in the database's checkpoint store.
export class ComputedDataset<Input> extends DerivedDataset<SqlServerTable> {
  readonly name: string;
  // The database the dataset lives in.
  readonly into: SqlServerDestination;
  readonly #from: readonly (SqlServerTable | View)[];
  readonly #compute:
    | { readonly rule: Rule<Input, RuleColumns, readonly string[]> }
    | {
        readonly rule: TableRule<
          Input,
          RuleColumns,
          RuleColumns,
          readonly string[]
        >;
        readonly parts: SqlServerPartsTable;
      };
  // The rule columns of an output row: none for a table rule, whose columns
  // are the parts'.
  readonly #ruleColumns: RuleColumns;
  readonly #output: DeclaredTable;
  // The SHA-256 of what the dataset declares of its tables, their views and
  // indexes: the stream of its position, so a changed declaration starts
  // with none.
  readonly #declaration: string;

  constructor({
    into,
    name,
    description,
    from,
    compute,
    indexes = [],
    partIndexes = [],
  }: {
    into: SqlServerDestination;
    name: string;
    description: string;
    from: readonly (SqlServerTable | View)[];
    indexes?: readonly SqlServerIndex[];
  } & (
    | {
        compute: Rule<Input, RuleColumns, readonly string[]>;
        partIndexes?: never;
      }
    | {
        compute: TableRule<Input, RuleColumns, RuleColumns, readonly string[]>;
        partIndexes?: readonly SqlServerIndex[];
      }
  )) {
    super();
    this.name = name;
    this.into = into;
    this.#from = Object.freeze([...from]);
    refuseTakenColumns({
      dataset: name,
      rule: compute,
      reserved: [...reservedColumns(compute), ...ownColumns],
      key: (column) => identifiers.key(column),
    });
    this.#compute =
      compute instanceof TableRule
        ? {
            rule: compute,
            parts: new SqlServerPartsTable({
              dataset: name,
              description,
              rule: compute,
              indexes: partIndexes,
            }),
          }
        : { rule: compute };
    this.#ruleColumns = compute instanceof TableRule ? {} : compute.output;
    const raw = rawTable(name);
    const table = inWarehouse(raw);
    const declared: readonly Declared[] = Object.freeze([
      { name: '_elt_row', type: 'bigint', required: true },
      { name: compute.key.name, type: 'nvarchar(max)', required: true },
      ...Object.keys(computedColumns).map((column) => ({
        name: column,
        type: 'nvarchar(max)',
        required: column !== 'error',
      })),
      ...Object.entries(this.#ruleColumns).map(([column, rule]) => ({
        name: column,
        type: ruleColumnType(column, rule),
        required: false,
      })),
      { name: 'committed_in', type: 'bigint', required: true },
      { name: '_elt_row_hash', type: 'binary(32)', required: true },
      { name: '_elt_key_hash', type: 'binary(32)', required: true },
    ]);
    const columns = declared
      .slice(1)
      .map(
        ({ name, type, required }) =>
          `${quote(name)} ${type} ${required ? 'NOT NULL' : 'NULL'}`,
      );
    const history = new TargetHistory(table);
    this.#output = Object.freeze({
      raw,
      table,
      declared,
      statement: `CREATE TABLE ${table} ([_elt_row] bigint IDENTITY(1, 1) NOT NULL PRIMARY KEY CLUSTERED, ${columns.join(', ')}, CHECK ([status] IN (N'computed', N'empty', N'failed')));
      CREATE UNIQUE INDEX [key_hash] ON ${table} ([_elt_key_hash]);`,
      history,
      indexes: new TableIndexes({
        owner: `Computed dataset ${name}`,
        table,
        columns: declared,
        indexes,
      }),
      view: new TargetReaderView(
        name,
        table,
        history.qualifiedName,
        this.#columns,
        new TargetDescriptions(description, {
          [compute.key.name]: compute.key.description,
          ...computedColumns,
          ...Object.fromEntries(
            Object.entries(this.#ruleColumns).map(
              ([column, { description }]) => [column, description],
            ),
          ),
        }),
      ),
    });
    this.#declaration = hash(
      'sha256',
      JSON.stringify({
        tables: this.#tables.map(({ statement }) => statement),
        description,
        key: compute.key,
        columns:
          compute instanceof TableRule
            ? { ...compute.output, ...compute.place }
            : compute.output,
        indexes,
        partIndexes,
      }),
    );
    Object.freeze(this);
  }

  // The view readers query, which a View after the dataset waits for.
  get qualifiedName(): string {
    return `${marts}.${this.name}`;
  }

  // The relations that a refresh makes for readers and for a View after the
  // dataset, which waits while they are not there.
  get relations(): readonly string[] {
    return [
      this.qualifiedName,
      `${warehouse}.${this.#output.raw}`,
      ...('parts' in this.#compute ? this.#compute.parts.names : []),
    ];
  }

  // The key, the engine columns and the rule's, which readers see and the
  // row hash counts.
  get #columns(): string[] {
    return [
      this.#compute.rule.key.name,
      ...Object.keys(computedColumns),
      ...Object.keys(this.#ruleColumns),
    ];
  }

  // The tables of the dataset, which one declaration makes.
  get #tables(): readonly DeclaredTable[] {
    return 'parts' in this.#compute
      ? [this.#output, this.#compute.parts]
      : [this.#output];
  }

  override validate({
    copies,
  }: {
    readonly copies: readonly ConnectionCopy<SqlServerTable>[];
  }): void {
    for (const target of this.#from)
      if (!(target instanceof View) && !this.#loads(copies, target))
        throw new TypeError(
          `Computed dataset ${this.name} reads ${target.name}, which no copy of the pipeline loads into its database`,
        );
    const relations = made(copies, this.into);
    for (const relation of this.relations)
      if (relations.has(identifiers.key(relation)))
        throw new TypeError(
          `Computed dataset ${this.name} needs ${relation}, which a copy of the pipeline makes`,
        );
  }

  // The views of from; a copy makes each table of it.
  override async reads({
    among,
  }: {
    readonly among: readonly DerivedDataset<SqlServerTable>[];
  }): Promise<Reads<SqlServerTable>> {
    return knownReads({
      into: this.into,
      inputs: this.#from.filter((target) => target instanceof View),
      tables: this.#from
        .filter((target) => !(target instanceof View))
        .map((table) => `${marts}.${table.name}`),
      among,
      sameStore: sameDatabase,
      key: (name) => identifiers.key(name),
    });
  }

  override async skip({
    by,
    claim,
    clock,
  }: {
    readonly by: string;
    readonly claim: Claim;
    readonly clock: PipelineClock;
  }): Promise<void> {
    await recordSkipped(this.into, {
      dataset: this.qualifiedName,
      kind: 'computed',
      by,
      claim,
      clock,
    });
  }

  override definition(): Promise<string> {
    return computedDefinition({
      from: this.#from.map(({ name }) => identifiers.key(name)),
      rule: this.#compute.rule,
    });
  }

  override failureType(error: unknown): FailureType {
    return this.into.failureType(error);
  }

  override async refresh({
    clock,
    signal,
    trigger,
  }: {
    readonly copies: readonly ConnectionCopy<SqlServerTable>[];
    readonly clock: PipelineClock;
    readonly signal?: AbortSignal;
    readonly trigger: RefreshTrigger;
  }): Promise<void> {
    // Open from the start, so it closes a refresh that a process ended; with
    // no commit it is no span, and leaves the positions as they are.
    await using load = await openDatasetLoad(this.into, {
      dataset: this.name,
      claim: trigger.claim,
      clock,
    });
    const status = new SqlServerDerivedStatus(
      load.dataSource,
      this.qualifiedName,
      'computed',
      clock,
      trigger.claim,
    );
    const inputs = this.#inputRelations;
    const tables = inputs.filter(
      (input): input is TableInput => input.kind === 'table',
    );
    // A view keeps no log of its changes, so it is read at every refresh.
    const log =
      tables.length < inputs.length
        ? null
        : new SqlServerChangeLog({
            dataset: this.name,
            declaration: this.#declaration,
            store: new CheckpointStore(
              new SqlServerDatabase(load.dataSource, { schema: warehouse }),
            ),
            load,
            claim: trigger.claim,
            tables,
            outputs: this.#outputRelations,
            output: this.#output.table,
          });
    await this.#compare(load, status, { inputs, log, trigger, signal });
  }

  // Refreshes the outputs, as the kind of the rule gives the rows that a
  // refresh reuses: the values of a Rule's row, or the parts of a
  // TableRule's.
  async #compare(
    load: SqlServerLoad,
    status: SqlServerDerivedStatus,
    {
      inputs,
      log,
      trigger,
      signal,
    }: {
      readonly inputs: readonly InputRelation[];
      readonly log: SqlServerChangeLog | null;
      readonly trigger: RefreshTrigger;
      readonly signal: AbortSignal | undefined;
    },
  ): Promise<void> {
    const refresh = {
      rows: (take: (row: LoadedRow<string>) => void) =>
        this.#rows(load.dataSource, inputs, take, signal),
      status,
      trigger,
      signal,
      log,
      forget: (inputs: ReadonlyMap<string, string>) =>
        this.#forget(load, inputs, signal),
    };
    const compute = this.#compute;
    if ('parts' in compute) {
      const { rule, parts } = compute;
      await refreshComputed({
        ...refresh,
        rule,
        prepare: (keys, reuse) =>
          this.#prepare(
            load,
            trigger.claim,
            status,
            keys,
            reuse,
            signal,
            (connection, stored, ids) =>
              reusedParts(parts, connection, stored, ids),
          ),
      });
    } else
      await refreshComputed({
        ...refresh,
        rule: compute.rule,
        prepare: (keys, reuse) =>
          this.#prepare(
            load,
            trigger.claim,
            status,
            keys,
            reuse,
            signal,
            (connection, stored, ids) =>
              this.#reusedValues(connection, stored, ids),
          ),
      });
  }

  // Removes, for a clear, each row that was not made of an input of inputs,
  // with its parts, in one commit that the history keeps nothing of, and each
  // row that the history of the dataset still keeps. It expires each position
  // before that commit, as the clear of a copy does.
  async #forget(
    load: SqlServerLoad,
    inputs: ReadonlyMap<string, string>,
    signal: AbortSignal | undefined,
  ): Promise<ReadonlyMap<string, number> | null> {
    return load.dataSource.transaction(async (connection) => {
      const stored = await this.#storedTables(connection);
      const made = this.#tables.filter(
        (_, index) => stored[index]?.length !== 0,
      );
      if (made.length === 0) return null;
      // Tables of another declaration, which the next refresh makes again.
      const fits = this.#fits(stored);
      const left = new Map<string, number>();
      const gone: string[] = [];
      if (fits)
        for await (const row of connection.stream(
          `SELECT ${quote(this.#compute.rule.key.name)} AS [key], [input_hash], [status] FROM ${this.#output.table}`,
          {},
          { signal },
        )) {
          const status = String(row.status);
          if (inputs.get(String(row.key)) === row.input_hash)
            left.set(status, (left.get(status) ?? 0) + 1);
          else gone.push(keyHash(String(row.key)));
        }
      // What only an expired position reads goes first, so a history that then
      // holds a row holds one that a position still reads.
      for (const { history } of this.#tables) await history.expire(connection);
      let holds = gone.length > 0;
      for (const name of [
        ...(fits ? [] : made.map(({ table }) => table)),
        ...this.#tables.map(({ history }) => history.qualifiedName),
      ]) {
        if (holds) break;
        if ((await storedColumns(connection, name)).length === 0) continue;
        const [row] = await connection.query(
          `SELECT TOP (1) 1 AS [held] FROM ${name}`,
          {},
        );
        holds = row !== undefined;
      }
      if (!holds) return left;
      const number = await load.number(connection);
      for (const { table } of made)
        if (fits)
          await connection.query(
            `DELETE FROM ${table} WHERE [_elt_key_hash] IN (SELECT CONVERT(binary(32), [value], 2) FROM OPENJSON(@gone))`,
            { gone: JSON.stringify(gone) },
          );
        else await connection.query(`DELETE FROM ${table}`, {});
      await expireBefore(connection, number, 'clear');
      for (const { history } of this.#tables) await history.expire(connection);
      return left;
    });
  }

  // The stored columns of each table, none for one that is not there.
  async #storedTables(
    connection: SqlServerQueryable,
  ): Promise<(readonly Declared[])[]> {
    const stored: (readonly Declared[])[] = [];
    for (const { table } of this.#tables)
      stored.push(await storedColumns(connection, table));
    return stored;
  }

  // Whether stored has the columns that each table declares.
  #fits(stored: readonly (readonly Declared[])[]): boolean {
    return this.#tables.every(
      ({ declared }, index) =>
        stored[index]?.map(shape).join('\0') === declared.map(shape).join('\0'),
    );
  }

  // The relations that the declaration makes: each table, its history and
  // its view.
  get #outputRelations(): string[] {
    return this.#tables.flatMap(({ table, history, view }) => [
      table,
      history.qualifiedName,
      view.qualifiedName,
    ]);
  }

  // Brings the tables to their declaration, reads the rows of the keys that
  // reuse gives, then removes the rows whose key has no input, with their
  // parts, and gives the output table to write. Each transaction takes the
  // number of its commit at its first change, so one that changes no row
  // takes none. The transactions of the calls take turns, so two commits of
  // one refresh never merge into the output table at once. reused reads the rows that a refresh reuses of the stored
  // rows of some keys.
  async #prepare<Row extends OutputRow | TableOutputRow>(
    load: SqlServerLoad,
    claim: Claim,
    status: SqlServerDerivedStatus,
    keys: ReadonlySet<string>,
    reuse: (stored: ReadonlyMap<string, StoredOutput>) => ReadonlySet<string>,
    signal: AbortSignal | undefined,
    reused: Reused<Row>,
  ): Promise<PreparedOutputs<Row>> {
    const { table, history } = this.#output;
    const parts = 'parts' in this.#compute ? this.#compute.parts : undefined;
    const commits = (connection: SqlServerQueryable) => {
      let number: Promise<number> | undefined;
      return () => (number ??= load.number(connection));
    };
    const kept = await load.dataSource.transaction(async (connection) => {
      await holdClaim(connection, claim, this.qualifiedName);
      const commit = commits(connection);
      await this.#declare(connection, commit);
      const rows = new Map<string, StoredOutput>();
      for await (const row of connection.stream(
        `SELECT ${quote(this.#compute.rule.key.name)} AS [key], [input_hash], [rule], [status], [committed_in] FROM ${table}`,
        {},
        { signal },
      ))
        rows.set(String(row.key), {
          inputHash: String(row.input_hash),
          rule: String(row.rule),
          status: String(row.status),
          committedIn: Number(row.committed_in),
        });
      const taken = await reused(connection, rows, [...reuse(rows)]);
      const gone = [...rows.keys()]
        .filter((key) => !keys.has(key))
        .map(keyHash);
      if (gone.length > 0) {
        await history.remove(
          connection,
          await commit(),
          table,
          '[_elt_key_hash] IN (SELECT CONVERT(binary(32), [value], 2) FROM OPENJSON(@gone))',
          { gone: JSON.stringify(gone) },
        );
        await parts?.remove(connection, await commit(), gone);
      }
      for (const declared of this.#tables)
        await declared.history.expire(connection);
      return taken;
    });
    for (const { indexes } of this.#tables)
      await indexes.reconcile(load.dataSource);
    const turns = new Lock();
    const settle = (
      work: (
        connection: SqlServerQueryable,
        commit: () => Promise<number>,
      ) => Promise<void>,
    ) =>
      turns.run(
        () =>
          load.dataSource.transaction(async (connection) => {
            await holdClaim(connection, claim, this.qualifiedName);
            await work(connection, commits(connection));
          }),
        { signal },
      );
    return {
      reused: kept,
      // The rows go in the one MERGE that #write sends for many rows.
      storeAll: async (outputs) => {
        if (outputs.length === 0) return;
        await settle((connection, commit) =>
          this.#write(connection, commit, outputs),
        );
      },
      settle: (outputs, settled) =>
        settle(async (connection, commit) => {
          await this.#write(connection, commit, outputs);
          await status.settled(connection, settled);
        }),
      counts: async () =>
        new Map(
          (
            await load.dataSource.query(
              `SELECT [status], COUNT(*) AS [n] FROM ${table} GROUP BY [status]`,
              {},
            )
          ).map(({ status, n }) => [String(status), Number(n)]),
        ),
      // Each column of the table holds every value of its kind that a rule
      // gives: a key and a text of any characters in NVARCHAR(MAX), the
      // safe integers of the rule in BIGINT, and a vector of its dimensions,
      // whose float32 values Vector checks. So a failed write is not the
      // fault of one row's value, short of a value past the 2 GB of a MAX
      // type.
      refused: () => null,
    };
  }

  // The stored row of each of keys of a Rule, with its values, as a refresh
  // reuses it.
  async #reusedValues(
    connection: SqlServerQueryable,
    stored: ReadonlyMap<string, StoredOutput>,
    keys: readonly string[],
  ): Promise<ReadonlyMap<string, OutputRow>> {
    const reused = new Map<string, OutputRow>();
    if (keys.length === 0) return reused;
    const name = this.#compute.rule.key.name;
    for (const values of await connection.query(
      `SELECT ${[
        quote(name),
        ...Object.entries(this.#ruleColumns).map(([column, declared]) =>
          ruleSelected(column, declared),
        ),
      ].join(', ')} FROM ${this.#output.table}
       WHERE [_elt_key_hash] IN (SELECT CONVERT(binary(32), [value], 2) FROM OPENJSON(@keys))`,
      { keys: JSON.stringify(keys.map(keyHash)) },
    )) {
      const key = String(values[name]);
      const before = stored.get(key);
      const taken =
        before === undefined
          ? null
          : reusedRow(
              { key, ...before },
              { values: storedRuleValues(this.#ruleColumns, values) },
            );
      if (taken !== null) reused.set(key, taken);
    }
    return reused;
  }

  // Writes each output row whose values differ from its stored row in the
  // commit that commit numbers, in one MERGE whose output the history keeps
  // (ADR 0005), and the parts of each row in the same commit. A row with the
  // values of its stored row keeps its commit.
  async #write(
    connection: SqlServerQueryable,
    commit: () => Promise<number>,
    outputs: readonly (OutputRow | TableOutputRow)[],
  ): Promise<void> {
    await this.#merge(connection, commit, outputs);
    if ('parts' in this.#compute)
      await this.#compute.parts.write(connection, commit, outputs);
  }

  // The MERGE of the output rows whose row hash changed.
  async #merge(
    connection: SqlServerQueryable,
    commit: () => Promise<number>,
    outputs: readonly (OutputRow | TableOutputRow)[],
  ): Promise<void> {
    const { table, history } = this.#output;
    const ruleColumns = Object.entries(this.#ruleColumns);
    const rows = outputs.map((output) => {
      const values = [
        output.key,
        output.inputHash,
        output.rule,
        output.status,
        output.error,
        ...ruleColumns.map(([column]) =>
          storedValue('values' in output ? output.values[column] : undefined),
        ),
      ];
      return {
        keyHash: keyHash(output.key),
        version: rowHash(
          this.#columns.map((name) => ({ name })),
          values,
        ),
        values,
      };
    });
    const before = new Map(
      (
        await connection.query(
          `SELECT LOWER(CONVERT(char(64), [_elt_key_hash], 2)) AS [key], LOWER(CONVERT(char(64), [_elt_row_hash], 2)) AS [version]
           FROM ${table} WHERE [_elt_key_hash] IN (SELECT CONVERT(binary(32), [value], 2) FROM OPENJSON(@keys))`,
          { keys: JSON.stringify(rows.map((row) => row.keyHash)) },
        )
      ).map(({ key, version }) => [String(key), String(version)]),
    );
    const changed = rows.filter(
      (row) => before.get(row.keyHash) !== row.version,
    );
    if (changed.length === 0) return;
    // Each column as OPENJSON reads it and as the table stores it.
    const fields = [
      ...[this.#compute.rule.key.name, ...Object.keys(computedColumns)].map(
        (name) => ({
          name,
          type: 'nvarchar(max)',
          stored: (at: string) => at,
        }),
      ),
      ...ruleColumns.map(([name, column]) => ({
        name,
        type: ruleBatchType(column),
        stored: (at: string) => ruleStored(name, column, at),
      })),
    ];
    const written = [
      ...fields.map(({ name }) => name),
      'committed_in',
      '_elt_row_hash',
      '_elt_key_hash',
    ].map(quote);
    const source = `SELECT ${[
      ...fields.map(
        ({ name, stored }, index) =>
          `${stored(`j.[v${index}]`)} AS ${quote(name)}`,
      ),
      'CAST(@committed AS bigint) AS [committed_in]',
      'CONVERT(binary(32), j.[h], 2) AS [_elt_row_hash]',
      'CONVERT(binary(32), j.[k], 2) AS [_elt_key_hash]',
    ].join(', ')} FROM OPENJSON(@batch) WITH (${[
      `[k] char(64) '$[0]'`,
      `[h] char(64) '$[1]'`,
      ...fields.map(
        ({ type }, index) => `[v${index}] ${type} '$[${index + 2}]'`,
      ),
    ].join(', ')}) AS j`;
    const committed = await commit();
    await history.keep(
      connection,
      committed,
      table,
      `MERGE ${table} AS t USING (${source}) AS s ON t.[_elt_key_hash] = s.[_elt_key_hash]
       WHEN MATCHED THEN UPDATE SET ${written.map((column) => `t.${column} = s.${column}`).join(', ')}
       WHEN NOT MATCHED THEN INSERT (${written.join(', ')}) VALUES (${written.map((column) => `s.${column}`).join(', ')})
       OUTPUT deleted.*`,
      {
        committed: String(committed),
        batch: JSON.stringify(
          changed.map((row) => [
            row.keyHash,
            row.version,
            ...row.values.map(batchValue),
          ]),
        ),
      },
    );
  }

  // Makes a table, whose raw name a copy that the host removed can have had:
  // the shapes of the nested columns of that copy go.
  async #make(
    connection: SqlServerQueryable,
    { raw, statement }: DeclaredTable,
  ): Promise<void> {
    await connection.query(statement, {});
    await forgetShapes(connection, raw);
  }

  // Makes the tables, their histories and their views, or makes every table
  // again when the stored columns of one differ from its declaration, in a
  // commit: the history of each keeps each row of its old table and takes the
  // new shape, and the views over the old tables read the new ones (ADR
  // 0006). A column whose type changes in a way that a history cannot follow,
  // such as a vector of other dimensions, expires each position before the
  // commit, which only the rows of the old history read.
  async #declare(
    connection: SqlServerQueryable,
    commit: () => Promise<number>,
  ): Promise<void> {
    const tables = this.#tables;
    const stored = await this.#storedTables(connection);
    const missing = stored.every((columns) => columns.length === 0);
    if (missing || this.#fits(stored)) {
      for (const declaredTable of tables) {
        const { table, history, view } = declaredTable;
        if (missing) await this.#make(connection, declaredTable);
        await history.create(connection, table);
        await view.describe(connection);
      }
      return;
    }
    const committedIn = await commit();
    await refreshDependents(
      connection,
      {
        roots: tables.flatMap(({ table, history, view }) => [
          table,
          history.qualifiedName,
          view.qualifiedName,
        ]),
        views: tables.map(({ view }) => view.qualifiedName),
        changed: tables.map(({ table }) => table).join(' and '),
      },
      async () => {
        for (const [index, { table, history }] of tables.entries()) {
          if (stored[index]?.length === 0) continue;
          await history.create(connection, table);
          await history.keep(
            connection,
            committedIn,
            table,
            `SELECT * FROM ${table}`,
            {},
          );
          await connection.query(`DROP TABLE ${table}`, {});
        }
        for (const declaredTable of tables) {
          const { table, history, view } = declaredTable;
          await this.#make(connection, declaredTable);
          if ((await history.follow(connection, table)) === 'retyped')
            await expireBefore(connection, committedIn, 'type');
          await history.create(connection, table);
          await view.replace(connection);
        }
      },
    );
  }

  // Gives take the rows of each relation of from, as the server sends them:
  // what a copy into the database loaded, which validate checked, through its
  // reader view, or what a view before this dataset gives (ADR 0051 of
  // @eltjs/elt). Each relation gives only the columns the rule reads that it
  // has, so a row reads as the whole row would.
  // false while a relation is not there: its copy did not load it yet, a
  // person dropped it, or it is a view that waits. The dataset then waits
  // with what it made, as a view waits. Read as no rows, it would delete
  // every output, and the next refresh would pay the rule for each again.
  // The catalog gives the columns of each relation; the read itself tells
  // that a relation is gone.
  async #rows(
    connection: MssqlDataSource,
    from: readonly InputRelation[],
    take: (row: LoadedRow<string>) => void,
    signal: AbortSignal | undefined,
  ): Promise<boolean> {
    const rule = this.#compute.rule;
    const found = await relations(
      connection,
      from.map(({ reader }) => reader),
      { signal },
    );
    for (const relation of from) {
      const reader = found.get(relation.reader);
      if (
        reader === undefined ||
        reader.identity === null ||
        !(await streamRows(connection, relation.reader, {
          columns: reader.columns,
          reads: rule.reads,
          take,
          signal,
        }))
      )
        return false;
    }
    return true;
  }

  // The relations of from: each view, and each table that a copy loads into
  // the database, which validate checked.
  get #inputRelations(): InputRelation[] {
    return this.#from.map((target): InputRelation => {
      const reader = inMarts(target.name);
      if (target instanceof View) return { kind: 'view', reader };
      const raw = inWarehouse(target.raw);
      return {
        kind: 'table',
        reader,
        raw,
        history: new TargetHistory(raw).qualifiedName,
      };
    });
  }

  // Whether a copy of the pipeline loads target into the database of the
  // dataset.
  #loads(
    copies: readonly ConnectionCopy<SqlServerTable>[],
    target: SqlServerTable,
  ): boolean {
    return copies.some(
      ({ connection, copy }) =>
        sameDatabase(connection.destination, this.into) && copy.to === target,
    );
  }
}

const shape = ({ name, type, required }: Declared) =>
  `${name} ${type} ${String(required)}`;

// The stored row of each of keys of a TableRule, with its parts, as a
// refresh reuses it.
async function reusedParts(
  parts: SqlServerPartsTable,
  connection: SqlServerQueryable,
  stored: ReadonlyMap<string, StoredOutput>,
  keys: readonly string[],
): Promise<ReadonlyMap<string, TableOutputRow>> {
  const reused = new Map<string, TableOutputRow>();
  if (keys.length === 0) return reused;
  const read = await parts.read(connection, keys);
  for (const key of keys) {
    const before = stored.get(key);
    const taken =
      before === undefined
        ? null
        : reusedRow({ key, ...before }, { parts: read.get(key) ?? [] });
    if (taken !== null) reused.set(key, taken);
  }
  return reused;
}

// Gives take each row of reader, of its columns that the rule reads, as the
// server sends it. T-SQL selects at least one column, so a reader with none of
// the rule's gives each of its rows as one with no column. false when reader
// is gone: a person dropped it after the catalog gave its columns, and the
// read fails with Invalid object name (208).
async function streamRows(
  connection: MssqlDataSource,
  reader: string,
  {
    columns,
    reads,
    take,
    signal,
  }: {
    readonly columns: readonly string[];
    readonly reads: readonly string[];
    readonly take: (row: LoadedRow<string>) => void;
    readonly signal: AbortSignal | undefined;
  },
): Promise<boolean> {
  const selected = reads
    .filter((column) => columns.includes(column))
    .map(quote);
  try {
    if (selected.length === 0)
      for await (const _ of connection.stream(
        `SELECT 1 AS [_] FROM ${reader}`,
        {},
        { signal },
      ))
        take({});
    else
      for await (const row of connection.stream(
        `SELECT ${selected.join(', ')} FROM ${reader}`,
        {},
        { signal },
      ))
        take(row);
    return true;
  } catch (error) {
    if (error instanceof SqlServerTableDoesNotExistError) return false;
    throw error;
  }
}

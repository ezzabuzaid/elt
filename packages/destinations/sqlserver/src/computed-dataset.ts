import { hash } from 'node:crypto';
import { isDeepStrictEqual } from 'node:util';

import { Lock } from '@zukhruf/async';
import { CheckpointFencedError, ConsumerGroup } from '@zukhruf/checkpoint';
import { SqlServerCheckpointStore } from '@zukhruf/checkpoint/sqlserver';

import {
  type Connection,
  DerivedDataset,
  type FailureType,
  type OutputRow,
  type PipelineClock,
  type PreparedOutputs,
  type RefreshTrigger,
  type Rule,
  type RuleColumns,
  type StoredOutput,
  type TableOutputRow,
  TableRule,
  computedColumns,
  refreshComputed,
  refuseTakenColumns,
  reservedColumns,
  reusedRow,
} from '@eltjs/elt';
import type { SqlServerConnection } from '@eltjs/sdk-microsoft-sql-server';

import {
  type ComputedPosition,
  computedPosition,
} from './computed-position.ts';
import { checkpointSession } from './sql-server-checkpoint-session.ts';
import { refreshDependents } from './sql-server-dependents.ts';
import { SqlServerDerivedStatus } from './sql-server-derived-status.ts';
import { TargetDescriptions } from './sql-server-descriptions.ts';
import {
  SqlServerDestination,
  database,
  sameDatabase,
} from './sql-server-destination.ts';
import { storedColumns } from './sql-server-fit.ts';
import { TargetHistory, rowHash } from './sql-server-history.ts';
import { identifiers, quote, rawTable } from './sql-server-identifiers.ts';
import { type SqlServerIndex, TableIndexes } from './sql-server-indexes.ts';
import { SqlServerLoad } from './sql-server-load.ts';
import { expireBefore, settledMark } from './sql-server-numbering.ts';
import { SqlServerPartsTable } from './sql-server-parts-table.ts';
import { TargetReaderView } from './sql-server-reader-view.ts';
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
import type { SqlServerTable } from './sql-server-table.ts';
import { epochs } from './sql-server-warehouse.ts';
import { View, made } from './view.ts';

// The columns of each table of the dataset that the destination writes for
// itself beside the rule's: the row number, its clustered key (ADR 0003),
// and the key hash, which is unique (ADR 0004).
const ownColumns = ['_elt_row', '_elt_key_hash'];

// A table of the dataset as its declaration makes it, with its history and
// the view readers query.
type DeclaredTable = Pick<
  SqlServerPartsTable,
  'table' | 'declared' | 'statement' | 'history' | 'view' | 'indexes'
>;

// Reads the rows that a refresh reuses of the stored rows of keys, in the
// transaction that prepares the outputs.
type Reused<Row> = (
  connection: SqlServerConnection,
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

// Each relation a refresh looks up, by name: its identity, or null when it
// does not exist, and its columns.
type Relations = ReadonlyMap<
  string,
  { readonly identity: string | null; readonly columns: readonly string[] }
>;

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
// tables, a refresh that ends current keeps its position in a consumer group
// of the dataset's own (ADR 0021), and the next refresh ends current at once
// while no input committed a row or replaced one since, the rule's
// fingerprint, the epoch and every relation are the same, the position is
// not before min_valid, and it is no refresh after the passes with failed
// rows to try again.
export class ComputedDataset<Input> extends DerivedDataset<SqlServerTable> {
  readonly name: string;
  // The database the dataset lives in.
  readonly into: SqlServerDestination;
  readonly #from: readonly (SqlServerTable | View)[];
  readonly #compute:
    | { readonly rule: Rule<Input, RuleColumns> }
    | {
        readonly rule: TableRule<Input, RuleColumns, RuleColumns>;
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
    | { compute: Rule<Input, RuleColumns>; partIndexes?: never }
    | {
        compute: TableRule<Input, RuleColumns, RuleColumns>;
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
    const table = inWarehouse(rawTable(name));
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

  override validate(connections: readonly Connection<SqlServerTable>[]): void {
    for (const target of this.#from)
      if (!(target instanceof View) && !this.#loads(connections, target))
        throw new TypeError(
          `Computed dataset ${this.name} reads ${target.name}, which no copy of the pipeline loads into its database`,
        );
    const relations = made(connections, this.into);
    for (const relation of [
      this.qualifiedName,
      `${warehouse}.${rawTable(this.name)}`,
      ...('parts' in this.#compute ? this.#compute.parts.names : []),
    ])
      if (relations.has(identifiers.key(relation)))
        throw new TypeError(
          `Computed dataset ${this.name} needs ${relation}, which a copy of the pipeline makes`,
        );
  }

  override failureType(error: unknown): FailureType {
    return this.into.failureType(error);
  }

  override async refresh({
    connections,
    clock,
    signal,
    trigger,
  }: {
    readonly connections: readonly Connection<SqlServerTable>[];
    readonly clock: PipelineClock;
    readonly signal?: AbortSignal;
    readonly trigger: RefreshTrigger;
  }): Promise<void> {
    // Open from the start, so it closes a refresh that a process ended; with
    // no commit it is no span, and leaves the positions as they are.
    await using load = await SqlServerLoad.open(
      this.into[database],
      { dataset: this.name },
      { clock, retention: this.into.retention },
    );
    const status = new SqlServerDerivedStatus(
      load.connection,
      this.qualifiedName,
      'computed',
      clock,
    );
    const { connection } = load;
    const inputs = this.#inputRelations;
    const tables = inputs.filter(
      (input): input is TableInput => input.kind === 'table',
    );
    // A view keeps no log of its changes, so it is read at every refresh.
    if (tables.length < inputs.length) {
      const found = await relations(
        connection,
        inputs.map(({ reader }) => reader),
      );
      await this.#compare(load, status, { inputs, found, trigger, signal });
      return;
    }
    const outputs = this.#outputRelations;
    const logged = tables.flatMap(({ raw, history }) => [raw, history]);
    const fingerprint = await this.#compute.rule.fingerprint();
    const store = await SqlServerCheckpointStore.open({
      session: checkpointSession(connection, (work) => load.transaction(work)),
      schema: warehouse,
    });
    const claimed = await new ConsumerGroup(this.name, store).claim(
      { stream: this.#declaration, partition: '0' },
      computedPosition,
    );
    const found = await relations(connection, [
      ...tables.map(({ reader }) => reader),
      ...logged,
      ...outputs,
    ]);
    const [epoch] = await connection.query(
      `SELECT [epoch], CONVERT(nvarchar(20), [min_valid]) AS [min_valid] FROM ${epochs}`,
    );
    if (epoch === undefined) throw new Error('The database has no epoch');
    const read = named(logged, found);
    const position = claimed.checkpoint?.position;
    if (
      position !== undefined &&
      position.epoch === epoch.epoch &&
      position.mark >= Number(epoch.min_valid) &&
      position.fingerprint === fingerprint &&
      read !== null &&
      isDeepStrictEqual(position.inputs, read) &&
      isDeepStrictEqual(position.outputs, named(outputs, found)) &&
      (await this.#unchanged(connection, tables, position, trigger))
    ) {
      await status.current();
      return;
    }
    const mark = await settledMark(connection);
    const compared = await this.#compare(load, status, {
      inputs,
      found,
      trigger,
      signal,
    });
    if (!compared || read === null || mark === null || signal?.aborted === true)
      return;
    const written = named(outputs, await relations(connection, outputs));
    if (written === null) return;
    try {
      await claimed.commit({
        epoch: String(epoch.epoch),
        mark,
        fingerprint,
        inputs: read,
        outputs: written,
      });
    } catch (error) {
      // A later refresh claimed the position, and keeps its own.
      if (!(error instanceof CheckpointFencedError)) throw error;
    }
  }

  // Whether no input table committed a row or replaced one since the
  // position, and a refresh after the passes finds no failed row to try
  // again, in one statement.
  async #unchanged(
    connection: SqlServerConnection,
    tables: readonly TableInput[],
    { mark }: ComputedPosition,
    trigger: RefreshTrigger,
  ): Promise<boolean> {
    const changes = [
      ...tables.map(
        ({ raw, history }) =>
          `EXISTS (SELECT 1 FROM ${raw} WHERE [committed_in] > CAST(@mark AS bigint)) OR EXISTS (SELECT 1 FROM ${history} WHERE [replaced_in] > CAST(@mark AS bigint))`,
      ),
      ...(trigger.kind === 'pass'
        ? [
            `EXISTS (SELECT 1 FROM ${this.#output.table} WHERE [status] = N'failed')`,
          ]
        : []),
    ];
    if (changes.length === 0) return true;
    const [answer] = await connection.query(
      `SELECT CASE WHEN ${changes.join(' OR ')} THEN 1 ELSE 0 END AS [changed]`,
      { mark: String(mark) },
    );
    return answer?.changed === 0;
  }

  // Compares the outputs with every input, as the kind of the rule gives the
  // rows that a refresh reuses: the values of a Rule's row, or the parts of a
  // TableRule's. Gives whether it read the inputs, which it does not while a
  // table it reads is gone.
  async #compare(
    load: SqlServerLoad,
    status: SqlServerDerivedStatus,
    {
      inputs,
      found,
      trigger,
      signal,
    }: {
      readonly inputs: readonly InputRelation[];
      readonly found: Relations;
      readonly trigger: RefreshTrigger;
      readonly signal: AbortSignal | undefined;
    },
  ): Promise<boolean> {
    let read = false;
    const refresh = {
      inputs: async () => {
        const rows = await this.#inputs(load.connection, inputs, found);
        read = rows !== null;
        return rows;
      },
      status,
      trigger,
      signal,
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
            status,
            keys,
            reuse,
            signal,
            (connection, stored, ids) =>
              this.#reusedValues(connection, stored, ids),
          ),
      });
    return read;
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
  // takes none. The load has one session, so the transactions of the calls
  // take turns. reused reads the rows that a refresh reuses of the stored
  // rows of some keys.
  async #prepare<Row extends OutputRow | TableOutputRow>(
    load: SqlServerLoad,
    status: SqlServerDerivedStatus,
    keys: ReadonlySet<string>,
    reuse: (stored: ReadonlyMap<string, StoredOutput>) => ReadonlySet<string>,
    signal: AbortSignal | undefined,
    reused: Reused<Row>,
  ): Promise<PreparedOutputs<Row>> {
    const { connection } = load;
    const { table, history } = this.#output;
    const parts = 'parts' in this.#compute ? this.#compute.parts : undefined;
    const commits = () => {
      let number: Promise<number> | undefined;
      return () => (number ??= load.number());
    };
    const kept = await load.transaction(async () => {
      const commit = commits();
      await this.#declare(connection, commit);
      const rows = new Map<string, StoredOutput>();
      for (const row of await connection.query(
        `SELECT ${quote(this.#compute.rule.key.name)} AS [key], [input_hash], [rule], [status] FROM ${table}`,
      ))
        rows.set(String(row.key), {
          inputHash: String(row.input_hash),
          rule: String(row.rule),
          status: String(row.status),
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
    for (const { indexes } of this.#tables) await indexes.reconcile(connection);
    const session = new Lock();
    const settle = (work: (commit: () => Promise<number>) => Promise<void>) =>
      session.run(() => load.transaction(() => work(commits())), { signal });
    return {
      reused: kept,
      // The rows go in the one MERGE that #write sends for many rows.
      storeAll: async (outputs) => {
        if (outputs.length === 0) return;
        await settle((commit) => this.#write(connection, commit, outputs));
      },
      settle: (outputs, settled) =>
        settle(async (commit) => {
          await this.#write(connection, commit, outputs);
          await status.settled(settled);
        }),
      counts: async () =>
        new Map(
          (
            await connection.query(
              `SELECT [status], COUNT(*) AS [n] FROM ${table} GROUP BY [status]`,
            )
          ).map(({ status, n }) => [String(status), Number(n)]),
        ),
    };
  }

  // The stored row of each of keys of a Rule, with its values, as a refresh
  // reuses it.
  async #reusedValues(
    connection: SqlServerConnection,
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
    connection: SqlServerConnection,
    commit: () => Promise<number>,
    outputs: readonly (OutputRow | TableOutputRow)[],
  ): Promise<void> {
    await this.#merge(connection, commit, outputs);
    if ('parts' in this.#compute)
      await this.#compute.parts.write(connection, commit, outputs);
  }

  // The MERGE of the output rows whose row hash changed.
  async #merge(
    connection: SqlServerConnection,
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

  // Makes the tables, their histories and their views, or makes every table
  // again when the stored columns of one differ from its declaration, in a
  // commit: the history of each keeps each row of its old table and takes the
  // new shape, and the views over the old tables read the new ones (ADR
  // 0006). A column whose type changes in a way that a history cannot follow,
  // such as a vector of other dimensions, expires each position before the
  // commit, which only the rows of the old history read.
  async #declare(
    connection: SqlServerConnection,
    commit: () => Promise<number>,
  ): Promise<void> {
    const tables = this.#tables;
    const stored: (readonly Declared[])[] = [];
    for (const { table } of tables)
      stored.push(await storedColumns(connection, { table }));
    const missing = stored.every((columns) => columns.length === 0);
    const fits = tables.every(
      ({ declared }, index) =>
        stored[index]?.map(shape).join('\0') === declared.map(shape).join('\0'),
    );
    if (missing || fits) {
      for (const { table, statement, history, view } of tables) {
        if (missing) await connection.query(statement);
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
          await connection.query(`DROP TABLE ${table}`);
        }
        for (const { table, statement, history, view } of tables) {
          await connection.query(statement);
          if ((await history.follow(connection, table)) === 'retyped')
            await expireBefore(connection, committedIn, 'type');
          await history.create(connection, table);
          await view.replace(connection);
        }
      },
    );
  }

  // Each input by key, from the rows of each relation of from that exists
  // yet, as found describes them: what a copy into the database loaded,
  // which validate checked, through its reader view, or what a view before
  // this dataset gives. A key read twice keeps its first input. Each
  // relation gives only the columns the rule reads that it has, so a row
  // reads as the whole row would.
  // null while the reader view of a copy is gone, such as one a person
  // dropped by hand: its copy makes it again, and the dataset waits with
  // what it made, as a view waits. Read as no rows, it would delete every
  // output, and the next refresh would pay the rule for each again.
  async #inputs(
    connection: SqlServerConnection,
    relations: readonly InputRelation[],
    found: Relations,
  ): Promise<Map<string, Input> | null> {
    const inputs = new Map<string, Input>();
    const rule = this.#compute.rule;
    for (const relation of relations) {
      const reader = found.get(relation.reader);
      if (reader === undefined || reader.identity === null) {
        if (relation.kind === 'view') continue;
        return null;
      }
      const selected = rule.reads
        .filter((column) => reader.columns.includes(column))
        .map(quote);
      // T-SQL selects at least one column; a relation with none of the
      // rule's gives each of its rows as one with no column.
      const rows =
        selected.length === 0
          ? (
              await connection.query(`SELECT 1 AS [_] FROM ${relation.reader}`)
            ).map(() => ({}))
          : await connection.query(
              `SELECT ${selected.join(', ')} FROM ${relation.reader}`,
            );
      for (const row of rows) {
        const read = rule.read(row);
        if (read !== null && !inputs.has(read.key))
          inputs.set(read.key, read.input);
      }
    }
    return inputs;
  }

  // The relations of from that a refresh reads: each view, and each table
  // that a copy loads into the database, which validate checked.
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
    connections: readonly Connection<SqlServerTable>[],
    target: SqlServerTable,
  ): boolean {
    return connections.some(
      ({ destination, steps }) =>
        sameDatabase(destination, this.into) &&
        steps.some(({ to }) => to === target),
    );
  }
}

const shape = ({ name, type, required }: Declared) =>
  `${name} ${type} ${required}`;

// The identity and the columns of each of names, in one statement. The
// identity is the object_id and the create_date of the relation, which one
// dropped and made again does not keep.
async function relations(
  connection: SqlServerConnection,
  names: readonly string[],
): Promise<Relations> {
  const found = new Map<
    string,
    { readonly identity: string | null; readonly columns: string[] }
  >();
  for (const row of await connection.query(
    `SELECT r.[value] AS [name], IIF(o.[object_id] IS NULL, NULL, CONCAT(o.[object_id], N' ', CONVERT(nvarchar(30), o.[create_date], 126))) AS [identity], c.[name] AS [column]
     FROM OPENJSON(@names) AS r
     LEFT JOIN sys.objects AS o ON o.[object_id] = OBJECT_ID(r.[value])
     LEFT JOIN sys.columns AS c ON c.[object_id] = o.[object_id]
     ORDER BY CAST(r.[key] AS int), c.[column_id]`,
    { names: JSON.stringify(names) },
  )) {
    const name = String(row.name);
    const relation = found.get(name) ?? {
      identity: row.identity === null ? null : String(row.identity),
      columns: [],
    };
    if (row.column !== null) relation.columns.push(String(row.column));
    found.set(name, relation);
  }
  return found;
}

// The identity of each of names, or null when one of them does not exist.
function named(
  names: readonly string[],
  found: Relations,
): Record<string, string> | null {
  const identities: Record<string, string> = {};
  for (const name of names) {
    const identity = found.get(name)?.identity;
    if (identity === undefined || identity === null) return null;
    identities[name] = identity;
  }
  return identities;
}

// The stored row of each of keys of a TableRule, with its parts, as a
// refresh reuses it.
async function reusedParts(
  parts: SqlServerPartsTable,
  connection: SqlServerConnection,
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

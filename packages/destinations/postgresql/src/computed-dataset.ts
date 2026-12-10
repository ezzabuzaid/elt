import { hash } from 'node:crypto';
import { isDeepStrictEqual } from 'node:util';

import { Lock } from '@zukhruf/async';
import { CheckpointFencedError, ConsumerGroup } from '@zukhruf/checkpoint';
import { PostgresCheckpointStore } from '@zukhruf/checkpoint/postgres';
import postgres from 'postgres';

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

import {
  type ComputedPosition,
  computedPosition,
} from './computed-position.ts';
import { identifier, quote } from './identifier.ts';
import { checkpointSession } from './postgres-checkpoint-session.ts';
import { TargetComments } from './postgres-comments.ts';
import { rebindDependents } from './postgres-dependents.ts';
import { PostgresDerivedStatus } from './postgres-derived-status.ts';
import { PostgresDestination } from './postgres-destination.ts';
import { storedColumns } from './postgres-fit.ts';
import { TargetHistory, rowHash } from './postgres-history.ts';
import { identifiers, rawTable } from './postgres-identifiers.ts';
import { type PostgresIndex, TableIndexes } from './postgres-indexes.ts';
import { PostgresLoad, type Transaction } from './postgres-load.ts';
import { epochs, settledIn } from './postgres-numbering.ts';
import { PostgresPartsTable } from './postgres-parts-table.ts';
import { TargetReaderView } from './postgres-reader-view.ts';
import {
  ruleColumnType,
  ruleValue,
  storedRuleValues,
} from './postgres-rule-columns.ts';
import { inMarts, inWarehouse, marts, warehouse } from './postgres-schemas.ts';
import { PostgresSetupError } from './postgres-setup-error.ts';
import type { PostgresTable } from './postgres-table.ts';
import { View, made } from './view.ts';

// A table of the dataset as its declaration makes it, with its history and
// the view readers query.
// Reads the rows that a refresh reuses of the stored rows of keys, in the
// transaction that prepares the outputs.
type Reused<Row> = (
  sql: Transaction,
  stored: ReadonlyMap<string, StoredOutput>,
  keys: readonly string[],
) => Promise<ReadonlyMap<string, Row>>;

type DeclaredTable = Pick<
  PostgresPartsTable,
  'table' | 'declared' | 'statement' | 'history' | 'view'
>;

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

// Each relation a refresh looks up, by name: its oid, or null when it does
// not exist, and its columns.
type Relations = ReadonlyMap<
  string,
  { readonly oid: string | null; readonly columns: readonly string[] }
>;

// Data computed on write from what the pipeline's copies load into one
// Postgres database: a rule makes one output row for each input, such as the
// text of each stored file, as pgai's vectorizer keeps an embedding beside
// each row. The pipeline refreshes it as its copies commit; each refresh
// makes the rows whose input or rule changed and deletes the rows whose
// input is gone, and a refresh after the passes also tries failed rows
// again; the passes try each input at most once, so a failing rule is asked
// once a pass.
// A rule's failure on one input is that row's; it never fails the load.
// Readers query the view name in marts, over the table raw_<name> in
// _warehouse, which a refresh makes again when its declaration changes,
// since it is rebuilt from the inputs.
// A refresh is a load of the database: each of its transactions that changes
// a row is a numbered commit, each row names the commit that last wrote it,
// and the history keeps each row a commit replaced or removed, so the view
// reads as of a position as the copies' reader views do.
// A table rule gives many parts for one input: the dataset keeps one output
// row for each key in raw_<name>, with no rule column, and its parts in
// raw_<name>_parts, which readers query through the view <name>_parts. The
// commit that writes an output row writes its parts, and the two tables are
// one declaration, so a change to either makes both again.
// A vector column is the vector type of pgvector. The first make of a table
// with one, in a database with no type vector (SQLSTATE 42704), runs CREATE
// EXTENSION IF NOT EXISTS vector and makes the table again, unless the
// destination may not create the extension, or the server has no pgvector
// to create it from (0A000): then the dataset fails with a
// PostgresSetupError. A role that may not create it fails the dataset with
// SQLSTATE 42501; both are of failure type config.
// indexes declares the indexes of raw_<name>, which each refresh brings in
// place, in the transaction that makes the tables (elt-sqlserver ADR 0013).
// A refresh selects only the columns the rule reads. When from holds only
// tables, a refresh that ends current keeps its position in a consumer group
// of the dataset's own (ADR 0018), and the next refresh ends current at once
// while no input committed a row or replaced one since, the rule's
// fingerprint, the epoch and every relation are the same, the position is
// not before min_valid, and it is no refresh after the passes with failed
// rows to try again.
export class ComputedDataset<Input> extends DerivedDataset<PostgresTable> {
  readonly name: string;
  // The database the dataset lives in.
  readonly into: PostgresDestination;
  readonly #from: readonly (PostgresTable | View)[];
  readonly #compute:
    | { readonly rule: Rule<Input, RuleColumns> }
    | {
        readonly rule: TableRule<Input, RuleColumns, RuleColumns>;
        readonly parts: PostgresPartsTable;
      };
  readonly #table: string;
  readonly #output: DeclaredTable;
  // The rule columns of an output row: none for a table rule, whose columns
  // are the parts'.
  readonly #ruleColumns: RuleColumns;
  readonly #indexes: TableIndexes;
  // Whether a table of the dataset has a vector column, so a missing type
  // is the type vector of pgvector.
  readonly #vectors: boolean;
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
  }: {
    into: PostgresDestination;
    name: string;
    description: string;
    from: readonly (PostgresTable | View)[];
    compute:
      Rule<Input, RuleColumns> | TableRule<Input, RuleColumns, RuleColumns>;
    indexes?: readonly PostgresIndex[];
  }) {
    super();
    this.name = identifier(name, 'computed dataset name');
    this.into = into;
    this.#from = Object.freeze([...from]);
    this.#compute =
      compute instanceof TableRule
        ? {
            rule: compute,
            parts: new PostgresPartsTable({
              dataset: name,
              description,
              rule: compute,
            }),
          }
        : { rule: compute };
    this.#ruleColumns = compute instanceof TableRule ? {} : compute.output;
    this.#table = rawTable(this.name);
    const keyName = identifier(compute.key.name, 'rule key name');
    // A name Postgres cannot hold is refused before it is compared.
    refuseTakenColumns({
      dataset: name,
      rule: compute,
      reserved: reservedColumns(compute),
      key: (column) => identifiers.key(identifier(column, 'rule column name')),
    });
    const declared = Object.freeze([
      {
        name: keyName,
        type: 'text',
        constraint: ' PRIMARY KEY',
      },
      ...Object.keys(computedColumns).map((column) => ({
        name: column,
        type: 'text',
        constraint: column === 'error' ? '' : ' NOT NULL',
      })),
      ...Object.entries(this.#ruleColumns).map(([column, declared]) => ({
        name: column,
        type: ruleColumnType(declared),
        constraint: '',
      })),
      { name: 'committed_in', type: 'integer', constraint: ' NOT NULL' },
      { name: '_elt_row_hash', type: 'text', constraint: ' NOT NULL' },
    ]);
    const table = inWarehouse(this.#table);
    this.#indexes = new TableIndexes({
      dataset: name,
      table,
      columns: declared,
      indexes,
    });
    this.#vectors = Object.values(
      compute instanceof TableRule
        ? { ...compute.output, ...compute.place }
        : compute.output,
    ).some(({ type }) => type === 'vector');
    const history = new TargetHistory(table);
    this.#output = Object.freeze({
      table,
      declared,
      statement: `CREATE TABLE ${table} (${declared
        .map(
          ({ name, type, constraint }) => `${quote(name)} ${type}${constraint}`,
        )
        .join(', ')}, CHECK ("status" IN ('computed', 'empty', 'failed')))`,
      history,
      view: new TargetReaderView(
        this.name,
        table,
        history.qualifiedName,
        this.#columns,
        new TargetComments(description, {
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
      }),
    );
    Object.freeze(this);
  }

  // The view readers query.
  get qualifiedName(): string {
    return `${marts}.${this.name}`;
  }

  // The key, the engine columns and the rule's, which readers see.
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

  override validate(connections: readonly Connection<PostgresTable>[]): void {
    for (const target of this.#from)
      if (
        !(target instanceof View) &&
        this.#source(connections, target) === undefined
      )
        throw new TypeError(
          `Computed dataset ${this.name} reads ${target.name}, which no copy of the pipeline loads`,
        );
    const relations = made(connections, this.into);
    for (const relation of [
      this.qualifiedName,
      `${warehouse}.${this.#table}`,
      ...('parts' in this.#compute ? this.#compute.parts.names : []),
    ])
      if (relations.has(relation))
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
    readonly connections: readonly Connection<PostgresTable>[];
    readonly clock: PipelineClock;
    readonly signal?: AbortSignal;
    readonly trigger: RefreshTrigger;
  }): Promise<void> {
    // Open from the start, so it closes a refresh that a process ended; with
    // no commit it is no span, and leaves the positions as they are.
    await using load = await PostgresLoad.open(
      this.into.url,
      { dataset: this.name },
      { clock, retention: this.into.retention },
    );
    const status = new PostgresDerivedStatus(
      load.sql,
      this.qualifiedName,
      'computed',
      clock,
    );
    const inputs = this.#inputRelations(connections);
    const tables = inputs.filter(
      (input): input is TableInput => input.kind === 'table',
    );
    // A view keeps no log of its changes, so it is read at every refresh.
    if (tables.length < inputs.length) {
      const found = await relations(
        load.sql,
        inputs.map(({ reader }) => reader),
      );
      await this.#compare(load, status, { inputs, found, trigger, signal });
      return;
    }
    const outputs = this.#outputRelations;
    const logged = tables.flatMap(({ raw, history }) => [raw, history]);
    const [store, fingerprint] = await Promise.all([
      PostgresCheckpointStore.open({
        session: checkpointSession(load.sql, (work) => load.transaction(work)),
        schema: warehouse,
      }),
      this.#compute.rule.fingerprint(),
    ]);
    const [claimed, found, [epoch]] = await Promise.all([
      new ConsumerGroup(this.name, store).claim(
        { stream: this.#declaration, partition: '0' },
        computedPosition,
      ),
      relations(load.sql, [
        ...tables.map(({ reader }) => reader),
        ...logged,
        ...outputs,
      ]),
      load.sql.unsafe<{ epoch: string; min_valid: number }[]>(
        `SELECT "epoch", "min_valid" FROM ${epochs}`,
      ),
    ]);
    if (epoch === undefined) throw new Error('The database has no epoch');
    const read = oids(logged, found);
    const position = claimed.checkpoint?.position;
    if (
      position !== undefined &&
      position.epoch === epoch.epoch &&
      position.mark >= epoch.min_valid &&
      position.fingerprint === fingerprint &&
      read !== null &&
      isDeepStrictEqual(position.inputs, read) &&
      isDeepStrictEqual(position.outputs, oids(outputs, found)) &&
      (await this.#unchanged(load.sql, tables, position, trigger))
    ) {
      await status.current();
      return;
    }
    const mark = await load.transaction((sql) => settledIn(sql));
    const compared = await this.#compare(load, status, {
      inputs,
      found,
      trigger,
      signal,
    });
    if (!compared || read === null || signal?.aborted === true) return;
    const written = oids(outputs, await relations(load.sql, outputs));
    if (written === null) return;
    try {
      await claimed.commit({
        epoch: epoch.epoch,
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
  // again. Each statement goes out without a wait for the one before.
  async #unchanged(
    sql: Transaction,
    tables: readonly TableInput[],
    { mark }: ComputedPosition,
    trigger: RefreshTrigger,
  ): Promise<boolean> {
    const since = String(Math.trunc(mark));
    const answers = await Promise.all([
      ...tables.map(({ raw, history }) =>
        sql.unsafe<{ changed: boolean }[]>(
          `SELECT EXISTS (SELECT 1 FROM ${raw} WHERE "committed_in" > ${since}) OR EXISTS (SELECT 1 FROM ${history} WHERE "replaced_in" > ${since}) AS "changed"`,
        ),
      ),
      ...(trigger.kind === 'pass'
        ? [
            sql.unsafe<{ changed: boolean }[]>(
              `SELECT EXISTS (SELECT 1 FROM ${this.#output.table} WHERE "status" = 'failed') AS "changed"`,
            ),
          ]
        : []),
    ]);
    return answers.every(([answer]) => answer?.changed === false);
  }

  // Compares the outputs with every input, as the kind of the rule gives the
  // rows that a refresh reuses: the values of a Rule's row, or the parts of a
  // TableRule's. Gives whether it read the inputs, which it does not while a
  // table it reads is gone.
  async #compare(
    load: PostgresLoad,
    status: PostgresDerivedStatus,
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
        const rows = await this.#inputs(load.sql, inputs, found);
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
          this.#prepare(load, status, keys, reuse, signal, (sql, stored, ids) =>
            reusedParts(parts, sql, stored, ids),
          ),
      });
    } else
      await refreshComputed({
        ...refresh,
        rule: compute.rule,
        prepare: (keys, reuse) =>
          this.#prepare(load, status, keys, reuse, signal, (sql, stored, ids) =>
            this.#reusedValues(sql, stored, ids),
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
  // reuse gives, then removes the rows whose key has no input, and gives the
  // output table to write. Each transaction takes the number of its commit at
  // its first change, so one that changes no row takes none. The load has one
  // session, so the commits of the calls take turns. reused reads the rows
  // that a refresh reuses of the stored rows of some keys.
  async #prepare<Row extends OutputRow | TableOutputRow>(
    load: PostgresLoad,
    status: PostgresDerivedStatus,
    keys: ReadonlySet<string>,
    reuse: (stored: ReadonlyMap<string, StoredOutput>) => ReadonlySet<string>,
    signal: AbortSignal | undefined,
    reused: Reused<Row>,
  ): Promise<PreparedOutputs<Row>> {
    const key = quote(this.#compute.rule.key.name);
    const parts = 'parts' in this.#compute ? this.#compute.parts : undefined;
    const { table, history } = this.#output;
    const commits = (sql: Transaction) => {
      let number: Promise<number> | undefined;
      return () => (number ??= load.number(sql));
    };
    const kept = await load.transaction(async (sql) => {
      const commit = commits(sql);
      await this.#declare(sql, commit);
      await this.#indexes.reconcile(sql);
      const rows = new Map<string, StoredOutput>();
      for (const row of await sql.unsafe<
        { key: string; input_hash: string; rule: string; status: string }[]
      >(`SELECT ${key} AS "key", "input_hash", "rule", "status" FROM ${table}`))
        rows.set(row.key, {
          inputHash: row.input_hash,
          rule: row.rule,
          status: row.status,
        });
      const taken = await reused(sql, rows, [...reuse(rows)]);
      const gone = [...rows.keys()].filter((id) => !keys.has(id));
      if (gone.length > 0) {
        await history.remove(
          sql,
          await commit(),
          table,
          ` WHERE "_elt_old".${key} IN (SELECT jsonb_array_elements_text($1::text::jsonb))`,
          [JSON.stringify(gone)],
        );
        await parts?.remove(sql, await commit(), gone);
      }
      for (const declared of this.#tables) await declared.history.expire(sql);
      return taken;
    });
    const written = this.#output.declared.map(({ name }) => quote(name));
    const hashed = this.#columns.map((name) => ({ name }));
    // Every column of a row but its commit, in the order of the row a write
    // hashes, each with its declared type, so jsonb_to_recordset reads each
    // value of a rule column with the input function of its type.
    const recorded = this.#output.declared.filter(
      ({ name }) => name !== 'committed_in',
    );
    const recordset = `jsonb_to_recordset($1::text::jsonb) AS "_elt_new"(${recorded
      .map(({ name, type }) => `${quote(name)} ${type}`)
      .join(', ')})`;
    const hasParts =
      parts === undefined
        ? 'false'
        : `EXISTS (SELECT 1 FROM ${parts.table} AS "_elt_part" WHERE "_elt_part".${key} = "_elt_new"."key")`;
    // Writes the rows in the commit that commit numbers: a row with the
    // values of its stored row keeps its commit, the history keeps each row
    // that a row replaces, the parts of a row are written in the same commit,
    // and a row with no parts deletes the stored parts of its key. Beside the
    // numbering, the history and the parts, one statement reads the stored
    // rows and one writes the changed rows, each with every row in one JSON
    // array, as the writer's stage INSERT takes its rows. The array goes as
    // text, the type its cast gives, so neither statement waits for a
    // Describe.
    const write = async (
      sql: Transaction,
      commit: () => Promise<number>,
      outputs: readonly (OutputRow | TableOutputRow)[],
    ) => {
      const rows = outputs.map((output) => {
        const row = [
          output.key,
          output.inputHash,
          output.rule,
          output.status,
          output.error,
          ...Object.keys(this.#ruleColumns).map((column) =>
            ruleValue('values' in output ? output.values[column] : undefined),
          ),
        ];
        const version = rowHash(hashed, row);
        const values = [...row, version];
        return {
          // The key as Postgres reads it back, which the stored rows give.
          key: output.key.toWellFormed(),
          version,
          record: Object.fromEntries(
            recorded.map(({ name }, index) => [
              name,
              jsonValue(values[index] ?? null),
            ]),
          ),
        };
      });
      const stored = await sql.unsafe<
        { key: string; changed: boolean; replaced: boolean; parted: boolean }[]
      >(
        `SELECT "_elt_new"."key", "_elt_old"."_elt_row_hash" IS DISTINCT FROM "_elt_new"."version" AS "changed", "_elt_old"."_elt_row_hash" <> "_elt_new"."version" AS "replaced", ${hasParts} AS "parted" FROM jsonb_to_recordset($1::text::jsonb) AS "_elt_new"("key" text, "version" text) LEFT JOIN ${table} AS "_elt_old" ON "_elt_old".${key} = "_elt_new"."key"`,
        [
          sql.typed(
            JSON.stringify(rows.map(({ key, version }) => ({ key, version }))),
            25,
          ),
        ],
      );
      const keys = (of: 'changed' | 'replaced' | 'parted') =>
        stored.filter((row) => row[of]).map((row) => row.key);
      const changed = new Set(keys('changed'));
      if (changed.size > 0) {
        const number = await commit();
        const replaced = keys('replaced');
        if (replaced.length > 0)
          await history.keep(
            sql,
            number,
            table,
            `FROM ${table} AS "_elt_old" WHERE "_elt_old".${key} IN (SELECT jsonb_array_elements_text($1::text::jsonb))`,
            [JSON.stringify(replaced)],
          );
        const selected = this.#output.declared.map(({ name }) =>
          name === 'committed_in'
            ? String(Math.trunc(number))
            : `"_elt_new".${quote(name)}`,
        );
        await sql.unsafe(
          `INSERT INTO ${table} (${written.join(', ')}) SELECT ${selected.join(', ')} FROM ${recordset} ON CONFLICT (${key}) DO UPDATE SET ${written
            .slice(1)
            .map((column) => `${column} = excluded.${column}`)
            .join(', ')}`,
          [
            sql.typed(
              JSON.stringify(
                rows
                  .filter((row) => changed.has(row.key))
                  .map(({ record }) => record),
              ),
              25,
            ),
          ],
        );
      }
      if (parts === undefined) return;
      for (const output of outputs)
        if ('parts' in output)
          await parts.write(sql, commit, output.key, output.parts);
      const bare = new Set(
        outputs
          .filter((output) => !('parts' in output))
          .map((output) => output.key.toWellFormed()),
      );
      const lost = keys('parted').filter((id) => bare.has(id));
      if (lost.length > 0) await parts.remove(sql, await commit(), lost);
    };
    const session = new Lock();
    const settle = (work: (sql: Transaction) => Promise<void>) =>
      session.run(() => load.transaction(work), { signal });
    return {
      reused: kept,
      storeAll: async (outputs) => {
        if (outputs.length === 0) return;
        await settle((sql) => write(sql, commits(sql), outputs));
      },
      settle: (outputs, settled) =>
        settle(async (sql) => {
          await write(sql, commits(sql), outputs);
          await status.settled(sql, settled);
        }),
      counts: async () =>
        new Map(
          (
            await load.sql.unsafe<{ status: string; n: number }[]>(
              `SELECT "status", count(*)::int AS "n" FROM ${table} GROUP BY "status"`,
            )
          ).map(({ status, n }) => [status, n]),
        ),
    };
  }

  // The stored row of each of keys of a Rule, with its values, as a refresh
  // reuses it.
  async #reusedValues(
    sql: Transaction,
    stored: ReadonlyMap<string, StoredOutput>,
    keys: readonly string[],
  ): Promise<ReadonlyMap<string, OutputRow>> {
    const reused = new Map<string, OutputRow>();
    if (keys.length === 0) return reused;
    const name = this.#compute.rule.key.name;
    for (const values of await sql.unsafe<Record<string, unknown>[]>(
      `SELECT * FROM ${this.#output.table} WHERE ${quote(name)} IN (SELECT jsonb_array_elements_text($1::text::jsonb))`,
      [JSON.stringify(keys)],
    )) {
      const id = String(values[name]);
      const before = stored.get(id);
      const taken =
        before === undefined
          ? null
          : reusedRow(
              { key: id, ...before },
              { values: storedRuleValues(this.#ruleColumns, values) },
            );
      if (taken !== null) reused.set(id, taken);
    }
    return reused;
  }

  // Makes the tables, their histories and their views, or makes every table
  // again when the stored columns of one differ from its declaration: the
  // history of each keeps each row of its old table, in a commit, and the
  // views over the old tables read the new ones.
  async #declare(
    sql: Transaction,
    commit: () => Promise<number>,
  ): Promise<void> {
    const tables = this.#tables;
    const stored: { name: string; type: string }[][] = [];
    for (const { table } of tables)
      stored.push(await storedColumns(sql, table));
    const missing = stored.every((columns) => columns.length === 0);
    const fits = tables.every(
      ({ declared }, index) =>
        stored[index]?.length === declared.length &&
        stored[index].every(
          ({ name, type }, column) =>
            declared[column]?.name === name && declared[column]?.type === type,
        ),
    );
    if (missing || fits) {
      for (const { table, statement, history, view } of tables) {
        if (missing) await this.#make(sql, statement);
        await history.create(sql, table, commit);
        await view.describe(sql);
      }
      return;
    }
    for (const [index, { table, history }] of tables.entries()) {
      if (stored[index]?.length === 0) continue;
      const [kept] = await sql.unsafe(`SELECT 1 FROM ${table} LIMIT 1`);
      if (kept === undefined) continue;
      const followed = await history.create(sql, table, commit);
      await Promise.all(
        followed.keep(sql, await commit(), `FROM ${table} AS "_elt_old"`),
      );
    }
    await rebindDependents(
      sql,
      tables.flatMap(({ table, history, view }) => [
        table,
        history.qualifiedName,
        view.qualifiedName,
      ]),
      async () => {
        for (const { table, view } of tables) {
          await view.drop(sql);
          await sql.unsafe(`DROP TABLE IF EXISTS ${table}`);
        }
        for (const { table, statement, history, view } of tables) {
          await this.#make(sql, statement);
          await history.create(sql, table, commit);
          await view.describe(sql);
        }
      },
    );
  }

  // Makes a table of the dataset. When the table has a vector column and the
  // database has no type vector (42704), it creates the extension of
  // pgvector and makes the table again, or fails with a PostgresSetupError
  // when the destination may not create it, or when the server has no
  // pgvector to create it from (0A000). A savepoint keeps the transaction
  // usable after the first try fails.
  async #make(sql: Transaction, statement: string): Promise<void> {
    if (!this.#vectors) {
      await sql.unsafe(statement);
      return;
    }
    await sql.unsafe('SAVEPOINT elt_make');
    try {
      await sql.unsafe(statement);
      await sql.unsafe('RELEASE SAVEPOINT elt_make');
      return;
    } catch (error) {
      if (!(error instanceof postgres.PostgresError && error.code === '42704'))
        throw error;
      await sql.unsafe('ROLLBACK TO SAVEPOINT elt_make');
      if (!this.into.createExtension)
        throw new PostgresSetupError(
          `Computed dataset ${this.name} has a vector column, and the database has no type vector: run CREATE EXTENSION vector in it, or let the PostgresDestination create it (createExtension: true)`,
          { cause: error },
        );
    }
    try {
      await sql.unsafe('CREATE EXTENSION IF NOT EXISTS vector');
    } catch (error) {
      if (!(error instanceof postgres.PostgresError && error.code === '0A000'))
        throw error;
      throw new PostgresSetupError(
        `Computed dataset ${this.name} has a vector column, and the server has no pgvector to create the extension vector from: install pgvector on the server`,
        { cause: error },
      );
    }
    await sql.unsafe(statement);
  }

  // Each input by key, from the rows of each relation of from that exists
  // yet, as found describes them: what the copies loaded, through its reader
  // view, or what a view before this dataset gives. A key read twice keeps
  // its first input. Each relation gives only the columns the rule reads
  // that it has, so a row reads as the whole row would.
  // null while a relation reads a table that is gone, such as one a person
  // dropped by hand: its copy loads it again, and the dataset waits with what
  // it made, as a view waits. Read as no rows, it would delete every output,
  // and the reload would pay the rule for each again.
  async #inputs(
    sql: Transaction,
    relations: readonly InputRelation[],
    found: Relations,
  ): Promise<Map<string, Input> | null> {
    const inputs = new Map<string, Input>();
    const rule = this.#compute.rule;
    for (const relation of relations) {
      const reader = found.get(relation.reader);
      if (reader === undefined || reader.oid === null) {
        if (relation.kind === 'view') continue;
        return null;
      }
      const selected = rule.reads
        .filter((column) => reader.columns.includes(column))
        .map(quote);
      for await (const rows of sql
        .unsafe(`SELECT ${selected.join(', ')} FROM ${relation.reader}`)
        .cursor(1000))
        for (const row of rows) {
          const read = rule.read(row);
          if (read !== null && !inputs.has(read.key))
            inputs.set(read.key, read.input);
        }
    }
    return inputs;
  }

  // The relations of from that a refresh reads: each view, and each table
  // that a copy of the pipeline loads into a Postgres database.
  #inputRelations(
    connections: readonly Connection<PostgresTable>[],
  ): InputRelation[] {
    return this.#from.flatMap((target): InputRelation[] => {
      if (target instanceof View)
        return [{ kind: 'view', reader: inMarts(target.name) }];
      const reader = this.#loaded(connections, target);
      if (reader === undefined) return [];
      const raw = inWarehouse(target.raw);
      return [
        {
          kind: 'table',
          reader,
          raw,
          history: new TargetHistory(raw).qualifiedName,
        },
      ];
    });
  }

  // The reader view of a target a copy of the pipeline loads; undefined
  // while no copy of the pipeline loads it into a Postgres database.
  #loaded(
    connections: readonly Connection<PostgresTable>[],
    target: PostgresTable,
  ): string | undefined {
    return this.#source(connections, target) === undefined
      ? undefined
      : inMarts(target.name);
  }

  // The destination of the copy of the pipeline that loads target.
  #source(
    connections: readonly Connection<PostgresTable>[],
    target: PostgresTable,
  ): PostgresDestination | undefined {
    const connection = connections.find(({ steps }) =>
      steps.some(({ to }) => to === target),
    );
    return connection?.destination instanceof PostgresDestination
      ? connection.destination
      : undefined;
  }
}

// The oid and the columns of each of names, in one statement.
async function relations(
  sql: Transaction,
  names: readonly string[],
): Promise<Relations> {
  const rows = await sql.unsafe<
    { name: string; oid: string | null; columns: string[] }[]
  >(
    `SELECT "r"."name", "c"."oid"::text AS "oid", ARRAY(SELECT "a"."attname"::text FROM pg_attribute AS "a" WHERE "a"."attrelid" = "c"."oid" AND "a"."attnum" > 0 AND NOT "a"."attisdropped" ORDER BY "a"."attnum") AS "columns" FROM jsonb_array_elements_text($1::text::jsonb) AS "r"("name") LEFT JOIN pg_class AS "c" ON "c"."oid" = to_regclass("r"."name")`,
    [sql.typed(JSON.stringify(names), 25)],
  );
  return new Map(
    rows.map(({ name, oid, columns }) => [name, { oid, columns }]),
  );
}

// The oid of each of names, or null when one of them does not exist.
function oids(
  names: readonly string[],
  found: Relations,
): Record<string, string> | null {
  const named: Record<string, string> = {};
  for (const name of names) {
    const oid = found.get(name)?.oid;
    if (oid === undefined || oid === null) return null;
    named[name] = oid;
  }
  return named;
}

// A value of a row as the JSON array of a write carries it to
// jsonb_to_recordset, which reads a string with the input function of its
// column's type: bytes in the hex form of bytea, and a string with each lone
// surrogate as U+FFFD, as a parameter goes in UTF-8. A number is a safe
// integer, which a rule's integer column only takes, and JSON keeps exactly.
function jsonValue(
  value: string | number | Buffer | null,
): string | number | null {
  if (value === null || typeof value === 'number') return value;
  if (typeof value === 'string') return value.toWellFormed();
  return `\\x${value.toHex()}`;
}

// The stored row of each of keys of a TableRule, with its parts, as a
// refresh reuses it.
async function reusedParts(
  parts: PostgresPartsTable,
  sql: Transaction,
  stored: ReadonlyMap<string, StoredOutput>,
  keys: readonly string[],
): Promise<ReadonlyMap<string, TableOutputRow>> {
  const reused = new Map<string, TableOutputRow>();
  if (keys.length === 0) return reused;
  const read = await parts.read(sql, keys);
  for (const id of keys) {
    const before = stored.get(id);
    const taken =
      before === undefined
        ? null
        : reusedRow({ key: id, ...before }, { parts: read.get(id) ?? [] });
    if (taken !== null) reused.set(id, taken);
  }
  return reused;
}

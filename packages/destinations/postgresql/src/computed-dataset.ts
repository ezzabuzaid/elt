import { hash } from 'node:crypto';

import { Lock } from '@zukhruf/async';
import { CheckpointStore } from '@zukhruf/checkpoint';
import { PostgresDatabase } from '@zukhruf/database/postgres';
import { quoteIdentifier } from '@zukhruf/sql/postgres';
import postgres from 'postgres';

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

import { identifier } from './identifier.ts';
import { PostgresChangeLog } from './postgres-change-log.ts';
import { holdClaim } from './postgres-claim.ts';
import { TargetComments } from './postgres-comments.ts';
import { boundedCursor } from './postgres-cursor.ts';
import { rebindDependents } from './postgres-dependents.ts';
import { PostgresDerivedStatus } from './postgres-derived-status.ts';
import { PostgresDestination, sameDatabase } from './postgres-destination.ts';
import { storedColumns } from './postgres-fit.ts';
import { TargetHistory, rowHash } from './postgres-history.ts';
import { identifiers, rawTable } from './postgres-identifiers.ts';
import { type PostgresIndex, TableIndexes } from './postgres-indexes.ts';
import { PostgresLoad, type Transaction } from './postgres-load.ts';
import { expiring } from './postgres-numbering.ts';
import { PostgresPartsTable } from './postgres-parts-table.ts';
import { TargetReaderView } from './postgres-reader-view.ts';
import { relations } from './postgres-relations.ts';
import {
  ruleColumnType,
  ruleValue,
  storedRuleValues,
} from './postgres-rule-columns.ts';
import { inMarts, inWarehouse, marts, warehouse } from './postgres-schemas.ts';
import { lockDataset } from './postgres-session.ts';
import { PostgresSetupError } from './postgres-setup-error.ts';
import { recordSkipped } from './postgres-skipped.ts';
import type { PostgresTable } from './postgres-table.ts';
import { storedText } from './postgres-text.ts';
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
// tables, it gives refreshComputed of elt the change log of its inputs (ADR
// 0018), and keeps its position in the database's checkpoint store.
export class ComputedDataset<Input> extends DerivedDataset<PostgresTable> {
  readonly name: string;
  // The database the dataset lives in.
  readonly into: PostgresDestination;
  readonly #from: readonly (PostgresTable | View)[];
  readonly #compute:
    | { readonly rule: Rule<Input, RuleColumns, readonly string[]> }
    | {
        readonly rule: TableRule<
          Input,
          RuleColumns,
          RuleColumns,
          readonly string[]
        >;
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
      | Rule<Input, RuleColumns, readonly string[]>
      | TableRule<Input, RuleColumns, RuleColumns, readonly string[]>;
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
          ({ name, type, constraint }) =>
            `${quoteIdentifier(name)} ${type}${constraint}`,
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

  // The relations that a refresh makes for readers and for a View after the
  // dataset, which waits while they are not there.
  get relations(): readonly string[] {
    return [
      this.qualifiedName,
      `${warehouse}.${this.#table}`,
      ...('parts' in this.#compute ? this.#compute.parts.names : []),
    ];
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

  override validate({
    copies,
  }: {
    readonly copies: readonly ConnectionCopy<PostgresTable>[];
  }): void {
    for (const target of this.#from)
      if (!(target instanceof View) && !loads(copies, target))
        throw new TypeError(
          `Computed dataset ${this.name} reads ${target.name}, which no copy of the pipeline loads`,
        );
    const relations = made(copies, this.into);
    for (const relation of this.relations)
      if (relations.has(relation))
        throw new TypeError(
          `Computed dataset ${this.name} needs ${relation}, which a copy of the pipeline makes`,
        );
  }

  // The views of from; a copy makes each table of it.
  override async reads({
    among,
  }: {
    readonly among: readonly DerivedDataset<PostgresTable>[];
  }): Promise<Reads<PostgresTable>> {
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
    signal,
  }: {
    readonly by: string;
    readonly claim: Claim;
    readonly clock: PipelineClock;
    readonly signal?: AbortSignal;
  }): Promise<void> {
    await recordSkipped(this.into, {
      dataset: this.qualifiedName,
      kind: 'computed',
      by,
      claim,
      clock,
      signal,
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
    readonly copies: readonly ConnectionCopy<PostgresTable>[];
    readonly clock: PipelineClock;
    readonly signal?: AbortSignal;
    readonly trigger: RefreshTrigger;
  }): Promise<void> {
    // Open from the start, so it closes a refresh that a process ended; with
    // no commit it is no span, and leaves the positions as they are. Each
    // statement of the refresh stops with its signal, as a pass's stops with
    // the pass's (ADR 0050).
    await using load = await PostgresLoad.open(
      this.into.url,
      { dataset: this.name, claim: trigger.claim },
      { clock, retention: this.into.retention },
      signal,
    );
    // On load.sql, so a stopped refresh records no status (ADR 0025).
    const status = new PostgresDerivedStatus(
      load.sql,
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
        : new PostgresChangeLog({
            dataset: this.name,
            declaration: this.#declaration,
            store: new CheckpointStore(
              new PostgresDatabase(load.queryable, { schema: warehouse }),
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
    load: PostgresLoad,
    status: PostgresDerivedStatus,
    {
      inputs,
      log,
      trigger,
      signal,
    }: {
      readonly inputs: readonly InputRelation[];
      readonly log: PostgresChangeLog | null;
      readonly trigger: RefreshTrigger;
      readonly signal: AbortSignal | undefined;
    },
  ): Promise<void> {
    const refresh = {
      rows: (take: (row: LoadedRow<string>) => void) =>
        this.#rows(load, inputs, take),
      status,
      trigger,
      signal,
      log,
      forget: (inputs: ReadonlyMap<string, string>) =>
        this.#forget(load, inputs),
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
            (sql, stored, ids) => reusedParts(parts, sql, stored, ids),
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
            (sql, stored, ids) => this.#reusedValues(sql, stored, ids),
          ),
      });
  }

  // Removes, for a clear, each row that was not made of an input of inputs,
  // with its parts, in one commit that the history keeps nothing of, and each
  // row that the history of the dataset still keeps. It expires each position
  // before that commit, as the clear of a copy does.
  async #forget(
    load: PostgresLoad,
    inputs: ReadonlyMap<string, string>,
  ): Promise<ReadonlyMap<string, number> | null> {
    const key = quoteIdentifier(this.#compute.rule.key.name);
    const { table } = this.#output;
    return load.transaction(async (sql) => {
      const stored = await this.#storedTables(sql);
      const made = this.#tables.filter(
        (_, index) => stored[index]?.length !== 0,
      );
      if (made.length === 0) return null;
      // Tables of another declaration, which the next refresh makes again.
      const fits = this.#fits(stored);
      const left = new Map<string, number>();
      const gone: string[] = [];
      if (fits) {
        // A failed row has the key of its input as rowKey stores it.
        const failed = new Map(
          inputs.entries().map(([id, hashed]) => [storedText(id), hashed]),
        );
        for await (const batch of boundedCursor(
          sql.unsafe<{ key: string; input_hash: string; status: string }[]>(
            `SELECT ${key} AS "key", "input_hash", "status" FROM ${table}`,
          ),
          { url: this.into.url, clock: load.clock, signal: load.signal },
        ))
          for (const row of batch)
            if (
              (row.status === 'failed' ? failed : inputs).get(row.key) ===
              row.input_hash
            )
              left.set(row.status, (left.get(row.status) ?? 0) + 1);
            else gone.push(row.key);
      }
      // What only an expired position reads goes first, so a history that then
      // holds a row holds one that a position still reads.
      for (const { history } of this.#tables) await history.expire(sql);
      const holding = [
        ...(fits ? [] : made.map((declared) => declared.table)),
        ...this.#tables.map(({ history }) => history.qualifiedName),
      ];
      const found = await relations(sql, holding);
      let holds = gone.length > 0;
      for (const name of holding) {
        const oid = found.get(name)?.oid;
        if (holds || oid === undefined || oid === null) continue;
        const [row] = await sql.unsafe(`SELECT 1 FROM ${name} LIMIT 1`);
        holds = row !== undefined;
      }
      if (!holds) return left;
      const number = await load.number(sql);
      for (const declared of made)
        if (fits)
          await sql.unsafe(
            `DELETE FROM ${declared.table} WHERE ${key} IN (SELECT jsonb_array_elements_text($1::text::jsonb))`,
            [JSON.stringify(gone)],
          );
        else await sql.unsafe(`DELETE FROM ${declared.table}`);
      await sql.unsafe(expiring(String(Math.trunc(number)), 'clear'));
      for (const { history } of this.#tables) await history.expire(sql);
      return left;
    });
  }

  // The stored columns of each table, none for one that is not there, which no
  // other prepare or clear changes until the transaction ends.
  async #storedTables(
    sql: Transaction,
  ): Promise<{ name: string; type: string }[][]> {
    const [, ...stored] = await Promise.all([
      lockDataset(sql, this.qualifiedName),
      ...this.#tables.map(({ table }) => storedColumns(sql, table)),
    ]);
    return stored;
  }

  // Whether stored has the columns that each table declares.
  #fits(stored: readonly { name: string; type: string }[][]): boolean {
    return this.#tables.every(
      ({ declared }, index) =>
        stored[index]?.length === declared.length &&
        stored[index].every(
          ({ name, type }, column) =>
            declared[column]?.name === name && declared[column].type === type,
        ),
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
  // reuse gives, then removes the rows whose key has no input, and gives the
  // output table to write. Each transaction takes the number of its commit at
  // its first change, so one that changes no row takes none. The load has one
  // session, so the commits of the calls take turns. reused reads the rows
  // that a refresh reuses of the stored rows of some keys.
  async #prepare<Row extends OutputRow | TableOutputRow>(
    load: PostgresLoad,
    claim: Claim,
    status: PostgresDerivedStatus,
    keys: ReadonlySet<string>,
    reuse: (stored: ReadonlyMap<string, StoredOutput>) => ReadonlySet<string>,
    signal: AbortSignal | undefined,
    reused: Reused<Row>,
  ): Promise<PreparedOutputs<Row>> {
    const key = quoteIdentifier(this.#compute.rule.key.name);
    const parts = 'parts' in this.#compute ? this.#compute.parts : undefined;
    const { table, history } = this.#output;
    const commits = (sql: Transaction) => {
      let number: Promise<number> | undefined;
      return () => (number ??= load.number(sql));
    };
    const kept = await load.transaction(async (sql) => {
      // Alone, so a run that lost the dataset waits for no other prepare.
      await holdClaim(sql, claim);
      const commit = commits(sql);
      await this.#declare(sql, commit);
      await this.#indexes.reconcile(sql);
      const rows = new Map<string, StoredOutput>();
      for await (const batch of boundedCursor(
        sql.unsafe<
          {
            key: string;
            input_hash: string;
            rule: string;
            status: string;
            committed_in: number;
          }[]
        >(
          `SELECT ${key} AS "key", "input_hash", "rule", "status", "committed_in" FROM ${table}`,
        ),
        { url: this.into.url, clock: load.clock, signal: load.signal },
      ))
        for (const row of batch)
          rows.set(row.key, {
            inputHash: row.input_hash,
            rule: row.rule,
            status: row.status,
            committedIn: row.committed_in,
          });
      const taken = await reused(sql, rows, [...reuse(rows)]);
      // A failed row has the key of its input as rowKey stores it.
      const failed = new Set([...keys].map(storedText));
      const gone = [...rows]
        .filter(
          ([id, row]) => !(row.status === 'failed' ? failed : keys).has(id),
        )
        .map(([id]) => id);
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
    const written = this.#output.declared.map(({ name }) =>
      quoteIdentifier(name),
    );
    const hashed = this.#columns.map((name) => ({ name }));
    // Every column of a row but its commit, in the order of the row a write
    // hashes, each with its declared type, so jsonb_to_recordset reads each
    // value of a rule column with the input function of its type.
    const recorded = this.#output.declared.filter(
      ({ name }) => name !== 'committed_in',
    );
    const recordset = `jsonb_to_recordset($1::text::jsonb) AS "_elt_new"(${recorded
      .map(({ name, type }) => `${quoteIdentifier(name)} ${type}`)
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
          rowKey(output),
          output.inputHash,
          output.rule,
          output.status,
          output.error === null ? null : storedText(output.error),
          ...Object.keys(this.#ruleColumns).map((column) =>
            ruleValue('values' in output ? output.values[column] : undefined),
          ),
        ];
        const version = rowHash(hashed, row);
        const values = [...row, version];
        return {
          // The key as Postgres reads it back, which the stored rows give.
          key: rowKey(output).toWellFormed(),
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
            : `"_elt_new".${quoteIdentifier(name)}`,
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
          .map((output) => rowKey(output).toWellFormed()),
      );
      const lost = keys('parted').filter((id) => bare.has(id));
      if (lost.length > 0) await parts.remove(sql, await commit(), lost);
    };
    const session = new Lock();
    const settle = (work: (sql: Transaction) => Promise<void>) =>
      session.run(
        () =>
          load.transaction(async (sql) => {
            await holdClaim(sql, claim);
            await work(sql);
          }),
        { signal },
      );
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
      refused: refusedValue,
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
      `SELECT * FROM ${this.#output.table} WHERE ${quoteIdentifier(name)} IN (SELECT jsonb_array_elements_text($1::text::jsonb))`,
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
  // views over the old tables read the new ones. A column whose type changes
  // other than by a widening, such as a vector of other dimensions, expires
  // each position before the commit, so that history keeps none of the rows.
  async #declare(
    sql: Transaction,
    commit: () => Promise<number>,
  ): Promise<void> {
    const tables = this.#tables;
    const stored = await this.#storedTables(sql);
    const missing = stored.every((columns) => columns.length === 0);
    if (missing || this.#fits(stored)) {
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

  // Gives take the rows of each relation of from, as the cursor fetches
  // them: what the copies loaded, through its reader view, or
  // what a view before this dataset gives (ADR 0051 of @eltjs/elt). Each
  // relation gives only the columns the rule reads that it has, so a row
  // reads as the whole row would.
  // false while a relation is not there: its copy did not load it yet, a
  // person dropped it, or it is a view that waits. The dataset then waits
  // with what it made, as a view waits. Read as no rows, it would delete
  // every output, and the next refresh would pay the rule for each again.
  // The catalog gives the columns of each relation; the read itself tells
  // that a relation is gone.
  async #rows(
    load: PostgresLoad,
    from: readonly InputRelation[],
    take: (row: LoadedRow<string>) => void,
  ): Promise<boolean> {
    const found = await relations(
      load.sql,
      from.map(({ reader }) => reader),
    );
    for (const relation of from) {
      const reader = found.get(relation.reader);
      if (
        reader === undefined ||
        reader.oid === null ||
        !(await this.#read(load, relation.reader, reader.columns, take))
      )
        return false;
    }
    return true;
  }

  // Gives take each row of reader, of the columns of reader that the rule
  // reads. Gives false when reader is gone: a person
  // dropped it after the catalog gave its columns, and the read fails with
  // undefined_table (42P01).
  async #read(
    load: PostgresLoad,
    reader: string,
    columns: readonly string[],
    take: (row: LoadedRow<string>) => void,
  ): Promise<boolean> {
    const rule = this.#compute.rule;
    const selected = rule.reads
      .filter((column) => columns.includes(column))
      .map(quoteIdentifier);
    try {
      for await (const rows of boundedCursor(
        load.sql.unsafe(`SELECT ${selected.join(', ')} FROM ${reader}`),
        { url: this.into.url, clock: load.clock, signal: load.signal },
      ))
        for (const row of rows) take(row);
      return true;
    } catch (error) {
      if (error instanceof postgres.PostgresError && error.code === '42P01')
        return false;
      throw error;
    }
  }

  // The relations of from: each view, and each table that a copy of the
  // pipeline loads into a Postgres database, which validate checked.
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
}

// Whether a copy of the pipeline loads target into a Postgres database.
function loads(
  copies: readonly ConnectionCopy<PostgresTable>[],
  target: PostgresTable,
): boolean {
  return copies.some(
    ({ connection: { destination }, copy }) =>
      copy.to === target && destination instanceof PostgresDestination,
  );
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

// The key of a row as a write stores it. A failed row's key holds no NUL, so
// the row that says why Postgres refused a value of its row, such as a NUL in
// its key, can be stored.
function rowKey(output: OutputRow | TableOutputRow): string {
  return output.status === 'failed' ? storedText(output.key) : output.key;
}

// Why Postgres refused a value of the rows that a failed write held: a data
// exception (class 22), such as 22P05 for a NUL in a key, or a limit that a
// value passes (54000), such as an index row too large.
function refusedValue(error: unknown): string | null {
  if (
    !(error instanceof postgres.PostgresError) ||
    !(error.code.startsWith('22') || error.code === '54000')
  )
    return null;
  return error.detail === undefined
    ? error.message
    : `${error.message}: ${error.detail}`;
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

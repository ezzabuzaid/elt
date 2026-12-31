import { hash } from 'node:crypto';
import type { SQLOutputValue, StatementSync } from 'node:sqlite';

import { CheckpointStore } from '@zukhruf/checkpoint';
import { SqliteDatabase } from '@zukhruf/database/sqlite';
import { quoteIdentifier } from '@zukhruf/sql/sqlite';
import { open } from '@zukhruf/sqlite-open';
import { transaction } from '@zukhruf/sqlite-transaction';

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

import { busyTimeout } from './busy-timeout.ts';
import { SQLiteChangeLog } from './sqlite-change-log.ts';
import { SQLiteDerivedStatus } from './sqlite-derived-status.ts';
import { SQLiteDestination, sameFile } from './sqlite-destination.ts';
import { SQLiteHistory, rowHash } from './sqlite-history.ts';
import { identifiers, rawTable } from './sqlite-identifiers.ts';
import { holdClaim } from './sqlite-lineage.ts';
import { SQLiteLoad, expire } from './sqlite-loads.ts';
import { SQLitePartsTable } from './sqlite-parts-table.ts';
import { declaredColumns } from './sqlite-reads.ts';
import {
  ruleColumnTypes,
  ruleValue,
  storedRuleValues,
} from './sqlite-rule-columns.ts';
import { recordSkipped } from './sqlite-skipped.ts';
import type { SQLiteTable } from './sqlite-table.ts';
import { publishSQLiteViews } from './sqlite-views.ts';
import { View } from './view.ts';

// A relation of from as a refresh reads it, in the file that holds it: a
// view before the dataset, which keeps no log of its changes, or the reader
// view of a table that a copy loads, whose raw table and history are its log.
type InputRelation = ViewInput | TableInput;
type ViewInput = {
  readonly kind: 'view';
  readonly file: string;
  readonly name: string;
};
type TableInput = {
  readonly kind: 'table';
  readonly file: string;
  readonly name: string;
  readonly raw: string;
  readonly history: string;
};

// Data computed on write from what the pipeline's copies load: a rule makes
// one output row for each input, such as the text of each stored file, as
// pgai's vectorizer keeps an embedding beside each row. The pipeline refreshes
// it as its copies commit; each refresh makes the rows whose input or rule
// changed and deletes the rows whose input is gone, and a refresh after the
// passes also tries failed rows again; the passes try each input at most
// once, so a failing rule is asked once a pass.
// A rule's failure on one input is that row's; it never fails the load.
// Readers query the view name, over the table raw_<name>, which a refresh
// replaces when its declaration changes, since it is rebuilt from the inputs.
// A refresh is a load of the file: each of its transactions that changes a
// row is a numbered commit, each row names the commit that last wrote it,
// and the history keeps each row a commit replaced or removed, so the view
// reads as of a position as the copies' tables do.
// A table rule gives many parts for one input: the dataset keeps one output
// row for each key in raw_<name>, with no rule column, and its parts in
// raw_<name>_parts, which readers query through the view <name>_parts. The
// commit that writes an output row writes its parts, and the two tables are
// one declaration, so a change to either makes both again.
// A refresh gives the rule only the columns it reads. When from holds only
// tables, it gives refreshComputed of elt the change log of its inputs (ADR
// 0013), and keeps its position in the checkpoint store of its file.
export class ComputedDataset<Input> extends DerivedDataset<SQLiteTable> {
  readonly name: string;
  readonly into: SQLiteDestination;
  readonly #description: string;
  readonly #from: readonly (SQLiteTable | View)[];
  readonly #compute:
    | { readonly rule: Rule<Input, RuleColumns, readonly string[]> }
    | {
        readonly rule: TableRule<
          Input,
          RuleColumns,
          RuleColumns,
          readonly string[]
        >;
        readonly parts: SQLitePartsTable;
      };
  readonly #table: string;
  // The tables of the dataset, each by the CREATE TABLE that makes it, which
  // SQLite keeps as its text.
  readonly #tables: readonly {
    readonly name: string;
    readonly statement: string;
  }[];
  readonly #history: SQLiteHistory;
  // Every column of an output row, in table order.
  readonly #columns: readonly string[];
  // The rule columns of an output row: none for a table rule, whose columns
  // are the parts'.
  readonly #ruleColumns: RuleColumns;
  // The SHA-256 of what the dataset declares of its tables and their views:
  // the stream of its position, so a changed declaration starts with none.
  readonly #declaration: string;

  constructor({
    into,
    name,
    description,
    from,
    compute,
  }: {
    into: SQLiteDestination;
    name: string;
    description: string;
    from: readonly (SQLiteTable | View)[];
    compute:
      | Rule<Input, RuleColumns, readonly string[]>
      | TableRule<Input, RuleColumns, RuleColumns, readonly string[]>;
  }) {
    super();
    this.name = name;
    this.into = into;
    this.#description = description;
    this.#from = Object.freeze([...from]);
    this.#compute =
      compute instanceof TableRule
        ? {
            rule: compute,
            parts: new SQLitePartsTable({
              dataset: name,
              description,
              rule: compute,
            }),
          }
        : { rule: compute };
    this.#ruleColumns = compute instanceof TableRule ? {} : compute.output;
    this.#table = rawTable(name);
    this.#history = new SQLiteHistory({
      raw: this.#table,
      location: identifiers.key(this.#table),
    });
    // SQLite takes two names that differ only in ASCII case for one column,
    // and would refuse the table at the first refresh.
    refuseTakenColumns({
      dataset: name,
      rule: compute,
      reserved: reservedColumns(compute),
      key: (column) => identifiers.key(column),
    });
    this.#columns = Object.freeze([
      compute.key.name,
      ...Object.keys(computedColumns),
      ...Object.keys(this.#ruleColumns),
    ]);
    const ruleColumns = Object.entries(this.#ruleColumns).map(
      ([column, { type }]) =>
        `${quoteIdentifier(column)} ${ruleColumnTypes[type]}`,
    );
    this.#tables = [
      {
        name: this.#table,
        statement: `CREATE TABLE ${quoteIdentifier(this.#table)} (${[
          `${quoteIdentifier(compute.key.name)} TEXT PRIMARY KEY`,
          '"input_hash" TEXT NOT NULL',
          '"rule" TEXT NOT NULL',
          `"status" TEXT NOT NULL CHECK ("status" IN ('computed', 'empty', 'failed'))`,
          '"error" TEXT',
          ...ruleColumns,
          '"committed_in" INTEGER NOT NULL',
          '"_elt_row_hash" TEXT NOT NULL',
        ].join(', ')}) STRICT`,
      },
      ...('parts' in this.#compute ? [this.#compute.parts] : []),
    ];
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
      }),
    );
    // A stored table can have the columns of an older declaration, until the
    // refresh makes it again.
    declaredColumns.set(
      this,
      new Map([
        [this.name, this.#columns],
        [this.#table, this.#written],
        ...('parts' in this.#compute ? this.#compute.parts.columns : []),
      ]),
    );
    Object.freeze(this);
  }

  // The columns that each output row holds in the table.
  get #written(): readonly string[] {
    return [...this.#columns, 'committed_in', '_elt_row_hash'];
  }

  // The relations that a refresh makes for readers and for a View after the
  // dataset, which waits while they are not there.
  get relations(): readonly string[] {
    return [
      this.name,
      this.#table,
      ...('parts' in this.#compute ? this.#compute.parts.names : []),
    ];
  }

  override validate({
    copies,
  }: {
    readonly copies: readonly ConnectionCopy<SQLiteTable>[];
  }): void {
    // Refuses a table that no copy loads.
    this.#inputRelations(copies);
    const made = copies
      .filter(({ connection }) => sameFile(connection.destination, this.into))
      .flatMap(({ copy: { to } }) => [to.name, to.raw])
      .map((name) => name.toLowerCase());
    for (const name of this.relations)
      if (made.includes(name.toLowerCase()))
        throw new TypeError(
          `Computed dataset ${this.name} needs ${name}, which a copy of the pipeline makes`,
        );
  }

  // The views of from; a copy makes each table of it.
  override async reads({
    among,
  }: {
    readonly among: readonly DerivedDataset<SQLiteTable>[];
  }): Promise<Reads<SQLiteTable>> {
    return knownReads({
      into: this.into,
      inputs: this.#from.filter((target) => target instanceof View),
      tables: this.#from
        .filter((target) => !(target instanceof View))
        .map((table) => table.name),
      among,
      sameStore: sameFile,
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
      dataset: this.name,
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
    copies,
    clock,
    signal,
    trigger,
  }: {
    readonly copies: readonly ConnectionCopy<SQLiteTable>[];
    readonly clock: PipelineClock;
    readonly signal?: AbortSignal;
    readonly trigger: RefreshTrigger;
  }): Promise<void> {
    // Open from the start, so it closes a refresh that a process ended; with
    // no commit it is no span, and leaves the positions as they are.
    using load = SQLiteLoad.open(
      this.into.path,
      { dataset: this.name, claim: trigger.claim },
      { clock, retention: this.into.retention },
    );
    const status = new SQLiteDerivedStatus(
      load.database,
      this.name,
      'computed',
      clock,
      trigger.claim,
    );
    const inputs = this.#inputRelations(copies);
    const tables = inputs.filter(
      (input): input is TableInput => input.kind === 'table',
    );
    // A view keeps no log of its changes, so it is read at every refresh.
    const log =
      tables.length < inputs.length
        ? null
        : new SQLiteChangeLog({
            dataset: this.name,
            declaration: this.#declaration,
            store: new CheckpointStore(new SqliteDatabase(load.database)),
            load,
            claim: trigger.claim,
            tables,
            outputs: this.#outputs,
            output: this.#table,
          });
    await this.#compare(load, status, { inputs, log, trigger, signal });
  }

  // Refreshes the outputs, as the kind of the rule gives the rows that a
  // refresh reuses: the values of a Rule's row, or the parts of a
  // TableRule's.
  async #compare(
    load: SQLiteLoad,
    status: SQLiteDerivedStatus,
    {
      inputs,
      log,
      trigger,
      signal,
    }: {
      readonly inputs: readonly InputRelation[];
      readonly log: SQLiteChangeLog | null;
      readonly trigger: RefreshTrigger;
      readonly signal: AbortSignal | undefined;
    },
  ): Promise<void> {
    const refresh = {
      rows: async (take: (row: LoadedRow<string>) => void) =>
        this.#rows(inputs, take),
      status,
      trigger,
      signal,
      log,
      forget: async (inputs: ReadonlyMap<string, string>) =>
        this.#forget(load, inputs),
    };
    const compute = this.#compute;
    if ('parts' in compute) {
      const { rule, parts } = compute;
      await refreshComputed({
        ...refresh,
        rule,
        prepare: async (keys, reuse) =>
          this.#prepare(load, trigger.claim, status, keys, reuse, (stored) =>
            reusedRow(stored, { parts: parts.read(load.database, stored.key) }),
          ),
      });
    } else
      await refreshComputed({
        ...refresh,
        rule: compute.rule,
        prepare: async (keys, reuse) =>
          this.#prepare(
            load,
            trigger.claim,
            status,
            keys,
            reuse,
            (stored, row) =>
              reusedRow(stored, {
                values: storedRuleValues(this.#ruleColumns, row),
              }),
          ),
      });
  }

  // The relations that the declaration makes: each table, its history and
  // its view.
  get #outputs(): string[] {
    return [
      this.name,
      this.#table,
      this.#history.name,
      ...('parts' in this.#compute ? this.#compute.parts.relations : []),
    ];
  }

  // Removes, for a clear, each row that was not made of an input of inputs,
  // with its parts, in one commit that the history keeps nothing of, and each
  // row that the history of the dataset still keeps. It expires each position
  // before that commit, as the clear of a copy does.
  #forget(
    load: SQLiteLoad,
    inputs: ReadonlyMap<string, string>,
  ): ReadonlyMap<string, number> | null {
    const { database } = load;
    const key = quoteIdentifier(this.#compute.rule.key.name);
    const stored = (name: string) =>
      database
        .prepare(
          `SELECT "sql" FROM sqlite_schema WHERE "type" = 'table' AND lower("name") = lower(?)`,
        )
        .get(name)?.sql;
    const holds = (name: string) =>
      stored(name) !== undefined &&
      database
        .prepare(`SELECT 1 FROM ${quoteIdentifier(name)} LIMIT 1`)
        .get() !== undefined;
    return transaction(
      database,
      () => {
        const made = this.#tables.filter(
          ({ name }) => stored(name) !== undefined,
        );
        if (made.length === 0) return null;
        // Tables of another declaration, which the next refresh makes again.
        const fits = this.#tables.every(
          ({ name, statement }) => stored(name) === statement,
        );
        const left = new Map<string, number>();
        const gone: string[] = [];
        if (fits)
          for (const row of database
            .prepare(
              `SELECT ${key} AS "key", "input_hash", "status" FROM ${quoteIdentifier(this.#table)}`,
            )
            .iterate()) {
            const status = String(row.status);
            if (inputs.get(String(row.key)) === row.input_hash)
              left.set(status, (left.get(status) ?? 0) + 1);
            else gone.push(String(row.key));
          }
        const histories = [
          this.#history.name,
          ...('parts' in this.#compute ? [this.#compute.parts.history] : []),
        ];
        if (
          fits
            ? gone.length === 0 && !histories.some(holds)
            : ![...made.map(({ name }) => name), ...histories].some(holds)
        )
          return left;
        for (const { name } of made) {
          const table = quoteIdentifier(name);
          if (!fits) {
            database.exec(`DELETE FROM ${table}`);
            continue;
          }
          const remove = database.prepare(
            `DELETE FROM ${table} WHERE ${key} = ?`,
          );
          for (const id of gone) remove.run(id);
        }
        expire(database, load.commit(), 'clear');
        return left;
      },
      { mode: 'immediate' },
    );
  }

  // Brings the table to its declaration, in the commit that keeps each row a
  // new declaration drops in the history, reads the rows of the keys that
  // reuse gives, then removes the rows whose key has no input, and gives the
  // output table to write. Each transaction takes the
  // number of its commit at its first change, so one that changes no row
  // takes none. reused gives the row that a refresh reuses of a stored row,
  // from the stored output and its row in the table.
  #prepare<Row extends OutputRow | TableOutputRow>(
    load: SQLiteLoad,
    claim: Claim,
    status: SQLiteDerivedStatus,
    keys: ReadonlySet<string>,
    reuse: (stored: ReadonlyMap<string, StoredOutput>) => ReadonlySet<string>,
    reused: (
      stored: StoredOutput & { readonly key: string },
      row: Record<string, SQLOutputValue>,
    ) => Row | null,
  ): PreparedOutputs<Row> {
    const { database } = load;
    const { rule } = this.#compute;
    const key = rule.key.name;
    const parts = 'parts' in this.#compute ? this.#compute.parts : undefined;
    const table = quoteIdentifier(this.#table);
    const byKey = `FROM ${table} AS "_elt_old" WHERE "_elt_old".${quoteIdentifier(key)} = ?`;
    const commits = () => {
      let number: number | undefined;
      return () => (number ??= load.commit());
    };
    const written = this.#written.map(quoteIdentifier);
    const kept = transaction(
      database,
      () => {
        holdClaim(database, claim);
        const commit = commits();
        const stored = (name: string) =>
          database
            .prepare(
              'SELECT "type", "name", "sql" FROM sqlite_schema WHERE lower("name") = lower(?)',
            )
            .get(name);
        // An index or a trigger that someone else made on a table of the
        // dataset goes.
        const names = new Set(
          this.#tables.map(({ name }) => name.toLowerCase()),
        );
        for (const { type, name, tbl_name } of database
          .prepare(
            `SELECT "type", "name", "tbl_name" FROM sqlite_schema WHERE "type" IN ('index', 'trigger') AND "sql" IS NOT NULL`,
          )
          .all())
          if (names.has(String(tbl_name).toLowerCase()))
            database.exec(
              `DROP ${String(type).toUpperCase()} ${quoteIdentifier(String(name))}`,
            );
        // A new declaration replaces the tables, and the history keeps the
        // rows it drops.
        if (
          this.#tables.some(({ name, statement }) => {
            const found = stored(name);
            return found !== undefined && found.sql !== statement;
          })
        ) {
          if (
            database.prepare(`SELECT 1 FROM ${table} LIMIT 1`).get() !==
            undefined
          ) {
            this.#history.create(database, written);
            this.#history.keep(
              database,
              commit(),
              `FROM ${table} AS "_elt_old"`,
            );
          }
          parts?.keepAll(database, commit);
          for (const { name } of this.#tables.toReversed()) {
            const found = stored(name);
            if (found !== undefined)
              database.exec(
                `DROP ${String(found.type).toUpperCase()} ${quoteIdentifier(String(found.name))}`,
              );
          }
        }
        // A dataset whose rule no longer has parts drops the raw table of the
        // parts it had, named as partsView of @eltjs/elt names their view.
        if (parts === undefined)
          database.exec(
            `DROP TABLE IF EXISTS ${quoteIdentifier(rawTable(`${this.name}_parts`))}`,
          );
        for (const { name, statement } of this.#tables)
          if (stored(name) === undefined) database.exec(statement);
        this.#history.create(database, written);
        parts?.create(database);
        publishSQLiteViews(database, {
          views: [
            {
              name: this.name,
              description: this.#description,
              columns: {
                [key]: rule.key.description,
                ...computedColumns,
                ...Object.fromEntries(
                  Object.entries(this.#ruleColumns).map(
                    ([column, { description }]) => [column, description],
                  ),
                ),
              },
              query: `SELECT ${this.#columns.map(quoteIdentifier).join(', ')} FROM ${table}`,
            },
            ...(parts === undefined ? [] : [parts.view]),
          ],
        });
        const rows = new Map<string, StoredOutput>();
        for (const row of database
          .prepare(
            `SELECT ${quoteIdentifier(key)} AS "key", "input_hash", "rule", "status", "committed_in" FROM ${table}`,
          )
          .iterate())
          rows.set(String(row.key), {
            inputHash: String(row.input_hash),
            rule: String(row.rule),
            status: String(row.status),
            committedIn: Number(row.committed_in),
          });
        const read = database.prepare(`SELECT * ${byKey}`);
        const taken = new Map<string, Row>();
        for (const id of reuse(rows)) {
          const row = read.get(id);
          const before = rows.get(id);
          if (row === undefined || before === undefined) continue;
          const output = reused({ key: id, ...before }, row);
          if (output !== null) taken.set(id, output);
        }
        const remove = database.prepare(
          `DELETE FROM ${table} WHERE ${quoteIdentifier(key)} = ?`,
        );
        for (const id of rows.keys())
          if (!keys.has(id)) {
            this.#history.keep(database, commit(), byKey, [id]);
            remove.run(id);
            parts?.write(database, commit, id, []);
          }
        return taken;
      },
      { mode: 'immediate' },
    );
    const version = database.prepare(
      `SELECT "_elt_row_hash" AS "hash" FROM ${table} WHERE ${quoteIdentifier(key)} = ?`,
    );
    const write = database.prepare(
      `INSERT INTO ${table} (${written.join(', ')}) VALUES (${written.map(() => '?').join(', ')}) ON CONFLICT (${quoteIdentifier(key)}) DO UPDATE SET ${written
        .slice(1)
        .map((column) => `${column} = excluded.${column}`)
        .join(', ')}`,
    );
    const hashed = this.#columns.map((name) => ({ name }));
    // Writes a row in the commit that commit numbers, unless the stored row
    // has the same values: then it keeps its commit. The history keeps the
    // row it replaces. The row's parts are written in the same commit.
    const store = (
      commit: () => number,
      output: OutputRow | TableOutputRow,
    ) => {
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
      const hash = rowHash(hashed, row);
      const before = version.get(output.key)?.hash;
      if (before !== hash) {
        const number = commit();
        if (before !== undefined)
          this.#history.keep(database, number, byKey, [output.key]);
        write.run(...row, number, hash);
      }
      parts?.write(
        database,
        commit,
        output.key,
        'parts' in output ? output.parts : [],
      );
    };
    return {
      reused: kept,
      // The statements of each row run in the one transaction: SQLite runs
      // in the process, so a row waits for no round trip, only a commit.
      storeAll: async (outputs) => {
        if (outputs.length === 0) return;
        transaction(
          database,
          () => {
            holdClaim(database, claim);
            const commit = commits();
            for (const output of outputs) store(commit, output);
          },
          { mode: 'immediate' },
        );
      },
      settle: async (outputs, settled) => {
        transaction(
          database,
          () => {
            holdClaim(database, claim);
            const commit = commits();
            for (const output of outputs) store(commit, output);
            status.settled(settled);
          },
          { mode: 'immediate' },
        );
      },
      counts: async () =>
        new Map(
          database
            .prepare(
              `SELECT "status", count(*) AS "n" FROM ${table} GROUP BY "status"`,
            )
            .all()
            .map(({ status, n }) => [String(status), Number(n)]),
        ),
      // A column of the STRICT table holds every value of its kind that a
      // rule gives, a NUL character in a key or a text too, so a failed
      // write is not the fault of one row's value, short of a value past
      // the length limit of SQLite, 1e9 bytes (SQLITE_TOOBIG).
      refused: () => null,
    };
  }

  // Gives take the rows of each relation of from, as it reads them: what the
  // copies loaded, or what a view before this dataset gives.
  // Each relation gives only the columns the rule reads that it has, so a
  // row reads as the whole row would. Each relation is read in one snapshot
  // of its file, and its rows one at a time (ADR 0051 of @eltjs/elt).
  // false while a relation is not there, or reads a table that is not: its
  // copy did not load it yet, a person dropped it, or it is a view that waits.
  // The dataset then waits with what it made, as a view waits. Read as no
  // rows, it would delete every output, and the next refresh would pay the
  // rule for each again.
  #rows(
    relations: readonly InputRelation[],
    take: (row: LoadedRow<string>) => void,
  ): boolean {
    const rule = this.#compute.rule;
    for (const relation of relations) {
      using database = open(relation.file, {
        readOnly: true,
        timeout: busyTimeout,
      });
      const read = transaction(
        database,
        () => {
          const from = quoteIdentifier(relation.name);
          let all: StatementSync;
          try {
            all = database.prepare(`SELECT * FROM ${from}`);
          } catch (error) {
            if (
              Error.isError(error) &&
              error.message.startsWith('no such table: ')
            )
              return false;
            throw error;
          }
          const columns = all.columns().map(({ name }) => name);
          const selected = rule.reads
            .filter((column) => columns.includes(column))
            .map(quoteIdentifier);
          // SQLite selects at least one column; a relation with none of the
          // rule's gives each of its rows as one with no column.
          if (selected.length === 0)
            for (const _ of database.prepare(`SELECT 1 FROM ${from}`).iterate())
              take({});
          else
            for (const row of database
              .prepare(`SELECT ${selected.join(', ')} FROM ${from}`)
              .iterate())
              take(row);
          return true;
        },
        { mode: 'deferred' },
      );
      if (!read) return false;
    }
    return true;
  }

  // The relations of from, each in its file. It refuses a table that no copy
  // of the pipeline loads into a SQLite file, since no file holds it.
  #inputRelations(
    copies: readonly ConnectionCopy<SQLiteTable>[],
  ): InputRelation[] {
    return this.#from.map((target): InputRelation => {
      if (target instanceof View)
        return { kind: 'view', file: target.into.path, name: target.name };
      const file = this.#source(copies, target);
      if (file === undefined)
        throw new TypeError(
          `Computed dataset ${this.name} reads ${target.name}, which no copy of the pipeline loads`,
        );
      return {
        kind: 'table',
        file,
        name: target.name,
        raw: target.raw,
        history: new SQLiteHistory(target).name,
      };
    });
  }

  // The file of the copy of the pipeline that loads target.
  #source(
    copies: readonly ConnectionCopy<SQLiteTable>[],
    target: SQLiteTable,
  ): string | undefined {
    const destination = copies.find(({ copy }) => copy.to === target)
      ?.connection.destination;
    return destination instanceof SQLiteDestination
      ? destination.path
      : undefined;
  }
}

import { hash } from 'node:crypto';
import type { DatabaseSync, SQLOutputValue, StatementSync } from 'node:sqlite';
import { isDeepStrictEqual } from 'node:util';

import { CheckpointFencedError, ConsumerGroup } from '@zukhruf/checkpoint';
import { SqliteCheckpointStore } from '@zukhruf/checkpoint/sqlite';
import { open } from '@zukhruf/sqlite-open';
import { transaction } from '@zukhruf/sqlite-transaction';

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
  type InputPosition,
  computedPosition,
} from './computed-position.ts';
import { busyTimeout } from './open-destination.ts';
import { SQLiteDerivedStatus } from './sqlite-derived-status.ts';
import { SQLiteDestination } from './sqlite-destination.ts';
import { SQLiteHistory, rowHash } from './sqlite-history.ts';
import { identifiers, quote, rawTable } from './sqlite-identifiers.ts';
import { SQLiteLoad, readNumbering } from './sqlite-loads.ts';
import { SQLitePartsTable } from './sqlite-parts-table.ts';
import {
  ruleColumnTypes,
  ruleValue,
  storedRuleValues,
} from './sqlite-rule-columns.ts';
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
// tables, a refresh that ends current keeps its position in a consumer group
// of the dataset's own (ADR 0013), and the next refresh ends current at once
// while no input committed a row or replaced one since, the rule's
// fingerprint, each file's epoch and every relation are the same, no
// position is before its file's min_valid, and it is no refresh after the
// passes with failed rows to try again.
export class ComputedDataset<Input> extends DerivedDataset<SQLiteTable> {
  readonly name: string;
  readonly #into: SQLiteDestination;
  readonly #description: string;
  readonly #from: readonly (SQLiteTable | View)[];
  readonly #compute:
    | { readonly rule: Rule<Input, RuleColumns> }
    | {
        readonly rule: TableRule<Input, RuleColumns, RuleColumns>;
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
      Rule<Input, RuleColumns> | TableRule<Input, RuleColumns, RuleColumns>;
  }) {
    super();
    this.name = name;
    this.#into = into;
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
      ([column, { type }]) => `${quote(column)} ${ruleColumnTypes[type]}`,
    );
    this.#tables = [
      {
        name: this.#table,
        statement: `CREATE TABLE ${quote(this.#table)} (${[
          `${quote(compute.key.name)} TEXT PRIMARY KEY`,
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
    Object.freeze(this);
  }

  override validate(connections: readonly Connection<SQLiteTable>[]): void {
    for (const target of this.#from)
      if (
        !(target instanceof View) &&
        this.#source(connections, target) === undefined
      )
        throw new TypeError(
          `Computed dataset ${this.name} reads ${target.name}, which no copy of the pipeline loads`,
        );
    const made = connections
      .filter(({ destination }) => this.#same(destination))
      .flatMap(({ steps }) => steps)
      .flatMap(({ to }) => [to.name, to.raw])
      .map((name) => name.toLowerCase());
    for (const name of [
      this.name,
      this.#table,
      ...('parts' in this.#compute ? this.#compute.parts.names : []),
    ])
      if (made.includes(name.toLowerCase()))
        throw new TypeError(
          `Computed dataset ${this.name} needs ${name}, which a copy of the pipeline makes`,
        );
  }

  override failureType(error: unknown): FailureType {
    return this.#into.failureType(error);
  }

  override async refresh({
    connections,
    clock,
    signal,
    trigger,
  }: {
    readonly connections: readonly Connection<SQLiteTable>[];
    readonly clock: PipelineClock;
    readonly signal?: AbortSignal;
    readonly trigger: RefreshTrigger;
  }): Promise<void> {
    // Open from the start, so it closes a refresh that a process ended; with
    // no commit it is no span, and leaves the positions as they are.
    using load = SQLiteLoad.open(
      this.#into.path,
      { dataset: this.name },
      { clock, retention: this.#into.retention },
    );
    const status = new SQLiteDerivedStatus(
      load.database,
      this.name,
      'computed',
      clock,
    );
    const inputs = this.#inputRelations(connections);
    const tables = inputs.filter(
      (input): input is TableInput => input.kind === 'table',
    );
    // A view keeps no log of its changes, so it is read at every refresh.
    if (tables.length < inputs.length) {
      await this.#compare(load, status, { inputs, trigger, signal });
      return;
    }
    const [claimed, fingerprint] = await Promise.all([
      new ConsumerGroup(
        this.name,
        new SqliteCheckpointStore({ database: load.database }),
      ).claim({ stream: this.#declaration, partition: '0' }, computedPosition),
      this.#compute.rule.fingerprint(),
    ]);
    const position = claimed.checkpoint?.position;
    if (
      position !== undefined &&
      position.fingerprint === fingerprint &&
      this.#unchanged(load.database, tables, position, trigger)
    ) {
      await status.current();
      return;
    }
    const read = await this.#compare(load, status, {
      inputs,
      trigger,
      signal,
    });
    if (read === null || signal?.aborted === true) return;
    const outputs = identities(load.database, this.#outputs);
    if (outputs === null) return;
    try {
      await claimed.commit({ fingerprint, inputs: read, outputs });
    } catch (error) {
      // A later refresh claimed the position, and keeps its own.
      if (!(error instanceof CheckpointFencedError)) throw error;
    }
  }

  // Whether the dataset's tables and views are the ones the position wrote,
  // each table of from the one it read, in the same numbering, from a
  // position that its file still reads, with no commit since that wrote or
  // replaced a row of it, and a refresh after the passes finds no failed row
  // to try again.
  #unchanged(
    database: DatabaseSync,
    tables: readonly TableInput[],
    position: ComputedPosition,
    trigger: RefreshTrigger,
  ): boolean {
    return (
      isDeepStrictEqual(
        position.outputs,
        identities(database, this.#outputs),
      ) &&
      position.inputs.length === tables.length &&
      tables.every((table, index) => {
        const kept = position.inputs[index];
        return kept !== undefined && unchangedSince(table, kept);
      }) &&
      (trigger.kind === 'commit' ||
        database
          .prepare(
            `SELECT EXISTS (SELECT 1 FROM ${quote(this.#table)} WHERE "status" = 'failed') AS "failed"`,
          )
          .get()?.failed === 0)
    );
  }

  // Compares the outputs with every input, as the kind of the rule gives the
  // rows that a refresh reuses: the values of a Rule's row, or the parts of a
  // TableRule's. Gives where it read each table of from, or null while a
  // table it reads is gone or one has no numbering.
  async #compare(
    load: SQLiteLoad,
    status: SQLiteDerivedStatus,
    {
      inputs,
      trigger,
      signal,
    }: {
      readonly inputs: readonly InputRelation[];
      readonly trigger: RefreshTrigger;
      readonly signal: AbortSignal | undefined;
    },
  ): Promise<readonly InputPosition[] | null> {
    let positions: readonly InputPosition[] | null = null;
    const refresh = {
      inputs: async () => {
        const read = this.#inputs(inputs);
        if (read === null) return null;
        positions = read.positions;
        return read.inputs;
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
        prepare: async (keys, reuse) =>
          this.#prepare(load, status, keys, reuse, (stored) =>
            reusedRow(stored, { parts: parts.read(load.database, stored.key) }),
          ),
      });
    } else
      await refreshComputed({
        ...refresh,
        rule: compute.rule,
        prepare: async (keys, reuse) =>
          this.#prepare(load, status, keys, reuse, (stored, row) =>
            reusedRow(stored, {
              values: storedRuleValues(this.#ruleColumns, row),
            }),
          ),
      });
    return positions;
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

  // Brings the table to its declaration, in the commit that keeps each row a
  // new declaration drops in the history, reads the rows of the keys that
  // reuse gives, then removes the rows whose key has no input, and gives the
  // output table to write. Each transaction takes the
  // number of its commit at its first change, so one that changes no row
  // takes none. reused gives the row that a refresh reuses of a stored row,
  // from the stored output and its row in the table.
  #prepare<Row extends OutputRow | TableOutputRow>(
    load: SQLiteLoad,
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
    const table = quote(this.#table);
    const byKey = `FROM ${table} AS "_elt_old" WHERE "_elt_old".${quote(key)} = ?`;
    const commits = () => {
      let number: number | undefined;
      return () => (number ??= load.commit());
    };
    const written = [...this.#columns, 'committed_in', '_elt_row_hash'].map(
      quote,
    );
    const kept = transaction(
      database,
      () => {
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
              `DROP ${String(type).toUpperCase()} ${quote(String(name))}`,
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
                `DROP ${String(found.type).toUpperCase()} ${quote(String(found.name))}`,
              );
          }
        }
        // A dataset whose rule no longer has parts drops the raw table of the
        // parts it had, named as partsView of @eltjs/elt names their view.
        if (parts === undefined)
          database.exec(
            `DROP TABLE IF EXISTS ${quote(rawTable(`${this.name}_parts`))}`,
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
              query: `SELECT ${this.#columns.map(quote).join(', ')} FROM ${table}`,
            },
            ...(parts === undefined ? [] : [parts.view]),
          ],
        });
        const rows = new Map<string, StoredOutput>();
        for (const row of database
          .prepare(
            `SELECT ${quote(key)} AS "key", "input_hash", "rule", "status" FROM ${table}`,
          )
          .all())
          rows.set(String(row.key), {
            inputHash: String(row.input_hash),
            rule: String(row.rule),
            status: String(row.status),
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
          `DELETE FROM ${table} WHERE ${quote(key)} = ?`,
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
      `SELECT "_elt_row_hash" AS "hash" FROM ${table} WHERE ${quote(key)} = ?`,
    );
    const write = database.prepare(
      `INSERT INTO ${table} (${written.join(', ')}) VALUES (${written.map(() => '?').join(', ')}) ON CONFLICT (${quote(key)}) DO UPDATE SET ${written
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
    };
  }

  // Each input by key, from the rows of each relation of from that exists
  // yet: what the copies loaded, or what a view before this dataset gives. A
  // key read twice keeps its first input. Each relation gives only the
  // columns the rule reads that it has, so a row reads as the whole row
  // would. Each relation is read in one snapshot of its file, which also
  // gives where it read each table: the epoch of its file, the newest commit
  // of the snapshot and the identity of its raw table and history; none when
  // a file has no numbering yet.
  // null while a relation reads a table that is gone, such as one a person
  // dropped by hand: its copy loads it again, and the dataset waits with what it
  // made, as a view waits. Read as no rows, it would delete every output, and the
  // reload would pay the rule for each again.
  #inputs(relations: readonly InputRelation[]): {
    readonly inputs: Map<string, Input>;
    readonly positions: readonly InputPosition[] | null;
  } | null {
    const inputs = new Map<string, Input>();
    let positions: InputPosition[] | null = [];
    const rule = this.#compute.rule;
    for (const relation of relations) {
      using database = open(relation.file, {
        readOnly: true,
        timeout: busyTimeout,
      });
      const read = transaction(
        database,
        () => {
          const position =
            relation.kind === 'table'
              ? inputPosition(database, relation)
              : null;
          if (
            database
              .prepare(
                'SELECT 1 FROM sqlite_schema WHERE lower("name") = lower(?)',
              )
              .get(relation.name) === undefined
          )
            return { rows: [], position };
          const from = quote(relation.name);
          let all: StatementSync;
          try {
            all = database.prepare(`SELECT * FROM ${from}`);
          } catch (error) {
            if (
              Error.isError(error) &&
              error.message.startsWith('no such table: ')
            )
              return null;
            throw error;
          }
          const columns = all.columns().map(({ name }) => name);
          const selected = rule.reads
            .filter((column) => columns.includes(column))
            .map(quote);
          // SQLite selects at least one column; a relation with none of the
          // rule's gives each of its rows as one with no column.
          const rows: Record<string, SQLOutputValue>[] =
            selected.length === 0
              ? database
                  .prepare(`SELECT 1 FROM ${from}`)
                  .all()
                  .map(() => ({}))
              : database
                  .prepare(`SELECT ${selected.join(', ')} FROM ${from}`)
                  .all();
          return { rows, position };
        },
        { mode: 'deferred' },
      );
      if (read === null) return null;
      if (relation.kind === 'table')
        positions =
          positions === null || read.position === null
            ? null
            : [...positions, read.position];
      for (const row of read.rows) {
        const input = rule.read(row);
        if (input !== null && !inputs.has(input.key))
          inputs.set(input.key, input.input);
      }
    }
    return { inputs, positions };
  }

  // The relations of from that a refresh reads, each in its file: each view,
  // and each table that a copy of the pipeline loads into a SQLite file.
  #inputRelations(
    connections: readonly Connection<SQLiteTable>[],
  ): InputRelation[] {
    return this.#from.flatMap((target): InputRelation[] => {
      if (target instanceof View)
        return [{ kind: 'view', file: target.into.path, name: target.name }];
      const file = this.#source(connections, target);
      if (file === undefined) return [];
      return [
        {
          kind: 'table',
          file,
          name: target.name,
          raw: target.raw,
          history: new SQLiteHistory(target).name,
        },
      ];
    });
  }

  // The file of the copy of the pipeline that loads target.
  #source(
    connections: readonly Connection<SQLiteTable>[],
    target: SQLiteTable,
  ): string | undefined {
    const connection = connections.find(({ steps }) =>
      steps.some(({ to }) => to === target),
    );
    return connection?.destination instanceof SQLiteDestination
      ? connection.destination.path
      : undefined;
  }

  #same(destination: unknown): boolean {
    return (
      destination instanceof SQLiteDestination &&
      destination.path === this.#into.path
    );
  }
}

// Where a read in the open transaction of database finds table: the epoch
// of the file, the newest commit that the snapshot sees, which SQLite
// settled as it writes one transaction at a time, and the identity of the
// raw table and its history; null while the file has no numbering or one of
// the two tables.
function inputPosition(
  database: DatabaseSync,
  table: TableInput,
): InputPosition | null {
  const numbering = readNumbering(database);
  const tables = identities(database, [table.raw, table.history]);
  return numbering === null || tables === null
    ? null
    : {
        file: table.file,
        epoch: numbering.epoch,
        mark: numbering.settled,
        tables,
      };
}

// Whether table is the one that kept read, in the same numbering, from a
// position that its file still reads, with no commit since that wrote a row
// of the raw table or replaced one into the history. One snapshot of the
// file answers each.
function unchangedSince(table: TableInput, kept: InputPosition): boolean {
  if (kept.file !== table.file) return false;
  using database = open(table.file, { readOnly: true, timeout: busyTimeout });
  return transaction(
    database,
    () => {
      const numbering = readNumbering(database);
      return (
        numbering !== null &&
        numbering.epoch === kept.epoch &&
        kept.mark >= numbering.minValid &&
        isDeepStrictEqual(
          identities(database, [table.raw, table.history]),
          kept.tables,
        ) &&
        database
          .prepare(
            `SELECT EXISTS (SELECT 1 FROM ${quote(table.raw)} WHERE "committed_in" > ?) OR EXISTS (SELECT 1 FROM ${quote(table.history)} WHERE "replaced_in" > ?) AS "changed"`,
          )
          .get(kept.mark, kept.mark)?.changed === 0
      );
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

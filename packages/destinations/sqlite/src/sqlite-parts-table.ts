import type { DatabaseSync } from 'node:sqlite';

import { quoteIdentifier } from '@zukhruf/sql/sqlite';

import {
  type RuleColumns,
  type RuleValues,
  type TableRule,
  partsView,
} from '@eltjs/elt';

import { SQLiteHistory, rowHash } from './sqlite-history.ts';
import { identifiers, rawTable } from './sqlite-identifiers.ts';
import {
  ruleColumnTypes,
  ruleValue,
  storedRuleValues,
} from './sqlite-rule-columns.ts';
import type { SQLiteView } from './sqlite-views.ts';

// The parts of a computed dataset whose rule is a table rule, in the table
// raw_<name>_parts beside the output rows of raw_<name>: one row for each
// part, unique on the key and seq, with the content columns and the place
// columns of the rule. Readers query the view <name>_parts. Each row names
// the commit that last wrote it, and the history keeps each row a commit
// replaced or removed, as for the output rows.
export class SQLitePartsTable {
  // The raw table of the parts.
  readonly name: string;
  readonly #view: ReturnType<typeof partsView>;
  readonly #key: string;
  readonly #history: SQLiteHistory;
  // Every column of a part that readers see, in table order.
  readonly #columns: readonly string[];
  // The content columns and the place columns of a part.
  readonly #ruleColumns: RuleColumns;
  readonly statement: string;

  constructor({
    dataset,
    description,
    rule,
  }: {
    dataset: string;
    description: string;
    rule: Pick<
      TableRule<unknown, RuleColumns, RuleColumns, readonly string[]>,
      'key' | 'output' | 'place'
    >;
  }) {
    this.#view = partsView({ dataset, description, rule });
    this.name = rawTable(this.#view.name);
    this.#key = rule.key.name;
    this.#history = new SQLiteHistory({
      raw: this.name,
      location: identifiers.key(this.name),
    });
    const ruleColumns = { ...rule.output, ...rule.place };
    this.#ruleColumns = ruleColumns;
    this.#columns = Object.freeze(this.#view.columns.map(({ name }) => name));
    this.statement = `CREATE TABLE ${quoteIdentifier(this.name)} (${[
      `${quoteIdentifier(rule.key.name)} TEXT NOT NULL`,
      '"seq" INTEGER NOT NULL',
      ...Object.entries(ruleColumns).map(
        ([column, { type }]) =>
          `${quoteIdentifier(column)} ${ruleColumnTypes[type]}`,
      ),
      '"committed_in" INTEGER NOT NULL',
      '"_elt_row_hash" TEXT NOT NULL',
      `PRIMARY KEY (${quoteIdentifier(rule.key.name)}, "seq")`,
    ].join(', ')}) STRICT`;
  }

  // The relations that a copy of the pipeline must not make.
  get names(): readonly string[] {
    return [this.#view.name, this.name];
  }

  // The columns of each relation of names.
  get columns(): ReadonlyMap<string, readonly string[]> {
    return new Map([
      [this.#view.name, this.#columns],
      [this.name, this.#written],
    ]);
  }

  // The relations that the declaration makes: the view, the table and its
  // history.
  get relations(): readonly string[] {
    return [...this.names, this.#history.name];
  }

  get view(): SQLiteView {
    return {
      name: this.#view.name,
      description: this.#view.description,
      columns: Object.fromEntries(
        this.#view.columns.map(({ name, description }) => [name, description]),
      ),
      query: `SELECT ${this.#columns.map(quoteIdentifier).join(', ')} FROM ${quoteIdentifier(this.name)}`,
    };
  }

  get history(): string {
    return this.#history.name;
  }

  // Makes the history with the table.
  create(database: DatabaseSync): void {
    this.#history.create(database, this.#written.map(quoteIdentifier));
  }

  // Before a new declaration replaces the table, the history keeps each of
  // its rows.
  keepAll(database: DatabaseSync, commit: () => number): void {
    if (
      database
        .prepare(`SELECT 1 FROM ${quoteIdentifier(this.name)} LIMIT 1`)
        .get() === undefined
    )
      return;
    this.create(database);
    this.#history.keep(
      database,
      commit(),
      `FROM ${quoteIdentifier(this.name)} AS "_elt_old"`,
    );
  }

  // The stored parts of key, in order.
  read(database: DatabaseSync, key: string): RuleValues<RuleColumns>[] {
    return database
      .prepare(
        `SELECT * FROM ${quoteIdentifier(this.name)} WHERE ${quoteIdentifier(this.#key)} = ? ORDER BY "seq"`,
      )
      .all(key)
      .map((row) => storedRuleValues(this.#ruleColumns, row));
  }

  // Writes the parts of key in place of its stored parts, by seq: a part
  // with the row hash of the stored part keeps its commit, another part is
  // written in the commit that commit numbers, and each stored part beyond
  // the new parts is deleted. The history keeps each part it replaces or
  // deletes. A key with no parts keeps none.
  write(
    database: DatabaseSync,
    commit: () => number,
    key: string,
    parts: readonly RuleValues<RuleColumns>[],
  ): void {
    const table = quoteIdentifier(this.name);
    const keyColumn = quoteIdentifier(this.#key);
    const stored = new Map(
      database
        .prepare(
          `SELECT "seq", "_elt_row_hash" AS "hash" FROM ${table} WHERE ${keyColumn} = ?`,
        )
        .all(key)
        .map(({ seq, hash }) => [Number(seq), String(hash)]),
    );
    const written = this.#written.map(quoteIdentifier);
    const upsert = database.prepare(
      `INSERT INTO ${table} (${written.join(', ')}) VALUES (${written.map(() => '?').join(', ')}) ON CONFLICT (${keyColumn}, "seq") DO UPDATE SET ${written
        .slice(2)
        .map((column) => `${column} = excluded.${column}`)
        .join(', ')}`,
    );
    const ruleColumns = this.#columns.slice(2);
    const hashed = this.#columns.map((name) => ({ name }));
    for (const [seq, part] of parts.entries()) {
      const row = [
        key,
        seq,
        ...ruleColumns.map((column) => ruleValue(part[column])),
      ];
      const hash = rowHash(hashed, row);
      const before = stored.get(seq);
      if (before === hash) continue;
      const number = commit();
      if (before !== undefined)
        this.#history.keep(
          database,
          number,
          `FROM ${table} AS "_elt_old" WHERE "_elt_old".${keyColumn} = ? AND "_elt_old"."seq" = ?`,
          [key, seq],
        );
      upsert.run(...row, number, hash);
    }
    if (!stored.keys().some((seq) => seq >= parts.length)) return;
    const beyond = (alias: string) =>
      `WHERE ${alias}${keyColumn} = ? AND ${alias}"seq" >= ?`;
    this.#history.keep(
      database,
      commit(),
      `FROM ${table} AS "_elt_old" ${beyond('"_elt_old".')}`,
      [key, parts.length],
    );
    database
      .prepare(`DELETE FROM ${table} ${beyond('')}`)
      .run(key, parts.length);
  }

  // The columns that each row holds.
  get #written(): readonly string[] {
    return [...this.#columns, 'committed_in', '_elt_row_hash'];
  }
}

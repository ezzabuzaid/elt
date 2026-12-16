import { quoteIdentifier } from '@zukhruf/sql/postgres';

import {
  type RuleColumns,
  type RuleValues,
  type TableRule,
  partsView,
} from '@eltjs/elt';

import { identifier } from './identifier.ts';
import { TargetComments } from './postgres-comments.ts';
import { TargetHistory, rowHash } from './postgres-history.ts';
import { rawTable } from './postgres-identifiers.ts';
import type { Transaction } from './postgres-load.ts';
import { TargetReaderView } from './postgres-reader-view.ts';
import {
  ruleColumnType,
  ruleValue,
  storedRuleValues,
} from './postgres-rule-columns.ts';
import { inWarehouse, marts, warehouse } from './postgres-schemas.ts';

// The parts of a computed dataset whose rule is a table rule, in the table
// raw_<name>_parts of _warehouse beside the output rows of raw_<name>: one row
// for each part, unique on the key and seq, with the content columns and the
// place columns of the rule. Readers query the view <name>_parts of marts.
// Each row names the commit that last wrote it, and the history
// keeps each row a commit replaced or removed, as for the output rows.
export class PostgresPartsTable {
  readonly table: string;
  readonly history: TargetHistory;
  readonly view: TargetReaderView;
  // Every column of a part with its type and its constraint, in table order.
  readonly declared: readonly {
    name: string;
    type: string;
    constraint: string;
  }[];
  readonly statement: string;
  // The relations that a copy of the pipeline must not make, qualified.
  readonly names: readonly string[];
  readonly #key: string;
  // The name of the key column, as a row of the driver names it.
  readonly #name: string;
  // Every column of a part that readers see, in table order.
  readonly #columns: readonly string[];
  // The content columns and the place columns of a part.
  readonly #ruleColumns: RuleColumns;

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
    const parts = partsView({ dataset, description, rule });
    const view = identifier(parts.name, 'parts view name');
    const name = rawTable(view);
    this.names = Object.freeze([`${marts}.${view}`, `${warehouse}.${name}`]);
    this.table = inWarehouse(name);
    this.#key = quoteIdentifier(rule.key.name);
    this.#name = rule.key.name;
    const ruleColumns = { ...rule.output, ...rule.place };
    this.#ruleColumns = ruleColumns;
    this.declared = Object.freeze([
      { name: rule.key.name, type: 'text', constraint: ' NOT NULL' },
      { name: 'seq', type: 'integer', constraint: ' NOT NULL' },
      ...Object.entries(ruleColumns).map(([column, declared]) => ({
        name: column,
        type: ruleColumnType(declared),
        constraint: '',
      })),
      { name: 'committed_in', type: 'integer', constraint: ' NOT NULL' },
      { name: '_elt_row_hash', type: 'text', constraint: ' NOT NULL' },
    ]);
    this.#columns = Object.freeze(
      this.declared.slice(0, -2).map(({ name }) => name),
    );
    this.statement = `CREATE TABLE ${this.table} (${[
      ...this.declared.map(
        ({ name, type, constraint }) =>
          `${quoteIdentifier(name)} ${type}${constraint}`,
      ),
      `PRIMARY KEY (${this.#key}, "seq")`,
    ].join(', ')})`;
    this.history = new TargetHistory(this.table);
    this.view = new TargetReaderView(
      view,
      this.table,
      this.history.qualifiedName,
      this.#columns,
      new TargetComments(
        parts.description,
        Object.fromEntries(
          parts.columns.map((column) => [column.name, column.description]),
        ),
      ),
    );
    Object.freeze(this);
  }

  // The stored parts of each of keys, in order.
  async read(
    sql: Transaction,
    keys: readonly string[],
  ): Promise<ReadonlyMap<string, readonly RuleValues<RuleColumns>[]>> {
    const parts = new Map<string, RuleValues<RuleColumns>[]>();
    for (const row of await sql.unsafe<Record<string, unknown>[]>(
      `SELECT * FROM ${this.table} WHERE ${this.#key} IN (SELECT jsonb_array_elements_text($1::text::jsonb)) ORDER BY ${this.#key}, "seq"`,
      [JSON.stringify(keys)],
    )) {
      const key = String(row[this.#name]);
      parts.set(key, [
        ...(parts.get(key) ?? []),
        storedRuleValues(this.#ruleColumns, row),
      ]);
    }
    return parts;
  }

  // Writes the parts of key in place of its stored parts, by seq: a part
  // with the row hash of the stored part keeps its commit, another part is
  // written in the commit that commit numbers, and each stored part beyond
  // the new parts is deleted. The history keeps each part it replaces or
  // deletes. A key with no parts keeps none.
  async write(
    sql: Transaction,
    commit: () => Promise<number>,
    key: string,
    parts: readonly RuleValues<RuleColumns>[],
  ): Promise<void> {
    const stored = new Map(
      (
        await sql.unsafe<{ seq: number; hash: string }[]>(
          `SELECT "seq", "_elt_row_hash" AS "hash" FROM ${this.table} WHERE ${this.#key} = $1`,
          [key],
        )
      ).map(({ seq, hash }) => [seq, hash]),
    );
    const written = this.declared.map(({ name }) => quoteIdentifier(name));
    const ruleColumns = this.#columns.slice(2);
    const hashed = this.#columns.map((name) => ({ name }));
    for (const [seq, part] of parts.entries()) {
      const row = [
        key,
        seq,
        ...ruleColumns.map((column) => ruleValue(part[column])),
      ];
      const version = rowHash(hashed, row);
      const before = stored.get(seq);
      if (before === version) continue;
      const number = await commit();
      if (before !== undefined)
        await this.history.keep(
          sql,
          number,
          this.table,
          `FROM ${this.table} AS "_elt_old" WHERE "_elt_old".${this.#key} = $1 AND "_elt_old"."seq" = $2::integer`,
          [key, String(seq)],
        );
      await sql.unsafe(
        `INSERT INTO ${this.table} (${written.join(', ')}) VALUES (${written.map((_, index) => `$${index + 1}`).join(', ')}) ON CONFLICT (${this.#key}, "seq") DO UPDATE SET ${written
          .slice(2)
          .map((column) => `${column} = excluded.${column}`)
          .join(', ')}`,
        [...row, number, version],
      );
    }
    if (!stored.keys().some((seq) => seq >= parts.length)) return;
    await this.history.remove(
      sql,
      await commit(),
      this.table,
      ` WHERE "_elt_old".${this.#key} = $1 AND "_elt_old"."seq" >= $2::integer`,
      [key, String(parts.length)],
    );
  }

  // Deletes every part of the keys, in the commit replacedIn, and the
  // history keeps them first.
  async remove(
    sql: Transaction,
    replacedIn: number,
    keys: readonly string[],
  ): Promise<void> {
    await this.history.remove(
      sql,
      replacedIn,
      this.table,
      ` WHERE "_elt_old".${this.#key} IN (SELECT jsonb_array_elements_text($1::text::jsonb))`,
      [JSON.stringify(keys)],
    );
  }
}

import type { SQLInputValue, SQLOutputValue } from 'node:sqlite';

import { Vector } from '@zukhruf/vectors';
import { fromSql, toSql } from '@zukhruf/vectors/sqlite';

import type { RuleColumn, RuleColumns, RuleValues } from '@eltjs/elt';

// The SQLite type of each kind of rule column: a vector is the bytes of
// @zukhruf/vectors/sqlite, float32 values little-endian, which sqlite-vec reads.
export const ruleColumnTypes: Readonly<Record<RuleColumn['type'], string>> = {
  text: 'TEXT',
  blob: 'BLOB',
  vector: 'BLOB',
  integer: 'INTEGER',
};

// The value of a rule column as SQLite keeps it; a column with no value is
// NULL.
export function ruleValue(
  value: RuleValues<RuleColumns>[string],
): SQLInputValue {
  return value instanceof Vector ? toSql(value) : (value ?? null);
}

// The value of a rule column as ruleValue stored it, read back: NULL is no
// value.
export function storedRuleValue(
  column: RuleColumn,
  value: SQLOutputValue,
): RuleValues<RuleColumns>[string] {
  if (value === null) return undefined;
  if (column.type === 'vector' && value instanceof Uint8Array)
    return fromSql(Vector, value);
  return typeof value === 'bigint' ? Number(value) : value;
}

// The values of the rule columns of a stored row, read back.
export function storedRuleValues(
  columns: RuleColumns,
  row: Readonly<Record<string, SQLOutputValue>>,
): RuleValues<RuleColumns> {
  return Object.fromEntries(
    Object.entries(columns).flatMap(([name, column]) => {
      const value = storedRuleValue(column, row[name] ?? null);
      return value === undefined ? [] : [[name, value]];
    }),
  );
}

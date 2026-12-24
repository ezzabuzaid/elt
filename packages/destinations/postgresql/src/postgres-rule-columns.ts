import { Vector } from '@zukhruf/vectors';
import { fromSql, toSql } from 'pgvector';

import type { RuleColumn, RuleColumns, RuleValues } from '@eltjs/elt';

import { storedText } from './postgres-text.ts';

// The Postgres type of a rule column: a vector is the vector type of
// pgvector, with the dimensions of its column.
export function ruleColumnType(column: RuleColumn): string {
  switch (column.type) {
    case 'text':
      return 'text';
    case 'blob':
      return 'bytea';
    case 'vector':
      return `vector(${column.dimensions})`;
    case 'integer':
      return 'bigint';
  }
}

// The value of a rule column as the driver sends it: bytes as bytea, a
// vector as the text of toSql of the npm package pgvector (@zukhruf/vectors
// ADR 0001), and a column with no value as NULL. The text has each float32
// value in full, so pgvector reads it back exactly.
export function ruleValue(
  value: RuleValues<RuleColumns>[string],
): string | number | Buffer | null {
  if (value instanceof Vector) return toSql(Array.from(value.values));
  if (value instanceof Uint8Array) return Buffer.from(value);
  if (typeof value === 'string') return storedText(value);
  return value ?? null;
}

// The value of a rule column as the driver reads it back: a vector from the
// text of pgvector, a bigint, which postgres.js reads as text, as a number,
// since a rule gives only safe integers, and NULL as no value.
export function storedRuleValue(
  column: RuleColumn,
  value: unknown,
): RuleValues<RuleColumns>[string] {
  const given: unknown = value;
  if (given === null || given === undefined) return undefined;
  switch (column.type) {
    case 'vector': {
      const values = fromSql(String(value));
      return Array.isArray(values) ? Vector.from(values) : undefined;
    }
    case 'integer':
      return Number(value);
    case 'blob':
      return value instanceof Uint8Array ? value : undefined;
    case 'text':
      return String(value);
  }
}

// The values of the rule columns of a stored row, read back.
export function storedRuleValues(
  columns: RuleColumns,
  row: Readonly<Record<string, unknown>>,
): RuleValues<RuleColumns> {
  return Object.fromEntries(
    Object.entries(columns).flatMap(([name, column]) => {
      const value = storedRuleValue(column, row[name]);
      return value === undefined ? [] : [[name, value]];
    }),
  );
}

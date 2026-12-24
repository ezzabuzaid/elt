import { hash } from 'node:crypto';

import { Vector } from '@zukhruf/vectors';
import { fromSql, sqlType, toSql } from '@zukhruf/vectors/sqlserver';

import type { RuleColumn, RuleColumns, RuleValues } from '@eltjs/elt';

import { quote } from './sql-server-identifiers.ts';

// The most dimensions of a float32 VECTOR that SQL Server holds (ADR 0007).
const mostDimensions = 1998;

// The type of a rule column in the raw table, as sys.columns spells it:
// text NVARCHAR(MAX), bytes VARBINARY(MAX), an integer BIGINT, and a vector
// VECTOR(n) of float32 values. A vector column of more dimensions than SQL
// Server holds is a TypeError.
export function ruleColumnType(name: string, column: RuleColumn): string {
  switch (column.type) {
    case 'text':
      return 'nvarchar(max)';
    case 'blob':
      return 'varbinary(max)';
    case 'integer':
      return 'bigint';
    case 'vector':
      if (column.dimensions > mostDimensions)
        throw new TypeError(
          `The vector column ${name} has ${column.dimensions} dimensions; a float32 VECTOR of SQL Server holds at most ${mostDimensions}`,
        );
      return sqlType(Vector, column.dimensions).toLowerCase();
  }
}

// The type that OPENJSON reads a value of the column as: bytes travel as
// base64 text, which BASE64_DECODE takes only as varchar (ADR 0011).
export function ruleBatchType(column: RuleColumn): string {
  switch (column.type) {
    case 'blob':
      return 'varchar(max)';
    case 'integer':
      return 'bigint';
    case 'text':
    case 'vector':
      return 'nvarchar(max)';
  }
}

// The stored value of what OPENJSON read as alias: base64 text decoded, and
// the JSON text of a vector cast to the type of its column.
export function ruleStored(
  name: string,
  column: RuleColumn,
  alias: string,
): string {
  switch (column.type) {
    case 'blob':
      return `BASE64_DECODE(${alias})`;
    case 'vector':
      return `CAST(${alias} AS ${ruleColumnType(name, column)})`;
    case 'text':
    case 'integer':
      return alias;
  }
}

// The value of a rule column in the form the table stores it, which the row
// hash counts: a vector as the JSON text of @zukhruf/vectors/sqlserver, and
// a column with no value as null.
export function storedValue(
  value: RuleValues<RuleColumns>[string],
): string | number | Uint8Array | null {
  if (value instanceof Vector) return toSql(value);
  return value ?? null;
}

// A stored value as JSON carries it: bytes as base64 text.
export function batchValue(
  value: string | number | Uint8Array | null,
): string | number | null {
  return value instanceof Uint8Array
    ? Buffer.from(value).toString('base64')
    : value;
}

// A column of a table of a computed dataset as sys.columns gives it.
export type Declared = {
  readonly name: string;
  readonly type: string;
  readonly required: boolean;
};

// The key hash of an output row and of each of its parts: the SHA-256, in
// lower-case hex, of the JSON array of its key, as a load hashes the key of a
// staged row (ADR 0004).
export function keyHash(key: string): string {
  return hash('sha256', JSON.stringify([key]));
}

// The select item that reads a rule column back: a vector as its JSON text,
// which fromSql of @zukhruf/vectors/sqlserver reads.
export function ruleSelected(name: string, column: RuleColumn): string {
  return column.type === 'vector'
    ? `CAST(${quote(name)} AS nvarchar(max)) AS ${quote(name)}`
    : quote(name);
}

// The value of a rule column as ruleSelected reads it back: a bigint, which
// the driver reads as text, as a number, since a rule gives only safe
// integers, and NULL as no value.
export function storedRuleValue(
  column: RuleColumn,
  value: unknown,
): RuleValues<RuleColumns>[string] {
  const given: unknown = value;
  if (given === null || given === undefined) return undefined;
  switch (column.type) {
    case 'vector':
      return fromSql(Vector, String(value));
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

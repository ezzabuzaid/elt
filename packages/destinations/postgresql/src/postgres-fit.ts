import type { StoredFit } from '@eltjs/elt';

import type { Transaction } from './postgres-load.ts';
import { fixedText } from './postgres-session.ts';
import type { PostgresTable } from './postgres-table.ts';

// A column a relation stores, with its type as Postgres spells it and
// whether it is NOT NULL.
export type StoredColumn = {
  readonly name: string;
  readonly type: string;
  readonly required: boolean;
};

export function storedColumns(
  sql: Pick<Transaction, 'unsafe'>,
  relation: string,
) {
  return sql.unsafe<StoredColumn[]>(
    'SELECT attname AS name, format_type(atttypid, atttypmod) AS type, attnotnull AS required FROM pg_attribute WHERE attrelid = to_regclass($1) AND attnum > 0 AND NOT attisdropped',
    [relation],
    fixedText,
  );
}

// Whether a stored table has the columns, types and NOT NULL the stream
// needs. The stage is built from the same column declarations, so Postgres
// spells both alike.
export async function storedFit(
  sql: Transaction,
  target: PostgresTable,
  table: string,
  stage: string,
): Promise<StoredFit> {
  const [stored, staged] = await Promise.all([
    storedColumns(sql, table),
    storedColumns(sql, `pg_temp.${stage}`),
  ]);
  return fit(target, stored, staged);
}

// Whether the columns a table stores are those the stream needs, given the
// columns of its stage.
export function fit(
  target: PostgresTable,
  stored: readonly StoredColumn[],
  staged: readonly StoredColumn[],
): StoredFit {
  if (stored.length === 0) return 'missing';
  const types = new Map(staged.map(({ name, type }) => [name, type]));
  const needed = [
    ...target.columns.map(
      (column) =>
        `${column.name} ${types.get(column.name)} ${column.isPrimaryKey}`,
    ),
    'loaded_at timestamp with time zone true',
    'committed_in integer true',
    '_elt_row_hash text false',
  ];
  const has = stored.map(
    ({ name, type, required }) => `${name} ${type} ${required}`,
  );
  return needed.sort().join('\0') === has.sort().join('\0') ? 'fits' : 'stale';
}

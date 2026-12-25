import {
  FieldShape,
  type StoredColumnShape,
  type StoredFit,
  changedShapes,
} from '@eltjs/elt';

import { identifiers } from './postgres-identifiers.ts';
import type { Transaction } from './postgres-load.ts';
import { fixedText } from './postgres-session.ts';
import type { PostgresTable } from './postgres-table.ts';
import { shapesTable } from './postgres-warehouse.ts';

// A column a relation stores, with its type as Postgres spells it, the shape
// that _warehouse records of it, and whether it is NOT NULL. A nested column
// whose shape is not recorded has none, so it fits no stream.
export type StoredColumn = StoredColumnShape & { readonly required: boolean };

// In the order of the relation's columns.
export function storedColumns(
  sql: Pick<Transaction, 'unsafe'>,
  relation: string,
) {
  return sql.unsafe<StoredColumn[]>(
    `SELECT a.attname AS name, format_type(a.atttypid, a.atttypmod) AS type, s."shape", a.attnotnull AS required
       FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid
       LEFT JOIN ${shapesTable} s ON a.atttypid = 'jsonb'::regtype AND s."table" = c.relname AND s."column" = a.attname
       WHERE a.attrelid = to_regclass($1) AND a.attnum > 0 AND NOT a.attisdropped
       ORDER BY a.attnum`,
    [relation],
    fixedText,
  );
}

// Whether a stored table has the columns, types, shapes and NOT NULL the
// stream needs. The stage is built from the same column declarations, so Postgres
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
  if (changedShapes(target.columns, stored, identifiers).size > 0)
    return 'stale';
  const spelled = (columns: readonly StoredColumn[]) =>
    columns
      .map(({ name, type, required }) => JSON.stringify([name, type, required]))
      .sort()
      .join('\0');
  return spelled(fitting(target, staged)) === spelled(stored)
    ? 'fits'
    : 'stale';
}

// The columns a table that fits the stream stores, given the columns of its
// stage, which has each of the stream's, with its type and no shape.
export function fitting(
  target: PostgresTable,
  staged: readonly StoredColumn[],
): StoredColumn[] {
  const types = new Map(staged.map(({ name, type }) => [name, type]));
  return [
    ...target.columns.map((column) => {
      const type = types.get(column.name);
      if (type === undefined)
        throw new TypeError(`The stage has no column ${column.name}`);
      return {
        name: column.name,
        type,
        shape: column.type instanceof FieldShape ? column.type.spelling : null,
        required: column.isPrimaryKey,
      };
    }),
    {
      name: 'loaded_at',
      type: 'timestamp with time zone',
      shape: null,
      required: true,
    },
    { name: 'committed_in', type: 'integer', shape: null, required: true },
    { name: '_elt_row_hash', type: 'text', shape: null, required: false },
  ];
}

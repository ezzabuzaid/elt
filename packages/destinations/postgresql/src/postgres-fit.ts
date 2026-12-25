import {
  FieldShape,
  type StoredColumnShape,
  type StoredFit,
  changedShapes,
  keptColumns,
} from '@eltjs/elt';

import { identifiers } from './postgres-identifiers.ts';
import type { Transaction } from './postgres-load.ts';
import type { TargetReaderView } from './postgres-reader-view.ts';
import { fixedText } from './postgres-session.ts';
import type { PostgresTable } from './postgres-table.ts';
import { shapesTable } from './postgres-warehouse.ts';

// A column a relation stores, with its type as Postgres spells it, the shape
// that _warehouse records of it, and whether it is NOT NULL. A nested column
// whose shape is not recorded has none, so it fits no stream.
export type StoredColumn = StoredColumnShape & { readonly required: boolean };

// In the order of the relation's columns, without a generated or an identity
// column, which only a host adds: Postgres computes its value and refuses the
// NULL that a load gives a kept column, so it is no column of elt's.
export function storedColumns(
  sql: Pick<Transaction, 'unsafe'>,
  relation: string,
) {
  return sql.unsafe<StoredColumn[]>(
    `SELECT a.attname AS name, format_type(a.atttypid, a.atttypmod) AS type, s."shape", a.attnotnull AS required
       FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid
       LEFT JOIN ${shapesTable} s ON a.atttypid = 'jsonb'::regtype AND s."table" = c.relname AND s."column" = a.attname
       WHERE a.attrelid = to_regclass($1) AND a.attnum > 0 AND NOT a.attisdropped
         AND a.attgenerated = '' AND a.attidentity = ''
       ORDER BY a.attnum`,
    [relation],
    fixedText,
  );
}

// How a stored target and its reader view compare with what the stream needs.
// The stage is built from the same column declarations, so Postgres spells both
// alike.
export async function storedFit(
  sql: Transaction,
  target: PostgresTable,
  table: string,
  stage: string,
  view: TargetReaderView,
): Promise<StoredFit> {
  const [stored, staged, [reader]] = await Promise.all([
    storedColumns(sql, table),
    storedColumns(sql, `pg_temp.${stage}`),
    view.existing(sql),
  ]);
  return targetFit(target, stored, staged, reader?.columns ?? null);
}

// The columns that the reader view of a target shows.
export const shownColumns = (target: PostgresTable): readonly string[] => [
  ...target.columns.map(({ name }) => name),
  'loaded_at',
];

// Whether a target stores each column that the stream needs, as the stream
// needs it, given the columns of its stage and those that its reader view shows,
// null when it has none. A column that the stream no longer has stays, so it
// only has to be nullable, as no load writes it, and out of the reader view.
export function targetFit(
  target: PostgresTable,
  stored: readonly StoredColumn[],
  staged: readonly StoredColumn[],
  shown: readonly string[] | null,
): StoredFit {
  if (stored.length === 0) return 'missing';
  const names = new Set(
    keptColumns(target.columns, stored, shown, identifiers).kept,
  );
  if (stored.some(({ name, required }) => required && names.has(name)))
    return 'stale';
  if (shown !== null && shown.join('\0') !== shownColumns(target).join('\0'))
    return 'stale';
  return hiddenFit(
    target,
    stored.filter(({ name }) => !names.has(name)),
    staged,
  );
}

// Whether a reload's hidden target stores exactly the columns that the stream
// needs, given the columns of its stage. A load makes it from the declaration,
// so one with others is a leftover of another shape.
export function hiddenFit(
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

// The columns that the stream needs a table to store, given the columns of its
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

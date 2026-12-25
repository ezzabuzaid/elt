import type { SqlServerQueryable } from '@zukhruf/sql/sqlserver';

import {
  type StoredColumnShape,
  type StoredFit,
  changedShapes,
  keptColumns,
} from '@eltjs/elt';

import { identifiers } from './sql-server-identifiers.ts';
import type { SqlServerTable } from './sql-server-table.ts';
import { shapesTable } from './sql-server-warehouse.ts';

// A column's type as SqlServerColumn and sqlType of
// @zukhruf/vectors/sqlserver spell it, in lower case, from sys.columns.
export const columnType = `LOWER(TYPE_NAME(c.[user_type_id])) + CASE
  WHEN TYPE_NAME(c.[user_type_id]) IN (N'nvarchar', N'nchar') THEN IIF(c.[max_length] = -1, N'(max)', CONCAT(N'(', c.[max_length] / 2, N')'))
  WHEN TYPE_NAME(c.[user_type_id]) IN (N'varchar', N'char', N'varbinary', N'binary') THEN IIF(c.[max_length] = -1, N'(max)', CONCAT(N'(', c.[max_length], N')'))
  WHEN TYPE_NAME(c.[user_type_id]) IN (N'decimal', N'numeric') THEN CONCAT(N'(', c.[precision], N',', c.[scale], N')')
  WHEN TYPE_NAME(c.[user_type_id]) IN (N'datetime2', N'datetimeoffset', N'time') THEN CONCAT(N'(', c.[scale], N')')
  WHEN TYPE_NAME(c.[user_type_id]) = N'vector' THEN CONCAT(N'(', c.[vector_dimensions], N')')
  ELSE N'' END`;

export type StoredColumn = StoredColumnShape & {
  readonly required: boolean;
};

// The columns that a table of _warehouse stores, in order, with each one's
// type, whether it is NOT NULL, and its shape when it is nested; none when the
// table does not exist. A column whose value SQL Server computes, a computed
// column or a rowversion, whose type the catalog names timestamp, is left out:
// only a host adds one, and it takes no value and no change of NOT NULL.
export async function storedColumns(
  connection: SqlServerQueryable,
  table: string,
): Promise<readonly StoredColumn[]> {
  const rows = await connection.query(
    `SELECT c.[name], ${columnType} AS [type], CAST(c.[is_nullable] AS int) AS [nullable], s.[shape]
     FROM sys.columns AS c
     LEFT JOIN ${shapesTable} AS s ON s.[table] = OBJECT_NAME(c.[object_id]) COLLATE DATABASE_DEFAULT AND s.[column] = c.[name] COLLATE DATABASE_DEFAULT
     WHERE c.[object_id] = OBJECT_ID(@table) AND c.[is_computed] = 0 AND TYPE_NAME(c.[system_type_id]) <> N'timestamp' ORDER BY c.[column_id]`,
    { table },
  );
  return rows.map(({ name, type, nullable, shape }) => ({
    name: String(name),
    type: String(type),
    required: nullable === 0,
    shape: typeof shape === 'string' ? shape : null,
  }));
}

// The table of a load, the stage whose columns spell the types that it needs,
// and the index of its key hash, or null for a table with no key.
type Compared = {
  readonly table: string;
  readonly stage: string;
  readonly keyIndex: string | null;
};

// The columns that the reader view of a target shows: the stream's, and
// loaded_at.
export const shownColumns = (target: SqlServerTable): readonly string[] => [
  ...target.columns.map(({ name }) => name),
  'loaded_at',
];

// How the target of a load compares with the stream. A column that the stream
// no longer has stays in the table, and only a NOT NULL on it, which would
// refuse the next row, makes the target stale. shown is the columns of its
// stored reader view, or null when none is stored: a view that shows others
// than the stream's makes the target stale too.
export async function targetFit(
  connection: SqlServerQueryable,
  target: SqlServerTable,
  compared: Compared,
  shown: readonly string[] | null,
): Promise<StoredFit> {
  const { fit, kept } = await declaredFit(connection, target, compared);
  const isShown =
    shown === null || shown.join('\0') === shownColumns(target).join('\0');
  return fit === 'fits' && (!isShown || kept.some(({ required }) => required))
    ? 'stale'
    : fit;
}

// How a reload's hidden target compares with the stream: a load makes it with
// exactly the declared columns, so one with others is of another shape.
export async function hiddenFit(
  connection: SqlServerQueryable,
  target: SqlServerTable,
  compared: Compared,
): Promise<StoredFit> {
  const { fit, kept } = await declaredFit(connection, target, compared);
  return fit === 'fits' && kept.length > 0 ? 'stale' : fit;
}

// Whether a stored table has the columns, types, shapes and NOT NULL the
// stream needs, and the index of its key hash, which names the key that the
// stored hashes are of, and the columns it keeps that the stream does not
// have. The stage is built from the same column declarations, so SQL Server
// spells both alike.
async function declaredFit(
  connection: SqlServerQueryable,
  target: SqlServerTable,
  { table, stage, keyIndex }: Compared,
): Promise<{ fit: StoredFit; kept: readonly StoredColumn[] }> {
  const stored = await storedColumns(connection, table);
  if (stored.length === 0) return { fit: 'missing', kept: [] };
  const names = new Set(
    keptColumns(target.columns, stored, null, identifiers).kept,
  );
  const kept = stored.filter(({ name }) => names.has(name));
  const types = new Map(
    (await storedColumns(connection, stage)).map(({ name, type }) => [
      name,
      type,
    ]),
  );
  const needed = [
    ...target.columns.map(
      (column) =>
        `${identifiers.key(column.name)} ${String(types.get(column.name))} ${String(column.isPrimaryKey)}`,
    ),
    '_elt_row bigint true',
    'loaded_at datetimeoffset(3) true',
    'committed_in bigint true',
    '_elt_row_hash binary(32) false',
    ...(keyIndex === null ? [] : ['_elt_key_hash binary(32) true']),
  ];
  const has = stored
    .filter(({ name }) => !names.has(name))
    .map(
      ({ name, type, required }) =>
        `${identifiers.key(name)} ${type} ${String(required)}`,
    );
  if (needed.sort().join('\0') !== has.sort().join('\0'))
    return { fit: 'stale', kept };
  if (changedShapes(target.columns, stored, identifiers).size > 0)
    return { fit: 'stale', kept };
  if (keyIndex === null) return { fit: 'fits', kept };
  const [index] = await connection.query(
    'SELECT 1 AS [made] FROM sys.indexes WHERE [object_id] = OBJECT_ID(@table) AND [name] = @index',
    { table, index: keyIndex },
  );
  return { fit: index === undefined ? 'stale' : 'fits', kept };
}

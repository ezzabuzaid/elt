import type { SqlServerQueryable } from '@zukhruf/sql/sqlserver';

import {
  type StoredColumnShape,
  type StoredFit,
  changedShapes,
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
// table does not exist.
export async function storedColumns(
  connection: SqlServerQueryable,
  table: string,
): Promise<readonly StoredColumn[]> {
  const rows = await connection.query(
    `SELECT c.[name], ${columnType} AS [type], CAST(c.[is_nullable] AS int) AS [nullable], s.[shape]
     FROM sys.columns AS c
     LEFT JOIN ${shapesTable} AS s ON s.[table] = OBJECT_NAME(c.[object_id]) COLLATE DATABASE_DEFAULT AND s.[column] = c.[name] COLLATE DATABASE_DEFAULT
     WHERE c.[object_id] = OBJECT_ID(@table) ORDER BY c.[column_id]`,
    { table },
  );
  return rows.map(({ name, type, nullable, shape }) => ({
    name: String(name),
    type: String(type),
    required: nullable === 0,
    shape: typeof shape === 'string' ? shape : null,
  }));
}

// Whether a stored table has the columns, types, shapes and NOT NULL the
// stream needs, and the index of its key hash, which names the key that the
// stored hashes are of. The stage is built from the same column declarations,
// so SQL Server spells both alike.
export async function storedFit(
  connection: SqlServerQueryable,
  target: SqlServerTable,
  {
    table,
    stage,
    keyIndex,
  }: { table: string; stage: string; keyIndex: string | null },
): Promise<StoredFit> {
  const stored = await storedColumns(connection, table);
  if (stored.length === 0) return 'missing';
  const types = new Map(
    (await storedColumns(connection, stage)).map(({ name, type }) => [
      name,
      type,
    ]),
  );
  const needed = [
    ...target.columns.map(
      (column) =>
        `${column.name} ${String(types.get(column.name))} ${String(column.isPrimaryKey)}`,
    ),
    '_elt_row bigint true',
    'loaded_at datetimeoffset(3) true',
    'committed_in bigint true',
    '_elt_row_hash binary(32) false',
    ...(keyIndex === null ? [] : ['_elt_key_hash binary(32) true']),
  ];
  const has = stored.map(
    ({ name, type, required }) => `${name} ${type} ${String(required)}`,
  );
  if (needed.sort().join('\0') !== has.sort().join('\0')) return 'stale';
  if (changedShapes(target.columns, stored, identifiers).size > 0)
    return 'stale';
  if (keyIndex === null) return 'fits';
  const [index] = await connection.query(
    'SELECT 1 AS [made] FROM sys.indexes WHERE [object_id] = OBJECT_ID(@table) AND [name] = @index',
    { table, index: keyIndex },
  );
  return index === undefined ? 'stale' : 'fits';
}

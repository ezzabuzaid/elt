import { readerCatalog, syncHistoryRelations } from '@eltjs/elt';

import { columnType } from './sql-server-fit.ts';
import { rawTableOf } from './sql-server-identifiers.ts';
import { now, position } from './sql-server-reader-view.ts';
import { marts } from './sql-server-schemas.ts';
import type { SqlServerView } from './sql-server-views.ts';
import {
  attempts,
  checks,
  connectionStreams,
  coverage,
  derivedStatus,
  shapesTable,
} from './sql-server-warehouse.ts';

// A string of OPENJSON has the collation of the database.
const copied = `(SELECT k.[connector], s.[stream] COLLATE Latin1_General_100_BIN2 AS [stream]
  FROM ${connectionStreams} AS k CROSS APPLY OPENJSON(k.[streams]) WITH ([stream] nvarchar(max) '$') AS s)`;

// When connector's stream last matched its upstream: the start of its last
// successful pass, or a later check that found it unchanged, each no later
// than when the source said the upstream itself was last current. NULL if it
// never succeeded. LEAST and GREATEST skip NULLs.
const currentAsOf = (connector: string, stream: string) => `(
  SELECT CASE WHEN success.[id] IS NULL THEN NULL ELSE GREATEST(LEAST(success.[started_at], success.[upstream_current_as_of]), k.[checked_at]) END
  FROM (SELECT 1 AS [one]) AS one
  OUTER APPLY (
    SELECT TOP (1) s.[id], s.[started_at], sc.[upstream_current_as_of] FROM ${coverage} AS sc
    JOIN ${attempts} AS s ON s.[id] = sc.[attempt_id]
    WHERE s.[connector] = ${connector} AND sc.[stream] = ${stream} AND sc.[status] = N'succeeded'
    ORDER BY s.[completed_at] DESC, s.[id] DESC
  ) AS success
  LEFT JOIN ${checks} AS k ON k.[connector] = ${connector} AND k.[stream] = ${stream})`;

const lastSuccess = (connector: string) => `OUTER APPLY (
  SELECT TOP (1) [id], [completed_at] FROM ${attempts}
  WHERE [connector] = ${connector} AND [status] = N'succeeded'
  ORDER BY [completed_at] DESC, [id] DESC) AS success`;

const queries: Readonly<Record<keyof typeof syncHistoryRelations, string>> = {
  sync_attempts: `SELECT [id] AS [attempt_id], [connector], [source], [started_at], [completed_at], [status], [error], [failure_type] FROM ${attempts}`,
  extraction_coverage: `SELECT c.[attempt_id], a.[connector], a.[source], a.[started_at], a.[completed_at],
    c.[stream], c.[target_table],
    CAST(IIF(OBJECT_ID(QUOTENAME(N'${marts}') + N'.' + QUOTENAME(c.[target_table]), N'V') IS NULL, 0, 1) AS bit) AS [target_exists],
    c.[sync_mode], c.[destination_sync_mode], c.[description], c.[selection],
    c.[status], c.[written_count], c.[deleted_count], c.[failures]
    FROM ${coverage} AS c JOIN ${attempts} AS a ON a.[id] = c.[attempt_id]`,
  sync_status: `SELECT a.[connector],
    a.[id] AS [latest_attempt_id], a.[started_at], a.[completed_at], a.[status], a.[error], a.[failure_type],
    success.[id] AS [last_successful_attempt_id], success.[completed_at] AS [last_successful_sync_at],
    (SELECT CASE WHEN COUNT(*) = COUNT(streams.[current_as_of]) THEN MIN(streams.[current_as_of]) END
      FROM (SELECT ${currentAsOf('a.[connector]', 'd.[stream]')} AS [current_as_of]
        FROM ${copied} AS d
        WHERE d.[connector] = a.[connector]) AS streams) AS [current_as_of]
    FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY [connector] ORDER BY [id] DESC) AS [latest] FROM ${attempts}) AS a
    ${lastSuccess('a.[connector]')}
    WHERE a.[latest] = 1`,
  stream_status: `SELECT a.[connector], c.[stream], c.[target_table],
    a.[id] AS [latest_attempt_id], a.[started_at], a.[completed_at], c.[status],
    completed.[completed_at] AS [last_completed_at],
    success.[id] AS [last_successful_attempt_id], success.[completed_at] AS [last_successful_sync_at],
    ${currentAsOf('a.[connector]', 'c.[stream]')} AS [current_as_of]
    FROM (SELECT cc.*, ROW_NUMBER() OVER (PARTITION BY ca.[connector], cc.[stream] ORDER BY ca.[id] DESC) AS [latest]
      FROM ${coverage} AS cc JOIN ${attempts} AS ca ON ca.[id] = cc.[attempt_id]) AS c
    JOIN ${attempts} AS a ON a.[id] = c.[attempt_id]
    JOIN ${copied} AS k ON k.[connector] = a.[connector] AND k.[stream] = c.[stream]
    OUTER APPLY (
      SELECT TOP (1) p.[completed_at] FROM ${coverage} AS pc
      JOIN ${attempts} AS p ON p.[id] = pc.[attempt_id]
      WHERE p.[connector] = a.[connector] AND pc.[stream] = c.[stream] AND p.[completed_at] IS NOT NULL
      ORDER BY p.[id] DESC) AS completed
    OUTER APPLY (
      SELECT TOP (1) s.[id], s.[completed_at] FROM ${coverage} AS sc
      JOIN ${attempts} AS s ON s.[id] = sc.[attempt_id]
      WHERE s.[connector] = a.[connector] AND sc.[stream] = c.[stream] AND sc.[status] = N'succeeded'
      ORDER BY s.[completed_at] DESC, s.[id] DESC) AS success
    WHERE c.[latest] = 1`,
  derived_status: `SELECT [dataset], [kind], [state], [as_of], [refreshed_at], [refreshing_since], [error], [skipped_by], [inputs], [computed], [empty], [failed], [pending], [rule] FROM ${derivedStatus}`,
};

// How readers see the sync history: what each pass declared and loaded.
// The sync history keeps no row versions, so a session that reads as of a
// position before now fails each of its views. A view cannot raise an
// error, so the condition converts the reason to int, which fails with
// error 245 and the reason in its message, also over no rows.
export const syncHistoryViews: readonly SqlServerView[] = Object.values(
  syncHistoryRelations,
).map((relation) => ({
  ...relation,
  query: `SELECT * FROM (${queries[relation.name]}) AS [history] WHERE 1 = IIF(${position} = ${now}, 1, CAST(N'The sync history cannot be read as of a position: it keeps no row versions' AS int))`,
}));

// Lists what readers of marts query, from the descriptions every load and
// publication writes there: its views, and its base tables, such as the
// passages and passage vectors that a member of a vectorizer keeps there for
// readers (ADR 0019). elt keeps each table of its own in _warehouse, so every
// base table of marts is one that readers may read. The type of a nested
// column of a reader view is its shape, which its raw table keeps.
export const catalog: SqlServerView = {
  ...readerCatalog,
  query: `SELECT IIF(o.[type] = 'V', N'view', N'table') AS [kind], o.[name] AS [name], CAST(NULL AS nvarchar(max)) AS [data_type], CAST(ep.[value] AS nvarchar(max)) AS [description]
    FROM sys.objects AS o
    LEFT JOIN sys.extended_properties AS ep ON ep.[class] = 1 AND ep.[major_id] = o.[object_id] AND ep.[minor_id] = 0 AND ep.[name] = N'MS_Description'
    WHERE o.[schema_id] = SCHEMA_ID(N'${marts}') AND o.[type] IN ('V', 'U')
    UNION ALL
    SELECT N'column', o.[name] + N'.' + c.[name], COALESCE(s.[shape], ${columnType}), CAST(ep.[value] AS nvarchar(max))
    FROM sys.objects AS o
    JOIN sys.columns AS c ON c.[object_id] = o.[object_id]
    LEFT JOIN ${shapesTable} AS s ON o.[type] = 'V' AND s.[table] = ${rawTableOf('o.[name]')} COLLATE DATABASE_DEFAULT AND s.[column] = c.[name] COLLATE DATABASE_DEFAULT
    LEFT JOIN sys.extended_properties AS ep ON ep.[class] = 1 AND ep.[major_id] = o.[object_id] AND ep.[minor_id] = c.[column_id] AND ep.[name] = N'MS_Description'
    WHERE o.[schema_id] = SCHEMA_ID(N'${marts}') AND o.[type] IN ('V', 'U')`,
};

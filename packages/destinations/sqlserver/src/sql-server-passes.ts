import {
  SqlServerColumnNotFoundError,
  SqlServerTableDoesNotExistError,
} from '@zukhruf/sql/sqlserver';

import {
  type DerivedStatusRow,
  type DerivedStatuses,
  type PassStatus,
  type StreamPassStatus,
  type TracedDerivedStatuses,
  combinedPass,
  recordedDerivedStatuses,
  recordedPassStatus,
  recordedStreamStatus,
  storedLineage,
  tracedDerivedStatuses,
} from '@eltjs/elt';
import { SqlServerDatabase } from '@eltjs/sdk-microsoft-sql-server';

import type { SqlServerLogin } from './sql-server-connection.ts';
import { identifiers } from './sql-server-identifiers.ts';
import { inMarts } from './sql-server-schemas.ts';

// The latest pass of each connection and each stream's latest outcome, as
// one result set: one statement reads one snapshot of the history when the
// database keeps row versions, and needs no SNAPSHOT transaction, which a
// database that keeps none refuses, though its history records why its
// loads failed.
const status = `SELECT * FROM (SELECT N'pass' AS [kind], CAST(NULL AS nvarchar(max)) AS [connector], CAST(NULL AS nvarchar(max)) AS [stream], [status], [started_at], [completed_at], [error], [failure_type], CAST(NULL AS datetimeoffset(3)) AS [last_completed_at], [last_successful_sync_at], [current_as_of], CAST(NULL AS nvarchar(20)) AS [upstream], CAST(NULL AS nvarchar(max)) AS [writer_id], CAST(NULL AS nvarchar(max)) AS [writer_name]
  FROM ${inMarts('sync_status')}
  UNION ALL
  SELECT N'stream', s.[connector], s.[stream], s.[status], NULL, NULL,
    (SELECT STRING_AGG(e.[error], NCHAR(10)) WITHIN GROUP (ORDER BY CAST(f.[key] AS int))
      FROM ${inMarts('extraction_coverage')} AS c
      CROSS APPLY OPENJSON(c.[failures]) AS f
      CROSS APPLY OPENJSON(f.[value]) WITH ([error] nvarchar(max) '$.error') AS e
      WHERE c.[attempt_id] = s.[latest_attempt_id] AND c.[stream] = s.[stream]),
    NULL, s.[last_completed_at], s.[last_successful_sync_at], s.[current_as_of], s.[upstream], s.[writer_id], s.[writer_name]
  FROM ${inMarts('stream_status')} AS s) AS [status]
  ORDER BY [kind], [stream] COLLATE Latin1_General_100_BIN2, [connector] COLLATE Latin1_General_100_BIN2`;

// The latest pass of the connections that the sync history of a database
// records, and each stream's latest outcome, with the errors of its failures
// in that attempt, one on each line; null and empty until the history
// recorded a pass, also while no history is installed (error 208, an
// invalid object name). The latest passes of several connections read as
// one pass, as in elt-postgresql.
export async function readPassStatus(login: SqlServerLogin): Promise<{
  readonly pass: PassStatus | null;
  readonly streams: readonly StreamPassStatus[];
}> {
  await using dataSource = new SqlServerDatabase(login).dataSource();
  let rows;
  try {
    rows = await dataSource.query(status, {});
  } catch (error) {
    if (error instanceof SqlServerTableDoesNotExistError)
      return { pass: null, streams: [] };
    throw error;
  }
  const [first, ...others] = rows
    .filter(({ kind }) => kind === 'pass')
    .map((row) =>
      recordedPassStatus({
        status: row.status,
        startedAt: instant(row.started_at),
        completedAt: optionalInstant(row.completed_at),
        error: row.error,
        failureType: row.failure_type,
        lastSucceededAt: optionalInstant(row.last_successful_sync_at),
        currentAsOf: optionalInstant(row.current_as_of),
      }),
    );
  return {
    pass: first === undefined ? null : combinedPass([first, ...others]),
    streams: rows
      .filter(({ kind }) => kind === 'stream')
      .map((row) =>
        recordedStreamStatus({
          connection: row.connector,
          stream: row.stream,
          status: row.status,
          error: row.error,
          lastCompletedAt: optionalInstant(row.last_completed_at),
          lastSucceededAt: optionalInstant(row.last_successful_sync_at),
          currentAsOf: optionalInstant(row.current_as_of),
          upstream: row.upstream,
          writerId: row.writer_id,
          writerName: row.writer_name,
        }),
      ),
  };
}

// The collation of the name of a relation can differ from the one of the
// database, which the dataset column has.
const statusColumns = `d.[kind], d.[state], d.[as_of], d.[error], d.[skipped_by], d.[inputs], d.[computed], d.[empty], d.[failed], d.[pending], d.[rule],
    IIF(EXISTS (SELECT 1 FROM sys.objects AS r
      WHERE CONCAT(SCHEMA_NAME(r.[schema_id]), N'.', r.[name]) COLLATE DATABASE_DEFAULT = d.[dataset]), 1, 0) AS [relation_exists]`;
const statusesAlone = `SELECT d.[dataset], ${statusColumns}
  FROM ${inMarts('derived_status')} AS d
  ORDER BY d.[dataset] COLLATE Latin1_General_100_BIN2`;
const statusesWithLineage = `SELECT COALESCE(d.[dataset], l.[dataset]) AS [dataset], l.[reads], l.[fingerprint], ${statusColumns}
  FROM ${inMarts('derived_status')} AS d FULL JOIN ${inMarts('derived_lineage')} AS l ON l.[dataset] = d.[dataset]
  ORDER BY COALESCE(d.[dataset], l.[dataset]) COLLATE Latin1_General_100_BIN2`;

// What the refreshes of each derived dataset of a database left, by the name
// of the dataset, which has its schema, such as marts.lengths; not complete,
// with no datasets, while no history is installed, or one whose derived_status
// has no skipped_by, which an older version installed (error 207, an invalid column
// name).
// With of, only the datasets that it names and all that they read, at any
// depth, each with what it was made from.
export async function readDerivedStatus(
  login: SqlServerLogin,
): Promise<DerivedStatuses>;
export async function readDerivedStatus(
  login: SqlServerLogin,
  options: { readonly of: readonly string[] },
): Promise<TracedDerivedStatuses>;
export async function readDerivedStatus(
  login: SqlServerLogin,
  options?: { readonly of: readonly string[] },
): Promise<DerivedStatuses | TracedDerivedStatuses> {
  if (options === undefined)
    return recordedDerivedStatuses(
      (await derivedRows(login, statusesAlone)).map(derivedStatusRow),
    );
  const rows = await derivedRows(login, statusesWithLineage);
  return tracedDerivedStatuses(
    rows.map((row) => ({
      dataset: String(row.dataset),
      status: row.kind === null ? null : derivedStatusRow(row),
      lineage: storedLineage(row.reads, row.fingerprint),
    })),
    options.of,
    (name) => identifiers.key(name),
  );
}

type Row = Readonly<Record<string, unknown>>;

async function derivedRows(
  login: SqlServerLogin,
  query: string,
): Promise<readonly Row[]> {
  await using dataSource = new SqlServerDatabase(login).dataSource();
  try {
    return await dataSource.query(query, {});
  } catch (error) {
    if (
      error instanceof SqlServerTableDoesNotExistError ||
      error instanceof SqlServerColumnNotFoundError
    )
      return [];
    throw error;
  }
}

function derivedStatusRow(row: Row): DerivedStatusRow {
  return {
    dataset: row.dataset,
    kind: row.kind,
    state: row.state,
    asOf: optionalInstant(row.as_of),
    error: row.error,
    skippedBy: row.skipped_by,
    inputs: row.inputs,
    computed: row.computed,
    empty: row.empty,
    failed: row.failed,
    pending: row.pending,
    rule: row.rule,
    relationExists: Number(row.relation_exists) === 1,
  };
}

// A datetimeoffset as the ISO text that elt-sqlite stores and gives.
function instant(value: unknown): string {
  if (value instanceof Date) return value.toISOString();
  throw new TypeError(`A sync history view gave ${String(value)} for a time`);
}

function optionalInstant(value: unknown): string | null {
  return value === null ? null : instant(value);
}

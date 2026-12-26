import type postgres from 'postgres';

import {
  type DerivedStatuses,
  type PassStatus,
  type StreamPassStatus,
  combinedPass,
  recordedDerivedStatuses,
  recordedPassStatus,
  recordedStreamStatus,
} from '@eltjs/elt';

import { inMarts } from './postgres-schemas.ts';
import { PostgresSession } from './postgres-session.ts';

type Row = Record<string, unknown>;

// The latest pass of the connections that the sync history of a database
// records, and each stream's latest outcome, with the errors of its failures
// in that attempt, one on each line; null and empty until the history
// recorded a pass, also while no history is installed. The latest passes of
// several connections read as one pass, as the passes of a SQLite file that
// several connections load do. One snapshot reads both.
export async function readPassStatus(url: string): Promise<{
  readonly pass: PassStatus | null;
  readonly streams: readonly StreamPassStatus[];
}> {
  await using session = new PostgresSession(url, 'elt-pass-status');
  try {
    return await session.sql.begin(
      'ISOLATION LEVEL REPEATABLE READ READ ONLY',
      async (sql) => {
        const [first, ...others] = (
          await sql<Row[]>`
            SELECT status, started_at, completed_at, error, failure_type,
              last_successful_sync_at, current_as_of
            FROM ${sql.unsafe(inMarts('sync_status'))}`
        ).map((row) =>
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
        const streams = await streamOutcomes(sql);
        return {
          pass: first === undefined ? null : combinedPass([first, ...others]),
          streams,
        };
      },
    );
  } catch (error) {
    if (Error.isError(error) && 'code' in error && error.code === '42P01')
      return { pass: null, streams: [] };
    throw error;
  }
}

// What the refreshes of each derived dataset of a database left, by the name
// of the dataset, which has its schema, such as marts.lengths; not complete,
// with no datasets, while no history is installed, or one whose derived_status
// has no skipped_by, which an older version installed (42703, an undefined column).
export async function readDerivedStatus(url: string): Promise<DerivedStatuses> {
  await using session = new PostgresSession(url, 'elt-derived-status');
  try {
    const rows = await session.sql<Row[]>`
      SELECT d.dataset, d.kind, d.state, d.as_of, d.error, d.skipped_by, d.inputs, d.computed,
        d.empty, d.failed, d.pending, d.rule,
        EXISTS (SELECT FROM pg_class r JOIN pg_namespace n ON n.oid = r.relnamespace
          WHERE n.nspname || '.' || r.relname = d.dataset) AS relation_exists
      FROM ${session.sql.unsafe(inMarts('derived_status'))} d
      ORDER BY d.dataset COLLATE "C"`;
    return recordedDerivedStatuses(
      rows.map((row) => ({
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
        relationExists: row.relation_exists === true,
      })),
    );
  } catch (error) {
    if (
      Error.isError(error) &&
      'code' in error &&
      (error.code === '42P01' || error.code === '42703')
    )
      return recordedDerivedStatuses([]);
    throw error;
  }
}

async function streamOutcomes(
  sql: postgres.TransactionSql,
): Promise<StreamPassStatus[]> {
  const rows = await sql<Row[]>`
    SELECT s.connector, s.stream, s.status, s.last_completed_at,
      s.last_successful_sync_at, s.current_as_of,
      s.upstream, s.writer_id, s.writer_name,
      (SELECT string_agg(f.value->>'error', E'\n' ORDER BY f.ordinality)
        FROM ${sql.unsafe(inMarts('extraction_coverage'))} c,
          jsonb_array_elements(c.failures) WITH ORDINALITY f
        WHERE c.attempt_id = s.latest_attempt_id AND c.stream = s.stream) AS error
    FROM ${sql.unsafe(inMarts('stream_status'))} s
    ORDER BY s.stream COLLATE "C", s.connector COLLATE "C"`;
  return rows.map((row) =>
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
  );
}

// A timestamptz as the ISO text that elt-sqlite stores and gives.
function instant(value: unknown): string {
  if (value instanceof Date) return value.toISOString();
  throw new TypeError(`A sync history view gave ${String(value)} for a time`);
}

function optionalInstant(value: unknown): string | null {
  return value === null ? null : instant(value);
}

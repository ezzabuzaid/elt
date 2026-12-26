import type { DatabaseSync, SQLOutputValue } from 'node:sqlite';

import { UnavailableError, open } from '@zukhruf/sqlite-open';

import {
  type DerivedStatuses,
  type PassStatus,
  type StreamPassStatus,
  combinedPass,
  recordedDerivedStatuses,
  recordedPassStatus,
  recordedStreamStatus,
} from '@eltjs/elt';

import { busyTimeout } from './busy-timeout.ts';
import { syncHistory } from './sqlite-warehouse.ts';

// The latest pass of a SQLite destination file and each stream's latest
// outcome, with the errors of its failures in that attempt, one on each line,
// as its sync history records them; null and empty until the history
// recorded a pass, and while the history in the file is one another version
// installed, and while no file is at the path. A file that several
// connections load reads as one pass, made of the latest pass of each
// connection.
export function readPassStatus(path: string): {
  readonly pass: PassStatus | null;
  readonly streams: readonly StreamPassStatus[];
} {
  using data = reader(path);
  if (data === null || syncHistory.drift(data).drift !== 'fits')
    return { pass: null, streams: [] };
  const [first, ...others] = data
    .prepare(
      'SELECT status, started_at, completed_at, error, failure_type, last_successful_sync_at, current_as_of FROM sync_status',
    )
    .all()
    .map((row) =>
      recordedPassStatus({
        status: row.status,
        startedAt: String(row.started_at),
        completedAt: text(row.completed_at),
        error: row.error,
        failureType: row.failure_type,
        lastSucceededAt: text(row.last_successful_sync_at),
        currentAsOf: text(row.current_as_of),
      }),
    );
  return {
    pass: first === undefined ? null : combinedPass([first, ...others]),
    streams: data
      .prepare(
        `SELECT s.connector, s.stream, s.status, s.last_completed_at, s.last_successful_sync_at, s.current_as_of,
          s.upstream, s.writer_id, s.writer_name,
          (SELECT group_concat(json_extract(f.value, '$.error'), char(10) ORDER BY f.key)
            FROM extraction_coverage c, json_each(c.failures) f
            WHERE c.attempt_id = s.latest_attempt_id AND c.stream = s.stream) AS error
        FROM stream_status s ORDER BY s.stream, s.connector`,
      )
      .all()
      .map((row) =>
        recordedStreamStatus({
          connection: row.connector,
          stream: row.stream,
          status: row.status,
          error: row.error,
          lastCompletedAt: text(row.last_completed_at),
          lastSucceededAt: text(row.last_successful_sync_at),
          currentAsOf: text(row.current_as_of),
          upstream: row.upstream,
          writerId: row.writer_id,
          writerName: row.writer_name,
        }),
      ),
  };
}

// What the refreshes of each derived dataset of a SQLite destination file left,
// by the name of the dataset; not complete, with no datasets, when
// readPassStatus reads no pass.
export function readDerivedStatus(path: string): DerivedStatuses {
  using data = reader(path);
  if (data === null || syncHistory.drift(data).drift !== 'fits')
    return recordedDerivedStatuses([]);
  return recordedDerivedStatuses(
    data
      .prepare(
        `SELECT d.*, EXISTS (SELECT 1 FROM sqlite_schema r
          WHERE r.type IN ('table', 'view') AND lower(r.name) = lower(d.dataset)) AS relation_exists
        FROM derived_status d ORDER BY d.dataset`,
      )
      .all()
      .map((row) => ({
        dataset: row.dataset,
        kind: row.kind,
        state: row.state,
        asOf: text(row.as_of),
        error: row.error,
        skippedBy: row.skipped_by,
        inputs: row.inputs,
        computed: row.computed,
        empty: row.empty,
        failed: row.failed,
        pending: row.pending,
        rule: row.rule,
        relationExists: row.relation_exists === 1,
      })),
  );
}

// A reader of the file, or null while no file is at the path.
function reader(path: string): DatabaseSync | null {
  try {
    return open(path, { readOnly: true, timeout: busyTimeout });
  } catch (error) {
    if (error instanceof UnavailableError) return null;
    throw error;
  }
}

function text(value: SQLOutputValue | undefined): string | null {
  if (value === undefined)
    throw new TypeError('A sync history view lacks a column it declares');
  return value === null ? null : String(value);
}

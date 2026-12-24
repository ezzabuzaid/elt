import {
  type FailureType,
  readerCatalog,
  syncHistoryRelations,
} from '@eltjs/elt';

import { literal } from './identifier.ts';
import { marts, warehouse } from './postgres-schemas.ts';
import type { PostgresView } from './postgres-views.ts';

// The tables of the history in _warehouse.
export const attempts = `${warehouse}.sync_attempts`;
export const coverage = `${warehouse}.extraction_coverage`;
export const checks = `${warehouse}.stream_checks`;
export const connectionStreams = `${warehouse}.connection_streams`;
export const unversioned = `${warehouse}._elt_unversioned`;

// The key space of the lock that the session of each running attempt holds,
// apart from the two-key locks of the checkpoints and the commit numbers.
export const attemptLock = `hashtext('elt:sync-attempt')`;

// The failure of an attempt whose session ended before the attempt had an
// outcome: the views show it at once, and the next attempt of the connection
// records it.
export const endedSession: {
  readonly error: string;
  readonly failureType: FailureType;
} = {
  error:
    'The session running this pass ended before the pass did: its process stopped, or lost the database',
  failureType: 'system',
};

// The transaction that last wrote or locked the row s of the attempts, NULL
// when none did. xmax has no epoch, but is within 2^31 of the snapshot's own
// xmax, so the signed 32-bit distance between the two gives it one.
const lastWriter = `SELECT (top + (((NULLIF(s.xmax::text::bigint, 0) - top) << 32) >> 32))::text::xid8 AS writer
            FROM (SELECT pg_snapshot_xmax(pg_current_snapshot())::text::bigint AS top) snapshot`;

// Joins one row ended to an attempt that runs while no session holds its
// lock (ADR 0020), so the query decides once for all its columns. The locks
// are of now, and the rows are of the snapshot: a pass that recorded its
// outcome in between holds no lock either, but ran in the snapshot. So the
// row is read again after the locks, an order that CASE keeps, and an attempt
// that a transaction the snapshot does not see has written still runs.
// pg_locks shows the two int4 keys as oid, with objsubid 2.
const joinEnded = (id: string, status: string) => `LEFT JOIN LATERAL (
        SELECT 'failed' AS status, ${literal(endedSession.error)} AS error, ${literal(endedSession.failureType)} AS failure_type
        WHERE CASE
          WHEN ${status} <> 'running' THEN false
          WHEN EXISTS (SELECT FROM pg_locks l
            WHERE l.locktype = 'advisory' AND l.objsubid = 2 AND l.granted
              AND l.database = (SELECT oid FROM pg_database WHERE datname = current_database())
              AND l.classid = ${attemptLock}::oid AND l.objid = hashtext(${id}::text)::oid) THEN false
          ELSE NOT EXISTS (SELECT FROM ${attempts} s CROSS JOIN LATERAL (${lastWriter}) w
            WHERE s.id = ${id} AND NOT pg_visible_in_snapshot(w.writer, pg_current_snapshot()))
        END
      ) ended ON true`;

// When connector's stream last matched its upstream: the start of its last
// successful pass, or a later check that found it unchanged, each no later
// than when the source said the upstream itself was last current. NULL if it
// never succeeded. LEAST and GREATEST skip NULLs.
const currentAsOf = (connector: string, stream: string) => `(
        SELECT CASE WHEN success.id IS NULL THEN NULL ELSE GREATEST(LEAST(success.started_at, success.upstream_current_as_of), k.checked_at) END
        FROM (SELECT 1) one
        LEFT JOIN LATERAL (
          SELECT s.id, s.started_at, sc.upstream_current_as_of FROM ${coverage} sc
          JOIN ${attempts} s ON s.id = sc.attempt_id
          WHERE s.connector = ${connector} AND sc.stream = ${stream} AND sc.status = 'succeeded'
          ORDER BY s.completed_at DESC, s.id DESC LIMIT 1
        ) success ON true
        LEFT JOIN ${checks} k ON k.connector = ${connector} AND k.stream = ${stream}
      )`;

const queries: Readonly<Record<keyof typeof syncHistoryRelations, string>> = {
  sync_attempts: `SELECT id AS attempt_id, connector, source, started_at, completed_at, status, error, failure_type FROM ${attempts}`,
  extraction_coverage: `SELECT c.attempt_id, a.connector, a.source, a.started_at,
      CASE WHEN ended.error IS NULL THEN a.completed_at ELSE a.started_at END AS completed_at,
      c.stream, c.target_table,
      EXISTS (SELECT FROM pg_class t
        WHERE t.relnamespace = '${marts}'::regnamespace AND t.relname = c.target_table AND t.relkind = 'v') AS target_exists,
      c.sync_mode, c.destination_sync_mode, c.description, c.selection,
      COALESCE(ended.status, c.status) AS status,
      c.written_count, c.deleted_count,
      CASE WHEN ended.error IS NULL THEN c.failures
        ELSE jsonb_build_array(jsonb_build_object('partition', NULL, 'error', ended.error,
          'failure_type', ended.failure_type, 'stacktrace', ended.error)) END AS failures
      FROM ${coverage} c JOIN ${attempts} a ON a.id = c.attempt_id
      ${joinEnded('c.attempt_id', 'c.status')}`,
  // Each status view picks its latest rows first, then looks up their last
  // success and currentAsOf: Postgres evaluates a select list before DISTINCT
  // ON drops a row, so the lookups would otherwise run once per attempt of the
  // whole history.
  sync_status: `SELECT a.connector,
      a.id AS latest_attempt_id, a.started_at,
      CASE WHEN ended.error IS NULL THEN a.completed_at ELSE a.started_at END AS completed_at,
      COALESCE(ended.status, a.status) AS status,
      COALESCE(ended.error, a.error) AS error, COALESCE(ended.failure_type, a.failure_type) AS failure_type,
      success.id AS last_successful_attempt_id, success.completed_at AS last_successful_sync_at,
      (SELECT CASE WHEN count(*) = count(current_as_of) THEN min(current_as_of) END
        FROM (SELECT ${currentAsOf('a.connector', 'd.stream')} AS current_as_of
          FROM ${connectionStreams} k CROSS JOIN unnest(k.streams) AS d(stream)
          WHERE k.connector = a.connector) streams) AS current_as_of
      FROM (SELECT DISTINCT ON (connector) * FROM ${attempts} ORDER BY connector, id DESC) a
      ${joinEnded('a.id', 'a.status')}
      LEFT JOIN LATERAL (
        SELECT id, completed_at FROM ${attempts}
        WHERE connector = a.connector AND status = 'succeeded'
        ORDER BY completed_at DESC, id DESC LIMIT 1
      ) success ON true
      ORDER BY a.connector`,
  stream_status: `SELECT latest.connector, latest.stream, latest.target_table,
      latest.latest_attempt_id, latest.started_at,
      CASE WHEN ended.error IS NULL THEN latest.completed_at ELSE latest.started_at END AS completed_at,
      COALESCE(ended.status, latest.status) AS status,
      completed.at AS last_completed_at,
      success.id AS last_successful_attempt_id, success.completed_at AS last_successful_sync_at,
      ${currentAsOf('latest.connector', 'latest.stream')} AS current_as_of
      FROM (SELECT DISTINCT ON (a.connector, c.stream) a.connector, c.stream, c.target_table,
          a.id AS latest_attempt_id, a.started_at, a.completed_at, c.status
        FROM ${coverage} c
        JOIN ${attempts} a ON a.id = c.attempt_id
        JOIN ${connectionStreams} k ON k.connector = a.connector AND c.stream = ANY (k.streams)
        ORDER BY a.connector, c.stream, a.id DESC) latest
      ${joinEnded('latest.latest_attempt_id', 'latest.status')}
      LEFT JOIN LATERAL (
        SELECT CASE WHEN ended.error IS NULL THEN p.completed_at ELSE p.started_at END AS at
        FROM ${coverage} pc
        JOIN ${attempts} p ON p.id = pc.attempt_id
        ${joinEnded('p.id', 'p.status')}
        WHERE p.connector = latest.connector AND pc.stream = latest.stream
          AND (p.completed_at IS NOT NULL OR ended.error IS NOT NULL)
        ORDER BY p.id DESC LIMIT 1
      ) completed ON true
      LEFT JOIN LATERAL (
        SELECT s.id, s.completed_at FROM ${coverage} sc
        JOIN ${attempts} s ON s.id = sc.attempt_id
        WHERE s.connector = latest.connector AND sc.stream = latest.stream AND sc.status = 'succeeded'
        ORDER BY s.completed_at DESC, s.id DESC LIMIT 1
      ) success ON true
      ORDER BY latest.connector, latest.stream`,
  derived_status: `SELECT dataset, kind, state, as_of, refreshed_at, refreshing_since, error, inputs, computed, empty, failed, pending, rule FROM ${warehouse}.derived_status ORDER BY dataset`,
};

// What the descriptions of the views that join ended add to elt's own.
const endedNote =
  ' An attempt whose database session ended with no outcome reads failed here, with its error, at once. Its completed_at, and the last_completed_at of its streams, is then its started_at, because the time when the session ended is not known. sync_attempts shows it running until the next attempt of its connector records the failure.';
const endedViews: ReadonlySet<keyof typeof queries> = new Set([
  'extraction_coverage',
  'sync_status',
  'stream_status',
]);

// How readers see the sync history: what each pass declared and loaded.
// The sync history keeps no row versions, so a reading as of a position
// fails each of its views: the scalar subquery is a one-time filter, which
// Postgres evaluates before it reads a row.
export const syncHistoryViews: readonly PostgresView[] = Object.values(
  syncHistoryRelations,
).map((relation) => ({
  ...relation,
  description: endedViews.has(relation.name)
    ? `${relation.description}${endedNote}`
    : relation.description,
  query: `SELECT * FROM (${queries[relation.name]}) AS "history" WHERE (SELECT ${unversioned}())`,
}));

// Lists what readers of marts query, its views, from the comments every load
// and publication writes there. A table that a person makes in marts is not
// for readers, as in the catalog of elt-sqlite.
export const catalog: PostgresView = {
  ...readerCatalog,
  query: `SELECT 'view' AS kind, c.relname::text AS name, NULL::text AS data_type,
      obj_description(c.oid, 'pg_class') AS description
    FROM pg_class c
    WHERE c.relnamespace = '${marts}'::regnamespace AND c.relkind = 'v'
    UNION ALL
    SELECT 'column', c.relname || '.' || a.attname,
      format_type(a.atttypid, a.atttypmod), col_description(c.oid, a.attnum)
    FROM pg_class c
    JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
    WHERE c.relnamespace = '${marts}'::regnamespace AND c.relkind = 'v'
    ORDER BY 2`,
};

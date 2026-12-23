import { readerCatalog, syncHistoryRelations } from '@eltjs/elt';

import { marts, warehouse } from './postgres-schemas.ts';
import type { PostgresView } from './postgres-views.ts';

// The tables of the history in _warehouse.
export const attempts = `${warehouse}.sync_attempts`;
export const coverage = `${warehouse}.extraction_coverage`;
export const checks = `${warehouse}.stream_checks`;
export const unversioned = `${warehouse}._elt_unversioned`;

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
  extraction_coverage: `SELECT c.attempt_id, a.connector, a.source, a.started_at, a.completed_at,
      c.stream, c.target_table,
      EXISTS (SELECT FROM pg_class t
        WHERE t.relnamespace = '${marts}'::regnamespace AND t.relname = c.target_table AND t.relkind = 'v') AS target_exists,
      c.sync_mode, c.destination_sync_mode, c.description, c.selection,
      c.status, c.written_count, c.deleted_count, c.failures
      FROM ${coverage} c JOIN ${attempts} a ON a.id = c.attempt_id`,
  // Each status view picks its latest rows first, then looks up their last
  // success and currentAsOf: Postgres evaluates a select list before DISTINCT
  // ON drops a row, so the lookups would otherwise run once per attempt of the
  // whole history.
  sync_status: `SELECT a.connector,
      a.id AS latest_attempt_id, a.started_at, a.completed_at, a.status, a.error, a.failure_type,
      success.id AS last_successful_attempt_id, success.completed_at AS last_successful_sync_at,
      (SELECT CASE WHEN count(*) = count(current_as_of) THEN min(current_as_of) END
        FROM (SELECT ${currentAsOf('a.connector', 'd.stream')} AS current_as_of
          FROM (SELECT DISTINCT dc.stream FROM ${coverage} dc
            JOIN ${attempts} da ON da.id = dc.attempt_id
            WHERE da.connector = a.connector) d) streams) AS current_as_of
      FROM (SELECT DISTINCT ON (connector) * FROM ${attempts} ORDER BY connector, id DESC) a
      LEFT JOIN LATERAL (
        SELECT id, completed_at FROM ${attempts}
        WHERE connector = a.connector AND status = 'succeeded'
        ORDER BY completed_at DESC, id DESC LIMIT 1
      ) success ON true
      ORDER BY a.connector`,
  stream_status: `SELECT latest.connector, latest.stream, latest.target_table,
      latest.latest_attempt_id, latest.started_at, latest.completed_at, latest.status,
      success.id AS last_successful_attempt_id, success.completed_at AS last_successful_sync_at,
      ${currentAsOf('latest.connector', 'latest.stream')} AS current_as_of
      FROM (SELECT DISTINCT ON (a.connector, c.stream) a.connector, c.stream, c.target_table,
          a.id AS latest_attempt_id, a.started_at, a.completed_at, c.status
        FROM ${coverage} c
        JOIN ${attempts} a ON a.id = c.attempt_id
        ORDER BY a.connector, c.stream, a.id DESC) latest
      LEFT JOIN LATERAL (
        SELECT s.id, s.completed_at FROM ${coverage} sc
        JOIN ${attempts} s ON s.id = sc.attempt_id
        WHERE s.connector = latest.connector AND sc.stream = latest.stream AND sc.status = 'succeeded'
        ORDER BY s.completed_at DESC, s.id DESC LIMIT 1
      ) success ON true
      ORDER BY latest.connector, latest.stream`,
  derived_status: `SELECT dataset, kind, state, as_of, refreshed_at, refreshing_since, error, inputs, computed, empty, failed, pending, rule FROM ${warehouse}.derived_status ORDER BY dataset`,
};

// How readers see the sync history: what each pass declared and loaded.
// The sync history keeps no row versions, so a reading as of a position
// fails each of its views: the scalar subquery is a one-time filter, which
// Postgres evaluates before it reads a row.
export const syncHistoryViews: readonly PostgresView[] = Object.values(
  syncHistoryRelations,
).map((relation) => ({
  ...relation,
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

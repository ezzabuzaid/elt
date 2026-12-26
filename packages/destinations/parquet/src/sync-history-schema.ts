import type { SqliteDatabase } from '@zukhruf/database/sqlite';

import type { syncHistoryRelations } from '@eltjs/elt';

// Copied from the sync history of
// packages/destinations/sqlite/src/sqlite-warehouse.ts, the first copy: mirror
// every fix in both files, and name both in the commit, until a third sync
// history in a SQLite file extracts it. docs/copied-from-elt-sqlite.md has the
// differences.

export const attempts = '"_elt_sync_attempts"';
export const coverage = '"_elt_extraction_coverage"';
export const streamUpstreams = '"_elt_stream_upstreams"';
export const connectionStreams = '"_elt_connection_streams"';

const status = `"status" TEXT NOT NULL DEFAULT 'running' CHECK ("status" IN ('running', 'succeeded', 'partial', 'failed', 'cancelled'))`;

const copied = `(SELECT k."connector", s."value" AS "stream" FROM ${connectionStreams} k, json_each(k."streams") s)`;

// Records what a source answered of a stream's upstream, a RecordedUpstream of
// a connector: current_as_of never goes back, and the rest is the last
// recorded answer. max is NULL when one of its arguments is.
export const recordUpstream = `INSERT INTO ${streamUpstreams} ("connector", "stream", "current_as_of", "upstream", "writer_id", "writer_name")
      VALUES (:connector, :stream, :current_as_of, :upstream, :writer_id, :writer_name)
      ON CONFLICT DO UPDATE SET
        "current_as_of" = max(coalesce("current_as_of", excluded."current_as_of"), coalesce(excluded."current_as_of", "current_as_of")),
        "upstream" = excluded."upstream", "writer_id" = excluded."writer_id", "writer_name" = excluded."writer_name"`;

// The destination has no derived datasets, so it has no derived_status.
type View = Exclude<keyof typeof syncHistoryRelations, 'derived_status'>;

// target_exists reads the writers that LakeState records: a clear forgets the
// writer of its table.
const queries: Readonly<Record<View, string>> = {
  sync_attempts: `SELECT "id" AS "attempt_id", "connector", "source", "started_at", "completed_at", "status", "error", "failure_type" FROM ${attempts}`,
  extraction_coverage: `SELECT c."attempt_id", a."connector", a."source", a."started_at", a."completed_at",
      c."stream", c."target_table",
      EXISTS (SELECT 1 FROM "_elt_writers" w WHERE w."target" = c."target" AND w."has_files" = 1) AS "target_exists",
      c."sync_mode", c."destination_sync_mode", c."description", c."selection",
      c."status", c."written_count", c."deleted_count", c."failures"
      FROM ${coverage} c JOIN ${attempts} a ON a."id" = c."attempt_id"`,
  sync_status: `WITH "success" AS (
        SELECT "connector", "id", "completed_at", row_number() OVER (PARTITION BY "connector" ORDER BY "completed_at" DESC, "id" DESC) AS "rank"
        FROM ${attempts} WHERE "status" = 'succeeded'
      ), "latest" AS (
        SELECT *, row_number() OVER (PARTITION BY "connector" ORDER BY "id" DESC) AS "rank" FROM ${attempts}
      )
      SELECT a."connector", a."id" AS "latest_attempt_id", a."started_at", a."completed_at", a."status", a."error", a."failure_type",
        s."id" AS "last_successful_attempt_id", s."completed_at" AS "last_successful_sync_at",
        (SELECT CASE WHEN count(*) = count(u."current_as_of") THEN min(u."current_as_of") END
          FROM ${copied} k LEFT JOIN ${streamUpstreams} u ON u."connector" = k."connector" AND u."stream" = k."stream"
          WHERE k."connector" = a."connector") AS "current_as_of"
      FROM "latest" a LEFT JOIN "success" s ON s."connector" = a."connector" AND s."rank" = 1
      WHERE a."rank" = 1 ORDER BY a."connector"`,
  stream_status: `WITH "declared" AS (
        SELECT a."connector", c."stream", c."target_table", a."id", a."started_at", a."completed_at", c."status",
          row_number() OVER (PARTITION BY a."connector", c."stream" ORDER BY a."id" DESC) AS "rank"
        FROM ${coverage} c JOIN ${attempts} a ON a."id" = c."attempt_id"
      ), "ended" AS (
        SELECT a."connector", c."stream", a."completed_at",
          row_number() OVER (PARTITION BY a."connector", c."stream" ORDER BY a."id" DESC) AS "rank"
        FROM ${coverage} c JOIN ${attempts} a ON a."id" = c."attempt_id" WHERE a."completed_at" IS NOT NULL
      ), "success" AS (
        SELECT a."connector", c."stream", a."id", a."completed_at",
          row_number() OVER (PARTITION BY a."connector", c."stream" ORDER BY a."completed_at" DESC, a."id" DESC) AS "rank"
        FROM ${coverage} c JOIN ${attempts} a ON a."id" = c."attempt_id" WHERE c."status" = 'succeeded'
      )
      SELECT d."connector", d."stream", d."target_table",
        d."id" AS "latest_attempt_id", d."started_at", d."completed_at", d."status",
        e."completed_at" AS "last_completed_at",
        s."id" AS "last_successful_attempt_id", s."completed_at" AS "last_successful_sync_at",
        u."current_as_of", u."upstream", u."writer_id", u."writer_name"
      FROM "declared" d LEFT JOIN "success" s ON s."connector" = d."connector" AND s."stream" = d."stream" AND s."rank" = 1
      LEFT JOIN "ended" e ON e."connector" = d."connector" AND e."stream" = d."stream" AND e."rank" = 1
      JOIN ${copied} k ON k."connector" = d."connector" AND k."stream" = d."stream"
      LEFT JOIN ${streamUpstreams} u ON u."connector" = d."connector" AND u."stream" = d."stream"
      WHERE d."rank" = 1 ORDER BY d."connector", d."stream"`,
};

// The passes, what each declared and loaded, and the views that show them.
// presence is the name of a pass in LakeFolder.passes, and target is the
// location of a table.
const syncHistory = {
  name: '@eltjs/elt-parquet/sync-history',
  statements: [
    `CREATE TABLE ${attempts} (
    "id" INTEGER PRIMARY KEY, "presence" TEXT NOT NULL,
    "connector" TEXT NOT NULL CHECK (trim("connector") <> ''), "source" TEXT NOT NULL,
    "started_at" TEXT NOT NULL, "completed_at" TEXT, ${status}, "error" TEXT,
    "failure_type" TEXT CHECK ("failure_type" IN ('config', 'system', 'transient')),
    CHECK (("status" = 'running') = ("completed_at" IS NULL)),
    CHECK (("status" IN ('partial', 'failed')) = ("failure_type" IS NOT NULL))
  ) STRICT`,
    `CREATE INDEX "_elt_sync_attempts_connector" ON ${attempts} ("connector", "id" DESC)`,
    `CREATE TABLE ${coverage} (
    "attempt_id" INTEGER NOT NULL REFERENCES ${attempts}("id"),
    "stream" TEXT NOT NULL, "target" TEXT NOT NULL, "target_table" TEXT NOT NULL,
    "sync_mode" TEXT NOT NULL, "destination_sync_mode" TEXT NOT NULL,
    "description" TEXT CHECK (trim("description") <> ''),
    "selection" TEXT CHECK (json_valid("selection")), ${status},
    "written_count" INTEGER CHECK ("written_count" >= 0),
    "deleted_count" INTEGER CHECK ("deleted_count" >= 0),
    "failures" TEXT NOT NULL DEFAULT '[]' CHECK (json_valid("failures")),
    CHECK (("description" IS NULL) = ("selection" IS NULL)),
    PRIMARY KEY ("attempt_id", "stream")
  ) STRICT`,
    // How current each stream is, and what its source last answered of its
    // upstream. current_as_of is NULL until the stream loaded once.
    `CREATE TABLE ${streamUpstreams} (
    "connector" TEXT NOT NULL, "stream" TEXT NOT NULL, "current_as_of" TEXT,
    "upstream" TEXT NOT NULL CHECK ("upstream" IN ('live', 'periodic', 'stopped')),
    "writer_id" TEXT, "writer_name" TEXT,
    CHECK (("upstream" = 'stopped') = ("writer_id" IS NOT NULL)),
    CHECK (("writer_id" IS NULL) = ("writer_name" IS NULL)),
    PRIMARY KEY ("connector", "stream")
  ) STRICT`,
    // The streams that each connection copies, as its last install gave them.
    `CREATE TABLE ${connectionStreams} (
    "connector" TEXT PRIMARY KEY, "streams" TEXT NOT NULL CHECK (json_type("streams") = 'array')
  ) STRICT`,
    ...Object.entries(queries).map(
      ([name, query]) => `CREATE VIEW "${name}" AS ${query}`,
    ),
  ],
};

// Two installs at once do no harm: the database makes each object once, in a
// transaction that waits for another one.
export function provisionSyncHistory(database: SqliteDatabase): void {
  database.provision(syncHistory, { rows: 'keep' });
}

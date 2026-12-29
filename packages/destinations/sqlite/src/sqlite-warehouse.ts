import { SqliteDeclaration } from '@zukhruf/schema-drift/sqlite';
import { quoteIdentifier } from '@zukhruf/sql/sqlite';

import { readerCatalog, syncHistoryRelations } from '@eltjs/elt';

import type { SQLiteView } from './sqlite-views.ts';

// The objects of a destination's file whose shape no stream decides. This
// file holds each statement that makes one, and builds their declarations;
// the modules that read and write the objects import their names from here.
// It imports no module that checks the declaration.

export function viewDefinition(view: SQLiteView): string {
  return `CREATE VIEW ${quoteIdentifier(view.name)} AS ${view.query}`;
}

// How the file numbers its commits. The epoch names the numbering: the first
// load writes its row, so a file made again, or tables that an apply with
// rows: 'replace' made again, start a numbering of their own. min_valid is
// the oldest position that the history still reads, as SQL Server's
// MIN_VALID_VERSION, and expired_by says what set it last: the retention, or
// a clear that forgot the rows of its table.
export const epochs = '"_elt_epoch"';
export const loads = '"_elt_loads"';
export const commits = '"_elt_commits"';
export const numberingTables = new SqliteDeclaration(
  [
    `CREATE TABLE ${epochs} ("id" INTEGER PRIMARY KEY CHECK ("id" = 1), "epoch" TEXT NOT NULL, "min_valid" INTEGER NOT NULL DEFAULT 0, "expired_by" TEXT CHECK ("expired_by" IN ('retention', 'clear'))) STRICT`,
    `CREATE TABLE ${loads} ("id" INTEGER PRIMARY KEY AUTOINCREMENT, "connector" TEXT, "dataset" TEXT, "opened_at" TEXT NOT NULL, "closed_at" TEXT, CHECK (("connector" IS NULL) <> ("dataset" IS NULL))) STRICT`,
    `CREATE TABLE ${commits} ("number" INTEGER PRIMARY KEY AUTOINCREMENT, "load" INTEGER NOT NULL REFERENCES ${loads} ("id"), "committed_at" TEXT NOT NULL) STRICT`,
    `CREATE INDEX "_elt_commits_load" ON ${commits} ("load", "number")`,
  ],
  { name: '@eltjs/elt-sqlite/numbering' },
);

// The owner of each target, beside the table it guards, and the partitions
// of each open reload.
export const writersTable = '"_elt_writers"';
export const reloadsTable = '"_elt_reloads"';
// The spelling of the shape of each list and object column of each table that
// a writer made.
export const shapesTable = '"_elt_shapes"';
// The chunks of the files of the copies: a rowid table, as SQLite advises for
// rows as large as a chunk.
export const filesTable = '"_elt_files"';
// Which table keeps the replaced rows of which target, by the target's
// location, so a reader finds the history of each target.
export const histories = '_elt_histories';
// SQLite has no COMMENT ON. Relation and column meanings live here instead,
// and the catalog view shows them to readers.
export const descriptions = '"_elt_descriptions"';
// One row for each derived dataset of the file: what its refreshes left,
// which readers see through the view derived_status.
export const derivedStatus = '"_elt_derived_status"';
// One row for each derived dataset of the file: what it was made from, which
// readDerivedStatus gives. SQLite takes two names that differ in ASCII case for
// one relation, so they have one row.
export const derivedLineage = '"_elt_derived_lineage"';

export const attempts = '"_elt_sync_attempts"';
export const coverage = '"_elt_extraction_coverage"';
export const streamUpstreams = '"_elt_stream_upstreams"';
export const connectionStreams = '"_elt_connection_streams"';

const status = `"status" TEXT NOT NULL DEFAULT 'running' CHECK ("status" IN ('running', 'succeeded', 'partial', 'failed', 'cancelled'))`;

const copied = `(SELECT k."connector", s."value" AS "stream" FROM ${connectionStreams} k, json_each(k."streams") s)`;

// Records what a source answered of a stream's upstream, a RecordedUpstream of
// a connector: current_as_of never goes back, and the rest follows the last
// recorded answer. max is NULL when one of its arguments is.
export const recordUpstream = `INSERT INTO ${streamUpstreams} ("connector", "stream", "current_as_of", "upstream", "writer_id", "writer_name")
      VALUES (:connector, :stream, :current_as_of, :upstream, :writer_id, :writer_name)
      ON CONFLICT DO UPDATE SET
        "current_as_of" = max(coalesce("current_as_of", excluded."current_as_of"), coalesce(excluded."current_as_of", "current_as_of")),
        "upstream" = excluded."upstream", "writer_id" = excluded."writer_id", "writer_name" = excluded."writer_name"`;

// The same relations Postgres publishes; SQLite ranks with window functions
// where Postgres uses DISTINCT ON and LATERAL.
const queries: Readonly<Record<keyof typeof syncHistoryRelations, string>> = {
  sync_attempts: `SELECT "id" AS "attempt_id", "connector", "source", "started_at", "completed_at", "status", "error", "failure_type" FROM ${attempts}`,
  extraction_coverage: `SELECT c."attempt_id", a."connector", a."source", a."started_at", a."completed_at",
      c."stream", c."target_table",
      EXISTS (SELECT 1 FROM sqlite_schema t WHERE t."type" = 'view' AND lower(t."name") = lower(c."target_table")) AS "target_exists",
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
  derived_status: `SELECT "dataset", "kind", "state", "as_of", "refreshed_at", "refreshing_since", "error", "skipped_by", "inputs", "computed", "empty", "failed", "pending", "rule" FROM ${derivedStatus} ORDER BY "dataset"`,
};

// How readers see the sync history: what each pass declared and loaded.
export const syncHistoryViews: readonly SQLiteView[] = Object.values(
  syncHistoryRelations,
).map((relation) => ({ ...relation, query: queries[relation.name] }));

// The whole history as this version reads it: its tables, the
// derived_status that its view shows, the lineage of the derived datasets, and
// its views. A file whose history
// another version made has no history this version can read until the host
// applies the warehouse again.
export const syncHistory = new SqliteDeclaration(
  [
    `CREATE TABLE ${attempts} (
    "id" INTEGER PRIMARY KEY,
    "connector" TEXT NOT NULL CHECK (trim("connector") <> ''), "source" TEXT NOT NULL,
    "started_at" TEXT NOT NULL, "completed_at" TEXT, ${status}, "error" TEXT,
    "failure_type" TEXT CHECK ("failure_type" IN ('config', 'system', 'transient')),
    CHECK (("status" = 'running') = ("completed_at" IS NULL)),
    CHECK (("status" IN ('partial', 'failed')) = ("failure_type" IS NOT NULL))
  ) STRICT`,
    `CREATE INDEX "_elt_sync_attempts_connector" ON ${attempts} ("connector", "id" DESC)`,
    `CREATE TABLE ${coverage} (
    "attempt_id" INTEGER NOT NULL REFERENCES ${attempts}("id"),
    "stream" TEXT NOT NULL, "target_table" TEXT NOT NULL,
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
    `CREATE TABLE ${derivedStatus} (
    "dataset" TEXT PRIMARY KEY,
    "kind" TEXT NOT NULL CHECK ("kind" IN ('view', 'computed')),
    "state" TEXT NOT NULL CHECK ("state" IN ('waiting', 'refreshing', 'current', 'failed', 'skipped')),
    "as_of" TEXT, "refreshed_at" TEXT, "refreshing_since" TEXT, "error" TEXT,
    "inputs" INTEGER, "computed" INTEGER, "empty" INTEGER, "failed" INTEGER, "pending" INTEGER,
    "rule" TEXT, "skipped_by" TEXT,
    CHECK (("state" = 'skipped') = ("skipped_by" IS NOT NULL))
  ) STRICT`,
    `CREATE TABLE ${derivedLineage} (
    "dataset" TEXT PRIMARY KEY COLLATE NOCASE,
    "relations" TEXT NOT NULL CHECK (json_type("relations") = 'array'),
    "reads" TEXT CHECK (json_type("reads") = 'array'), "fingerprint" TEXT,
    "definition" TEXT, "claim" TEXT,
    CHECK ("reads" IS NOT NULL OR "fingerprint" IS NULL),
    CHECK ("claim" IS NOT NULL OR "definition" IS NULL)
  ) STRICT`,
    ...syncHistoryViews.map(viewDefinition),
  ],
  { name: '@eltjs/elt-sqlite/sync-history' },
);

// What readers of the file can query: every described view and its columns,
// from what loads, publications and installs wrote in _elt_descriptions.
export const catalogView: SQLiteView = {
  ...readerCatalog,
  query: `SELECT 'view' AS "kind", s."name" AS "name", NULL AS "data_type", d."description" AS "description"
            FROM sqlite_schema s JOIN ${descriptions} d ON d."relation" = s."name" AND d."column" = ''
            WHERE s."type" = 'view'
            UNION ALL
            SELECT 'column', s."name" || '.' || c."column", c."data_type", c."description"
            FROM sqlite_schema s JOIN ${descriptions} d ON d."relation" = s."name" AND d."column" = ''
            JOIN ${descriptions} c ON c."relation" = s."name" AND c."column" <> ''
            WHERE s."type" = 'view'
            ORDER BY 2`,
};

// The descriptions and the catalog view that lists them: what a file needs
// to take published views and show them to its readers. The warehouse
// composes it; a host whose file holds only views, and no load, applies this
// alone with rows: 'keep', so its file holds no table of a load. It has the
// warehouse's name, so the warehouse can later take that file: apply refuses
// an object whose ledger row another name owns.
export const catalog = new SqliteDeclaration(
  [
    `CREATE TABLE ${descriptions} ("relation" TEXT NOT NULL COLLATE NOCASE, "column" TEXT NOT NULL COLLATE NOCASE, "data_type" TEXT, "description" TEXT NOT NULL, PRIMARY KEY ("relation", "column")) STRICT`,
    viewDefinition(catalogView),
  ],
  { name: '@eltjs/elt-sqlite/warehouse' },
);

/**
 * The objects of a destination's file whose shape no stream decides: the
 * numbering of the commits, the tables of the writers, of the reloads, of the
 * shapes, of the files and of the histories, the catalog, and the sync history
 * with derived_status, the lineage of the derived datasets, and its views. The checkpoint store of @zukhruf/checkpoint
 * makes its own tables in the file at its first operation. The host applies
 * it to the file before the first load and again after each upgrade, with
 * rows: 'keep' to keep the history: `warehouse.apply(open(path), { rows:
 * 'keep' })`, with open of @zukhruf/sqlite-open. A load, a clear, the file
 * storage, a refresh and the sync history's install only check it, and throw
 * SchemaDriftError for a missing or stale object.
 * The tables, views and indexes of each stream are the destination's own
 * output, made at load.
 */
export const warehouse = new SqliteDeclaration(
  [
    ...numberingTables.statements,
    `CREATE TABLE ${writersTable} ("target" TEXT PRIMARY KEY, "writer" TEXT NOT NULL) STRICT`,
    `CREATE TABLE ${reloadsTable} ("target" TEXT PRIMARY KEY, "partitions" TEXT NOT NULL) STRICT`,
    `CREATE TABLE ${shapesTable} ("table" TEXT NOT NULL COLLATE NOCASE, "column" TEXT NOT NULL COLLATE NOCASE, "shape" TEXT NOT NULL, PRIMARY KEY ("table", "column")) STRICT`,
    `CREATE TABLE ${filesTable} ("scope" TEXT NOT NULL, "name" TEXT NOT NULL, "n" INTEGER NOT NULL, "bytes" BLOB NOT NULL, PRIMARY KEY ("scope", "name", "n")) STRICT`,
    `CREATE TABLE ${quoteIdentifier(histories)} ("target" TEXT PRIMARY KEY, "history" TEXT NOT NULL) STRICT`,
    ...catalog.statements,
    ...syncHistory.statements,
  ],
  { name: '@eltjs/elt-sqlite/warehouse' },
);

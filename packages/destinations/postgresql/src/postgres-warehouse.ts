import { PostgresDeclaration } from '@zukhruf/schema-drift/postgres';
import { quoteIdentifier } from '@zukhruf/sql/postgres';

import { readerCatalog } from '@eltjs/elt';

import { literal } from './identifier.ts';
import { derivedStatus } from './postgres-derived-status.ts';
import { historyPrefix } from './postgres-identifiers.ts';
import { commits, epochs, loads, numbers } from './postgres-numbering.ts';
import {
  inMarts,
  inWarehouse,
  marts,
  warehouse as schema,
} from './postgres-schemas.ts';
import {
  attempts,
  connectionStreams,
  coverage,
  streamUpstreams,
  syncHistoryViews,
  unversioned,
} from './postgres-sync-history-schema.ts';
import type { PostgresView } from './postgres-views.ts';

// The tables in _warehouse where each writer keeps the owner of its target,
// the partitions of its open reload, and the shape of each nested column, as
// its spelling, in one row for each table that has the column: a target, its
// hidden target and its history. Postgres has one type for every nested value,
// jsonb, so its own catalog cannot tell one shape from another.
export const writersTable = inWarehouse('_elt_writers');
export const reloadsTable = inWarehouse('_elt_reloads');
export const shapesTable = inWarehouse('_elt_shapes');
// One row for each derived dataset of the database: what it was made from, which
// readDerivedStatus gives.
export const derivedLineage = inWarehouse('derived_lineage');
// The chunks of the files of the copies (ADR 0010).
export const filesTable = inWarehouse('_elt_files');

// The shape of the column a of the reader view c: NULL for a scalar. A reader
// view is the one view that reads the history of its target, whose columns
// have the target's shapes, so a view that a host builds over the tables shows
// no shape that its own expressions may have changed.
const readerShape = `(SELECT s."shape" FROM pg_rewrite r
      JOIN pg_depend d ON d.classid = 'pg_rewrite'::regclass AND d.objid = r.oid AND d.refclassid = 'pg_class'::regclass
      JOIN pg_class t ON t.oid = d.refobjid AND t.relnamespace = '${schema}'::regnamespace AND starts_with(t.relname, '${historyPrefix}')
      JOIN ${shapesTable} s ON s."table" = t.relname AND s."column" = a.attname
      WHERE r.ev_class = c.oid LIMIT 1)`;

// Lists what readers of marts query, its views, from the comments every load
// and publication writes there, and with the shape of each nested column,
// which the engine calls jsonb. A table that a person makes in marts is not
// for readers, as in the catalog of elt-sqlite.
const catalog: PostgresView = {
  ...readerCatalog,
  query: `SELECT 'view' AS kind, c.relname::text AS name, NULL::text AS data_type,
      obj_description(c.oid, 'pg_class') AS description
    FROM pg_class c
    WHERE c.relnamespace = '${marts}'::regnamespace AND c.relkind = 'v'
    UNION ALL
    SELECT 'column', c.relname || '.' || a.attname,
      coalesce(${readerShape}, format_type(a.atttypid, a.atttypmod)), col_description(c.oid, a.attnum)
    FROM pg_class c
    JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
    WHERE c.relnamespace = '${marts}'::regnamespace AND c.relkind = 'v'
    ORDER BY 2`,
};

// The views of marts that every warehouse has, the sync history and the
// catalog, in the order of their dependencies: each view, then the comments
// that describe it and its columns, which the catalog lists.
const warehouseViews = [...syncHistoryViews, catalog].flatMap(
  ({ name, query, description, columns }) => [
    `CREATE VIEW ${inMarts(name)} AS ${query}`,
    `COMMENT ON VIEW ${inMarts(name)} IS ${literal(description)}`,
    ...Object.entries(columns).map(
      ([column, text]) =>
        `COMMENT ON COLUMN ${inMarts(name)}.${quoteIdentifier(column)} IS ${literal(text)}`,
    ),
  ],
);

/**
 * The objects of a warehouse whose shape no stream decides: the schemas
 * _warehouse and marts, the sync history, derived_status and derived_lineage,
 * the numbering of the commits, the tables of the writers, of the open reloads,
 * of the recorded shapes and of the files, and the views of the sync history
 * and the catalog in marts with their descriptions, with the ledger of
 * @zukhruf/schema-drift in _warehouse. The checkpoint store of
 * @zukhruf/checkpoint makes its own tables in _warehouse at its first
 * operation. The host applies it before a pass, and grants its reader roles
 * after (grantReading). Each load, install, clear and file storage only checks
 * it, and throws SchemaDriftError for a missing or stale object. The tables,
 * views and indexes of each stream are the destination's own output, made at
 * load.
 */
export const warehouse = new PostgresDeclaration(
  [
    `CREATE SCHEMA ${schema}`,
    // The tables and the function of the sync history, derived_status and the lineage.
    `CREATE TABLE ${attempts} (
      id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
      connector text NOT NULL CHECK (btrim(connector) <> ''), source text NOT NULL,
      started_at timestamptz NOT NULL,
      completed_at timestamptz,
      status text NOT NULL DEFAULT 'running' CHECK (status IN ('running', 'succeeded', 'partial', 'failed', 'cancelled')),
      error text,
      failure_type text CHECK (failure_type IN ('config', 'system', 'transient')),
      CHECK ((status = 'running') = (completed_at IS NULL)),
      CHECK ((status IN ('partial', 'failed')) = (failure_type IS NOT NULL))
    )`,
    // The text between the $$ is the function's body, which the checksum of
    // the ledger covers with its spaces: keep it as it is.
    `CREATE FUNCTION ${unversioned}() RETURNS boolean LANGUAGE plpgsql STABLE AS $$
  BEGIN
    IF coalesce(current_setting('elt.position', true), '') <> '' THEN
      RAISE EXCEPTION 'The sync history cannot be read as of a position: it keeps no row versions';
    END IF;
    RETURN true;
  END $$`,
    `CREATE INDEX sync_attempts_connector ON ${attempts} (connector, id DESC)`,
    `CREATE TABLE ${coverage} (
      attempt_id bigint NOT NULL REFERENCES ${attempts}(id),
      stream text NOT NULL, target_table text NOT NULL,
      sync_mode text NOT NULL, destination_sync_mode text NOT NULL,
      description text CHECK (btrim(description) <> ''), selection jsonb,
      CHECK ((description IS NULL) = (selection IS NULL)),
      status text NOT NULL DEFAULT 'running' CHECK (status IN ('running', 'succeeded', 'partial', 'failed', 'cancelled')),
      written_count bigint CHECK (written_count >= 0), deleted_count bigint CHECK (deleted_count >= 0),
      failures jsonb NOT NULL DEFAULT '[]',
      PRIMARY KEY (attempt_id, stream)
    )`,
    // How current each stream is, and what its source last answered of its
    // upstream. current_as_of is NULL until the stream loaded once.
    `CREATE TABLE ${streamUpstreams} (
      connector text NOT NULL, stream text NOT NULL, current_as_of timestamptz,
      upstream text NOT NULL CHECK (upstream IN ('live', 'periodic', 'stopped')),
      writer_id text, writer_name text,
      CHECK ((upstream = 'stopped') = (writer_id IS NOT NULL)),
      CHECK ((writer_id IS NULL) = (writer_name IS NULL)),
      PRIMARY KEY (connector, stream)
    )`,
    // The streams that each connection copies, as its last install gave them.
    `CREATE TABLE ${connectionStreams} (
      connector text PRIMARY KEY, streams text[] NOT NULL
    )`,
    `CREATE TABLE ${derivedStatus} (
      dataset text PRIMARY KEY,
      kind text NOT NULL CHECK (kind IN ('view', 'computed')),
      state text NOT NULL CHECK (state IN ('waiting', 'refreshing', 'current', 'failed', 'skipped')),
      as_of timestamptz, refreshed_at timestamptz, refreshing_since timestamptz, error text,
      inputs bigint, computed bigint, empty bigint, failed bigint, pending bigint,
      rule text, skipped_by text,
      CHECK ((state = 'skipped') = (skipped_by IS NOT NULL))
    )`,
    `CREATE TABLE ${derivedLineage} (
      dataset text PRIMARY KEY, relations text[] NOT NULL, reads text[], fingerprint text,
      CHECK (reads IS NOT NULL OR fingerprint IS NULL)
    )`,
    // How the database numbers its commits. The epoch names the numbering:
    // the first load of a database writes its row, so a database made again
    // starts a numbering of its own. min_valid is the oldest commit that a
    // reading can read as of: a change of the type of a column that is not a
    // widening expires each position before its commit. A number is an
    // integer, so the sequence fails at its end rather than wrap to a number
    // that names another commit.
    `CREATE TABLE ${epochs} ("id" integer PRIMARY KEY CHECK ("id" = 1), "epoch" text NOT NULL, "min_valid" integer NOT NULL DEFAULT 0, "expired_by" text CHECK ("expired_by" IN ('retention', 'type', 'clear')))`,
    `CREATE TABLE ${loads} ("id" bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, "connector" text, "dataset" text, "opened_at" timestamptz NOT NULL, "closed_at" timestamptz, CHECK (("connector" IS NULL) <> ("dataset" IS NULL)))`,
    `CREATE INDEX "_elt_loads_open" ON ${loads} ("connector", "dataset") WHERE "closed_at" IS NULL`,
    `CREATE SEQUENCE ${numbers} AS integer`,
    `CREATE TABLE ${commits} ("number" integer PRIMARY KEY, "load" bigint NOT NULL REFERENCES ${loads} ("id"), "committed_at" timestamptz NOT NULL)`,
    `CREATE INDEX "_elt_commits_load" ON ${commits} ("load", "number")`,
    `CREATE TABLE ${writersTable} ("target" TEXT PRIMARY KEY, "writer" TEXT NOT NULL)`,
    `CREATE TABLE ${reloadsTable} ("target" TEXT PRIMARY KEY, "partitions" TEXT NOT NULL)`,
    `CREATE TABLE ${shapesTable} ("table" TEXT NOT NULL, "column" TEXT NOT NULL, "shape" TEXT NOT NULL, PRIMARY KEY ("table", "column"))`,
    `CREATE TABLE ${filesTable} ("scope" TEXT NOT NULL, "name" TEXT NOT NULL, "n" BIGINT NOT NULL, "bytes" BYTEA NOT NULL, PRIMARY KEY ("scope", "name", "n"))`,
    `CREATE SCHEMA ${marts}`,
    ...warehouseViews,
  ],
  { name: '@eltjs/elt-postgresql/warehouse', ledgerSchema: schema },
);

import { SqlServerDeclaration } from '@zukhruf/schema-drift/sqlserver';

import { quote } from './sql-server-identifiers.ts';
import {
  inWarehouse,
  marts,
  warehouse as schema,
} from './sql-server-schemas.ts';

// The file that holds the statements of a declaration builds and exports it
// (#6876), and the modules that read and write these objects take their
// names from here. It imports only leaf modules, so no module that imports
// it is imported back.

// The numbering, in _warehouse beside the sync history, so one numbering
// orders the commits of every load of the database (ADR 0002).
export const epochs = inWarehouse('_elt_epoch');
export const loads = inWarehouse('_elt_loads');
export const commits = inWarehouse('_elt_commits');
// The tables where each writer keeps the owner of its target, the partitions
// of its open reload, and the shapes of its nested columns, whose type in
// sys.columns is that of any text.
export const writersTable = inWarehouse('_elt_writers');
export const reloadsTable = inWarehouse('_elt_reloads');
export const shapesTable = inWarehouse('_elt_shapes');
// The chunks of the files of the copies (ADR 0015).
export const filesTable = inWarehouse('_elt_files');
// The tables of the sync history, and the status of each derived dataset.
export const attempts = inWarehouse('sync_attempts');
export const coverage = inWarehouse('extraction_coverage');
export const streamUpstreams = inWarehouse('stream_upstreams');
export const connectionStreams = inWarehouse('connection_streams');
export const derivedStatus = inWarehouse('derived_status');
// What each derived dataset was made from, which readDerivedStatus gives.
export const derivedLineage = inWarehouse('derived_lineage');

// A name of a connection or a stream compares by its code points, as in
// Postgres. A key of text of any length is unique by its SHA-256 (ADR 0004).
// A statement finds the row of a name by keyOf of its parameter, so it seeks
// the primary key and locks only that row: a statement that compares the
// names reads each row of the table with an update lock, and two connections
// that record at the same time wait for the rows of each other (error 1205).
const name = 'nvarchar(max) COLLATE Latin1_General_100_BIN2';
export const keyOf = (value: string) =>
  `CAST(HASHBYTES('SHA2_256', ${value}) AS binary(32))`;
const key = (column: string) => `${keyOf(`[${column}]`)} PERSISTED NOT NULL`;
const statuses = `(N'running', N'succeeded', N'partial', N'failed', N'cancelled')`;

/**
 * The objects of a warehouse whose shape no stream decides: the schemas
 * _warehouse and marts, the numbering of the commits, the tables of the
 * writers, the reloads, the shapes and the files, the sync history and
 * derived_status, the lineage of the derived datasets, with the ledger of @zukhruf/schema-drift in _warehouse. The
 * checkpoint store of @zukhruf/checkpoint makes its own tables in _warehouse
 * at its first operation. The host applies it before the first pass and after each
 * upgrade, on a SqlServerDataSource of its own, with rows: 'keep'.
 * Each load, clear, install, file storage, refresh and checkpoints() only
 * checks it, and throws SchemaDriftError for a missing or stale object. The
 * tables, views and indexes of each stream are the destination's own output,
 * made at load.
 */
export const warehouse = new SqlServerDeclaration(
  [
    `CREATE SCHEMA ${quote(schema)}`,
    // The number of a commit is the rowversion of its row in _elt_commits,
    // which the commit inserts before it changes a row; no other table of
    // the destination has a rowversion column. The epoch names the
    // numbering, and mark names the copy of the database that gave it: a
    // restored copy gives numbers again that the original gave, so it starts
    // a new epoch. A name of a connection compares by its code points, as in
    // Postgres; a dataset as committedSince compares it.
    `CREATE TABLE ${epochs} ([id] int NOT NULL PRIMARY KEY CHECK ([id] = 1), [epoch] nvarchar(36) NOT NULL, [mark] nvarchar(400) NOT NULL, [min_valid] bigint NOT NULL DEFAULT 0, [expired_by] nvarchar(20) NULL CHECK ([expired_by] IN (N'retention', N'type', N'clear')))`,
    `CREATE TABLE ${loads} ([id] bigint IDENTITY(1, 1) NOT NULL PRIMARY KEY, [connector] nvarchar(max) COLLATE Latin1_General_100_BIN2 NULL, [dataset] nvarchar(max) COLLATE Latin1_General_100_BIN2 NULL, [opened_at] datetimeoffset(3) NOT NULL, [closed_at] datetimeoffset(3) NULL, CHECK (([connector] IS NULL AND [dataset] IS NOT NULL) OR ([connector] IS NOT NULL AND [dataset] IS NULL)))`,
    `CREATE TABLE ${commits} ([number] rowversion NOT NULL PRIMARY KEY, [load] bigint NOT NULL REFERENCES ${loads} ([id]), [committed_at] datetimeoffset(3) NOT NULL)`,
    `CREATE INDEX [_elt_commits_load] ON ${commits} ([load], [number])`,
    `CREATE TABLE ${writersTable} ([target] nvarchar(128) NOT NULL PRIMARY KEY, [writer] nvarchar(max) NOT NULL)`,
    `CREATE TABLE ${reloadsTable} ([target] nvarchar(128) NOT NULL PRIMARY KEY, [partitions] nvarchar(max) NOT NULL)`,
    `CREATE TABLE ${shapesTable} ([table] nvarchar(128) NOT NULL, [column] nvarchar(128) NOT NULL, [shape] nvarchar(max) NOT NULL, PRIMARY KEY ([table], [column]))`,
    // A scope and a name compare by their bytes, as in SQLite and Postgres:
    // the collation of a database can ignore case, and then a.PDF and a.pdf,
    // the same bytes with two extensions, would be one file (ADR 0015).
    `CREATE TABLE ${filesTable} ([scope] char(64) COLLATE Latin1_General_BIN2 NOT NULL, [name] varchar(128) COLLATE Latin1_General_BIN2 NOT NULL, [n] bigint NOT NULL, [bytes] varbinary(max) NOT NULL, PRIMARY KEY ([scope], [name], [n]))`,
    `CREATE TABLE ${attempts} (
      [id] bigint IDENTITY(1, 1) NOT NULL PRIMARY KEY,
      [connector] ${name} NOT NULL CHECK (TRIM([connector]) <> N''), [source] nvarchar(max) NOT NULL,
      [started_at] datetimeoffset(3) NOT NULL, [completed_at] datetimeoffset(3) NULL,
      [status] nvarchar(20) NOT NULL DEFAULT N'running' CHECK ([status] IN ${statuses}),
      [error] nvarchar(max) NULL,
      [failure_type] nvarchar(20) NULL CHECK ([failure_type] IN (N'config', N'system', N'transient')),
      CHECK (([status] = N'running' AND [completed_at] IS NULL) OR ([status] <> N'running' AND [completed_at] IS NOT NULL)),
      CHECK (([status] IN (N'partial', N'failed') AND [failure_type] IS NOT NULL) OR ([status] NOT IN (N'partial', N'failed') AND [failure_type] IS NULL)))`,
    `CREATE TABLE ${coverage} (
      [attempt_id] bigint NOT NULL REFERENCES ${attempts} ([id]),
      [stream] ${name} NOT NULL, [stream_key] AS ${key('stream')}, [target_table] nvarchar(128) NOT NULL,
      [sync_mode] nvarchar(20) NOT NULL, [destination_sync_mode] nvarchar(20) NOT NULL,
      [description] nvarchar(max) NULL CHECK (TRIM([description]) <> N''), [selection] json NULL,
      CHECK (([description] IS NULL AND [selection] IS NULL) OR ([description] IS NOT NULL AND [selection] IS NOT NULL)),
      [status] nvarchar(20) NOT NULL DEFAULT N'running' CHECK ([status] IN ${statuses}),
      [written_count] bigint NULL CHECK ([written_count] >= 0), [deleted_count] bigint NULL CHECK ([deleted_count] >= 0),
      [failures] json NOT NULL DEFAULT N'[]',
      PRIMARY KEY ([attempt_id], [stream_key]))`,
    // How current each stream is, and what its source last answered of its
    // upstream. current_as_of is NULL until the stream loaded once.
    `CREATE TABLE ${streamUpstreams} (
      [connector] ${name} NOT NULL, [connector_key] AS ${key('connector')},
      [stream] ${name} NOT NULL, [stream_key] AS ${key('stream')},
      [current_as_of] datetimeoffset(3) NULL,
      [upstream] nvarchar(20) NOT NULL CHECK ([upstream] IN (N'live', N'periodic', N'stopped')),
      [writer_id] nvarchar(max) NULL, [writer_name] nvarchar(max) NULL,
      CHECK (([upstream] = N'stopped' AND [writer_id] IS NOT NULL AND [writer_name] IS NOT NULL) OR ([upstream] <> N'stopped' AND [writer_id] IS NULL AND [writer_name] IS NULL)),
      PRIMARY KEY ([connector_key], [stream_key]))`,
    // The streams that each connection copies, as its last install gave them.
    `CREATE TABLE ${connectionStreams} (
      [connector] ${name} NOT NULL, [connector_key] AS ${key('connector')},
      [streams] json NOT NULL, PRIMARY KEY ([connector_key]))`,
    // One row for each derived dataset of the database: what its refreshes
    // left, which readers see through marts.derived_status.
    `CREATE TABLE ${derivedStatus} (
      [dataset] nvarchar(300) NOT NULL PRIMARY KEY,
      [kind] nvarchar(20) NOT NULL CHECK ([kind] IN (N'view', N'computed')),
      [state] nvarchar(20) NOT NULL CHECK ([state] IN (N'waiting', N'refreshing', N'current', N'failed', N'skipped')),
      [as_of] datetimeoffset(3) NULL, [refreshed_at] datetimeoffset(3) NULL, [refreshing_since] datetimeoffset(3) NULL, [error] nvarchar(max) NULL,
      [inputs] bigint NULL, [computed] bigint NULL, [empty] bigint NULL, [failed] bigint NULL, [pending] bigint NULL,
      [rule] nvarchar(max) NULL, [skipped_by] nvarchar(300) NULL,
      CHECK (([state] = N'skipped' AND [skipped_by] IS NOT NULL) OR ([state] <> N'skipped' AND [skipped_by] IS NULL)))`,
    `CREATE TABLE ${derivedLineage} (
      [dataset] nvarchar(300) NOT NULL PRIMARY KEY, [relations] nvarchar(max) NOT NULL,
      [reads] nvarchar(max) NULL, [fingerprint] char(64) NULL,
      [definition] char(64) NULL, [claim] char(36) NULL,
      CHECK ([reads] IS NOT NULL OR [fingerprint] IS NULL),
      CHECK ([claim] IS NOT NULL OR [definition] IS NULL))`,
    `CREATE SCHEMA ${quote(marts)}`,
  ],
  { name: '@eltjs/elt-sqlserver/warehouse', ledgerSchema: schema },
);

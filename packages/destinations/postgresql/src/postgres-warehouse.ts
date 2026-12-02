import { PostgresCheckpointStore } from '@zukhruf/checkpoint/postgres';
import { PostgresDeclaration } from '@zukhruf/schema-drift/postgres';

import { quote } from './identifier.ts';
import { numberingStatements } from './postgres-numbering.ts';
import {
  inMarts,
  inWarehouse,
  marts,
  warehouse as schema,
} from './postgres-schemas.ts';
import {
  catalog,
  syncHistoryStatements,
  syncHistoryViews,
} from './postgres-sync-history-schema.ts';

// The tables in _warehouse where each writer keeps the owner of its target
// and the partitions of its open reload.
export const writersTable = inWarehouse('_elt_writers');
export const reloadsTable = inWarehouse('_elt_reloads');
// The chunks of the files of the copies (ADR 0010).
export const filesTable = inWarehouse('_elt_files');

// A text as a Postgres string constant: COMMENT takes no bind parameter.
const literal = (text: string) => `'${text.replaceAll("'", "''")}'`;

// The views of marts that every warehouse has, the sync history and the
// catalog, in the order of their dependencies: each view, then the comments
// that describe it and its columns, which the catalog lists.
const warehouseViews = [...syncHistoryViews, catalog].flatMap(
  ({ name, query, description, columns }) => [
    `CREATE VIEW ${inMarts(name)} AS ${query}`,
    `COMMENT ON VIEW ${inMarts(name)} IS ${literal(description)}`,
    ...Object.entries(columns).map(
      ([column, text]) =>
        `COMMENT ON COLUMN ${inMarts(name)}.${quote(column)} IS ${literal(text)}`,
    ),
  ],
);

/**
 * The objects of a warehouse whose shape no stream decides: the schemas
 * _warehouse and marts, the sync history, the numbering of the commits, the
 * tables of the writers and of the files, the checkpoints of the copies, and
 * the views of the sync history and the catalog in marts with their
 * descriptions, with the ledger of @zukhruf/schema-drift in _warehouse. The
 * host applies it before a pass, and grants its reader roles after
 * (grantReading). Each load, install, clear and file storage only checks it,
 * and throws SchemaDriftError for a missing or stale object. The tables,
 * views and indexes of each stream are the destination's own output, made at
 * load.
 */
export const warehouse = new PostgresDeclaration(
  [
    `CREATE SCHEMA ${schema}`,
    ...syncHistoryStatements,
    ...numberingStatements,
    `CREATE TABLE ${writersTable} ("target" TEXT PRIMARY KEY, "writer" TEXT NOT NULL)`,
    `CREATE TABLE ${reloadsTable} ("target" TEXT PRIMARY KEY, "partitions" TEXT NOT NULL)`,
    `CREATE TABLE ${filesTable} ("scope" TEXT NOT NULL, "name" TEXT NOT NULL, "n" BIGINT NOT NULL, "bytes" BYTEA NOT NULL, PRIMARY KEY ("scope", "name", "n"))`,
    ...PostgresCheckpointStore.declaration(schema).statements,
    `CREATE SCHEMA ${marts}`,
    ...warehouseViews,
  ],
  { ledgerSchema: schema },
);

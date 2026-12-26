import type { PostgresQueryable } from '@zukhruf/sql/postgres';

import { type CopyRecord, readStoredFileFields } from '@eltjs/elt';

import { TargetHistory } from './postgres-history.ts';
import { hiddenTable } from './postgres-identifiers.ts';
import { commitOnce, expireBefore } from './postgres-numbering.ts';
import { inMarts, inWarehouse } from './postgres-schemas.ts';
import { swapTimeout } from './postgres-session.ts';
import { forgetShapes } from './postgres-shapes.ts';
import {
  copiesTable,
  reloadsTable,
  writersTable,
} from './postgres-warehouse.ts';

// Records the copy that loads a target, in the transaction of its commit:
// the target, its connection, stream, writer and reader view, and its stored
// files as JSON.
export const recordingCopy = `INSERT INTO ${copiesTable} ("target", "connection", "stream", "writer", "relation", "files")
  VALUES ($1, $2, $3, $4, $5, $6::text::jsonb)
  ON CONFLICT ("target") DO UPDATE SET "connection" = excluded."connection", "stream" = excluded."stream", "writer" = excluded."writer", "relation" = excluded."relation", "files" = excluded."files"`;

// The row of a copy: a commit of another copy records itself in its place.
const ofCopy = `"target" = $1 AND "connection" = $2 AND "writer" = $3`;
const keyed = ({ location, connection, writer }: CopyRecord) => [
  location,
  connection,
  writer,
];

const stored = async (queryable: PostgresQueryable, table: string) => {
  const [row] = await queryable.query(
    'SELECT to_regclass($1) IS NOT NULL AS "stored"',
    [table],
  );
  return row?.stored === true;
};

// The copies that a connection loaded, with how many rows each target holds.
export async function recordedCopies(
  queryable: PostgresQueryable,
  connection: string,
): Promise<{ readonly record: CopyRecord; readonly rows: number }[]> {
  const copies = [];
  for (const row of await queryable.query(
    `SELECT "target", "stream", "writer", "relation", "files"::text AS "files" FROM ${copiesTable} WHERE "connection" = $1 ORDER BY "relation"`,
    [connection],
  )) {
    const record = {
      connection,
      stream: String(row.stream),
      writer: String(row.writer),
      location: String(row.target),
      relation: String(row.relation),
      files: readStoredFileFields(JSON.parse(String(row.files))),
    };
    const target = inWarehouse(record.location);
    const [counted] = (await stored(queryable, target))
      ? await queryable.query(`SELECT count(*) AS "rows" FROM ${target}`, [])
      : [];
    copies.push({ record, rows: Number(counted?.rows ?? 0) });
  }
  return copies;
}

// Drops the target of a copy inside the transaction of queryable, and gives
// whether it was still the copy's. The lock on the row of the copy holds a
// commit that takes the target over until the drop ends. The rows are
// forgotten, as a clear forgets them. An object of the host that reads the
// target stops its drop, so the target is emptied then.
export async function dropCopy(
  queryable: PostgresQueryable,
  record: CopyRecord,
  { at, retention }: { at: Date; retention: Temporal.Duration },
): Promise<boolean> {
  const [held] = await queryable.query(
    `SELECT 1 AS "held" FROM ${copiesTable} WHERE ${ofCopy} FOR UPDATE`,
    keyed(record),
  );
  if (held === undefined) return false;
  const { location, connection } = record;
  const target = inWarehouse(location);
  const history = new TargetHistory(target);
  const hidden = hiddenTable(target);
  if (await stored(queryable, target)) {
    const committedIn = await commitOnce(queryable, connection, at, retention);
    await queryable.query(`SET LOCAL lock_timeout = '${swapTimeout}'`, []);
    await dropTarget(queryable, record, history);
    await expireBefore(queryable, committedIn, 'clear');
  }
  await queryable.query(`DROP TABLE IF EXISTS ${inWarehouse(hidden)}`, []);
  await queryable.query(forgetShapes(hidden), []);
  for (const owned of [reloadsTable, writersTable])
    await queryable.query(`DELETE FROM ${owned} WHERE "target" = $1`, [
      location,
    ]);
  return true;
}

// Drops the target with its history and its reader view, or empties it when an
// object of the host still depends on one of them (2BP01), in one block, whose
// EXCEPTION rolls its own drops back.
async function dropTarget(
  queryable: PostgresQueryable,
  { location, relation }: CopyRecord,
  history: TargetHistory,
): Promise<void> {
  const target = inWarehouse(location);
  const view = inMarts(relation);
  // The reader view is the view of its name that reads the history of the
  // target, so a view that a host made under the name since stays.
  const [own] = await queryable.query(
    `SELECT 1 AS "own" FROM pg_rewrite r
     JOIN pg_depend d ON d.classid = 'pg_rewrite'::regclass AND d.objid = r.oid AND d.refclassid = 'pg_class'::regclass
     WHERE r.ev_class = to_regclass($1) AND d.refobjid = to_regclass($2) LIMIT 1`,
    [view, history.qualifiedName],
  );
  await queryable.query(
    `DO $elt$ BEGIN
       ${own === undefined ? '' : `DROP VIEW ${view};`}
       DROP TABLE ${target};
       DROP TABLE ${history.qualifiedName};
     EXCEPTION WHEN dependent_objects_still_exist THEN
       DELETE FROM ${target};
       DELETE FROM ${history.qualifiedName};
     END $elt$`,
    [],
  );
  if (await stored(queryable, target)) return;
  await queryable.query(forgetShapes(location), []);
  await queryable.query(forgetShapes(history.name), []);
}

// Forgets the record of a copy, unless another copy loads its target now.
export async function forgetCopy(
  queryable: PostgresQueryable,
  record: CopyRecord,
): Promise<void> {
  await queryable.query(
    `DELETE FROM ${copiesTable} WHERE ${ofCopy}`,
    keyed(record),
  );
}

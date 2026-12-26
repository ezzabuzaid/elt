import type { SqlServerQueryable } from '@zukhruf/sql/sqlserver';

import { type CopyRecord, readStoredFileFields } from '@eltjs/elt';

import { TargetHistory } from './sql-server-history.ts';
import {
  hiddenTable,
  identifiers,
  rawTable,
} from './sql-server-identifiers.ts';
import { commitOnce, expireBefore } from './sql-server-numbering.ts';
import { inMarts, inWarehouse } from './sql-server-schemas.ts';
import { forgetShapes } from './sql-server-shapes.ts';
import {
  copiesTable,
  reloadsTable,
  writersTable,
} from './sql-server-warehouse.ts';

// Records the copy that loads the raw table target, in the transaction of its
// commit, after its owner, whose row the commit holds locked.
export async function recordCopy(
  connection: SqlServerQueryable,
  target: string,
  copy: Omit<CopyRecord, 'location'>,
): Promise<void> {
  await connection.query(
    `DELETE FROM ${copiesTable} WHERE [target] = @target;
     INSERT INTO ${copiesTable} ([target], [connection], [stream], [writer], [relation], [files])
     VALUES (@target, @connection, @stream, @writer, @relation, @files);`,
    { ...copy, target, files: JSON.stringify(copy.files) },
  );
}

// The row of a copy: a commit of another copy records itself in its place.
const ofCopy = `[target] = @location AND [connection] = @connection AND [writer] = @writer`;
const keyed = ({ location, connection, writer }: CopyRecord) => ({
  location,
  connection,
  writer,
});

const stored = async (connection: SqlServerQueryable, table: string) => {
  const [row] = await connection.query(
    `SELECT IIF(OBJECT_ID(@table, N'U') IS NULL, 0, 1) AS [made]`,
    { table },
  );
  return row?.made === 1;
};

// The copies that a connection loaded, with how many rows each target holds.
export async function recordedCopies(
  queryable: SqlServerQueryable,
  connection: string,
): Promise<{ readonly record: CopyRecord; readonly rows: number }[]> {
  const copies = [];
  for (const row of await queryable.query(
    `SELECT [target], [stream], [writer], [relation], [files] FROM ${copiesTable} WHERE [connection] = @connection ORDER BY [relation]`,
    { connection },
  )) {
    const record = {
      connection,
      stream: String(row.stream),
      writer: String(row.writer),
      location: identifiers.key(String(row.target)),
      relation: String(row.relation),
      files: readStoredFileFields(JSON.parse(String(row.files))),
    };
    const target = inWarehouse(rawTable(record.relation));
    const [counted] = (await stored(queryable, target))
      ? await queryable.query(
          `SELECT COUNT_BIG(*) AS [rows] FROM ${target}`,
          {},
        )
      : [];
    copies.push({ record, rows: Number(counted?.rows ?? 0) });
  }
  return copies;
}

// Drops the target of a copy inside the transaction of connection, and gives
// whether it was still the copy's. The lock on the row of the copy holds a
// commit that takes the target over until the drop ends. The rows are
// forgotten, as a clear forgets them. SQL Server drops a table under the views
// that read it, so the target is emptied in place of dropped when an object of
// the host reads it, its history or its reader view, or refers to its rows.
export async function dropCopy(
  connection: SqlServerQueryable,
  record: CopyRecord,
  { at, retention }: { at: Date; retention: Temporal.Duration },
): Promise<boolean> {
  const [held] = await connection.query(
    `SELECT 1 AS [held] FROM ${copiesTable} WITH (UPDLOCK, HOLDLOCK) WHERE ${ofCopy}`,
    keyed(record),
  );
  if (held === undefined) return false;
  const raw = rawTable(record.relation);
  const target = inWarehouse(raw);
  const history = new TargetHistory(target);
  const hidden = hiddenTable(target);
  if (await stored(connection, target)) {
    const committedIn = await commitOnce(
      connection,
      record.connection,
      at,
      retention,
    );
    const view = inMarts(record.relation);
    // The reader view is the view of its name that reads the history of the
    // target, so a view that a host made under the name since is the host's.
    const [found] = await connection.query(
      `DECLARE @own int = (SELECT TOP (1) d.[referencing_id] FROM sys.sql_expression_dependencies AS d
         WHERE d.[referencing_id] = OBJECT_ID(@view, N'V') AND d.[referenced_id] = OBJECT_ID(@history));
       SELECT IIF(@own IS NULL, 0, 1) AS [own],
         IIF(EXISTS (SELECT 1 FROM sys.sql_expression_dependencies AS d
             WHERE d.[referenced_id] IN (OBJECT_ID(@target), OBJECT_ID(@history), @own)
               AND d.[referencing_id] NOT IN (OBJECT_ID(@target), OBJECT_ID(@history), ISNULL(@own, 0)))
           OR EXISTS (SELECT 1 FROM sys.foreign_keys WHERE [referenced_object_id] = OBJECT_ID(@target)), 1, 0) AS [read]`,
      { view, target, history: history.qualifiedName },
    );
    if (found?.read === 1) {
      await connection.query(`DELETE FROM ${target}`, {});
      await connection.query(`DELETE FROM ${history.qualifiedName}`, {});
    } else {
      if (found?.own === 1) await connection.query(`DROP VIEW ${view}`, {});
      await connection.query(`DROP TABLE ${target}`, {});
      await connection.query(
        `DROP TABLE IF EXISTS ${history.qualifiedName}`,
        {},
      );
      await forgetShapes(connection, raw);
      await forgetShapes(connection, history.name);
    }
    await expireBefore(connection, committedIn, 'clear');
  }
  await connection.query(`DROP TABLE IF EXISTS ${inWarehouse(hidden)}`, {});
  await forgetShapes(connection, hidden);
  for (const owned of [reloadsTable, writersTable])
    await connection.query(`DELETE FROM ${owned} WHERE [target] = @target`, {
      target: raw,
    });
  return true;
}

// Forgets the record of a copy, unless another copy loads its target now.
export async function forgetCopy(
  connection: SqlServerQueryable,
  record: CopyRecord,
): Promise<void> {
  await connection.query(
    `DELETE FROM ${copiesTable} WHERE ${ofCopy}`,
    keyed(record),
  );
}

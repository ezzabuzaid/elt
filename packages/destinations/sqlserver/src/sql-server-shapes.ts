import type { SqlServerQueryable } from '@zukhruf/sql/sqlserver';

import type { StoredColumnShape } from '@eltjs/elt';

import { shapesTable } from './sql-server-warehouse.ts';

// Keeps the shape of each nested column of a table of _warehouse, by its
// spelling, in the transaction that makes, changes or swaps the table. The
// shapes that the table had go.
export async function recordShapes(
  connection: SqlServerQueryable,
  table: string,
  columns: readonly Pick<StoredColumnShape, 'name' | 'shape'>[],
): Promise<void> {
  const nested = columns.flatMap(({ name, shape }) =>
    shape === null ? [] : [[name, shape]],
  );
  await connection.query(
    `DELETE FROM ${shapesTable} WHERE [table] = @table;
     INSERT INTO ${shapesTable} ([table], [column], [shape])
       SELECT @table, j.[column], j.[shape] FROM OPENJSON(@nested) WITH ([column] nvarchar(128) '$[0]', [shape] nvarchar(max) '$[1]') AS j;`,
    { table, nested: JSON.stringify(nested) },
  );
}

// Forgets the shapes of a table that goes, or whose name another table takes.
export async function forgetShapes(
  connection: SqlServerQueryable,
  table: string,
): Promise<void> {
  await connection.query(`DELETE FROM ${shapesTable} WHERE [table] = @table`, {
    table,
  });
}

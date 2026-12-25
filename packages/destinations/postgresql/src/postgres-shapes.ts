import type { StoredColumnShape } from '@eltjs/elt';

import { literal } from './identifier.ts';
import { shapesTable } from './postgres-warehouse.ts';

// The statements that record the shapes of columns of the table named table,
// so it has a row for each nested one and none for another.
export function recordShapes(
  table: string,
  columns: readonly Pick<StoredColumnShape, 'name' | 'shape'>[],
): string[] {
  const scalars = columns
    .filter(({ shape }) => shape === null)
    .map(({ name }) => literal(name));
  const nested = columns.flatMap(({ name, shape }) =>
    shape === null ? [] : [`(${[table, name, shape].map(literal).join(', ')})`],
  );
  return [
    ...(scalars.length === 0
      ? []
      : [
          `DELETE FROM ${shapesTable} WHERE "table" = ${literal(table)} AND "column" IN (${scalars.join(', ')})`,
        ]),
    ...(nested.length === 0
      ? []
      : [
          `INSERT INTO ${shapesTable} ("table", "column", "shape") VALUES ${nested.join(', ')} ON CONFLICT ("table", "column") DO UPDATE SET "shape" = excluded."shape"`,
        ]),
  ];
}

// The statement that forgets the shapes of a table that is dropped.
export const forgetShapes = (table: string) =>
  `DELETE FROM ${shapesTable} WHERE "table" = ${literal(table)}`;

// The statements that give the shapes of the table named from to the name to,
// which it takes.
export const renameShapes = (from: string, to: string) => [
  forgetShapes(to),
  `UPDATE ${shapesTable} SET "table" = ${literal(to)} WHERE "table" = ${literal(from)}`,
];

import type { SchemaElement } from 'hyparquet';

import type { ParquetColumn } from './parquet-column.ts';
import { identifiers } from './parquet-identifiers.ts';

// The type of each column, and of each element inside one, by its path in the
// schema of the file, such as lines.list.element.sku. A field that an object
// of an array gains or loses is a path of its own, since DuckDB joins the
// objects of two files by the names of their fields, as it joins the rows.
// Whether a value may be null is not part of its type.
export function columnTypes(
  columns: readonly ParquetColumn[],
): ReadonlyMap<string, string> {
  const types = new Map<string, string>();
  const elements = columns.flatMap((column) => column.elements).values();
  const read = (parent: string, count: number): void => {
    for (const element of elements.take(count)) {
      const path = `${parent}${identifiers.key(element.name)}`;
      types.set(path, spellType(element));
      read(`${path}.`, element.num_children ?? 0);
    }
  };
  read('', columns.length);
  return types;
}

function spellType(element: SchemaElement): string {
  return JSON.stringify({
    ...element,
    name: undefined,
    num_children: undefined,
    repetition_type: undefined,
  });
}

import type { DeclaredFormat } from '../formats/declared-format.ts';
import type { Identifiers } from '../identifiers.ts';
import { FieldShape } from './field-shape.ts';
import { ScalarShape } from './scalar-shape.ts';
import type { Shape } from './shape.ts';

export type StoredColumnShape = {
  readonly name: string;
  // In the store's own words: TEXT, jsonb, nvarchar(max).
  readonly type: string;
  // The spelling that the destination recorded of a list or an object, or null
  // when it recorded none, as of a scalar.
  readonly shape: string | null;
};

// Each declared column that a table stores in another shape, by its name and in
// the order declared, with the sentence that says how the two differ. A list or
// an object whose shape is not recorded differs. Two scalars never do: each
// destination compares their types itself. A changed shape refuses the stored
// rows only when one of them holds a value of the column, which the destination
// asks its store.
export function changedShapes(
  declared: readonly {
    readonly name: string;
    // A string is a scalar kind of the destination's own, such as timestamp.
    readonly type: string | DeclaredFormat | Shape;
  }[],
  stored: Iterable<StoredColumnShape>,
  identifiers: Identifiers,
): ReadonlyMap<string, string> {
  const columns = new Map<string, StoredColumnShape>();
  for (const column of stored)
    columns.set(identifiers.key(column.name), column);
  const changed = new Map<string, string>();
  for (const { name, type } of declared) {
    const column = columns.get(identifiers.key(name));
    if (column === undefined || column.shape === nestedSpelling(type)) continue;
    const had =
      column.shape === null
        ? `${column.type} with no recorded shape`
        : column.shape;
    changed.set(
      name,
      `column ${name} is ${had} in the table, and is ${spelled(type)} in the stream`,
    );
  }
  return changed;
}

const nestedSpelling = (type: string | DeclaredFormat | Shape) =>
  type instanceof FieldShape && type.kind !== 'scalar' ? type.spelling : null;

function spelled(type: string | DeclaredFormat | Shape): string {
  if (typeof type === 'string') return type;
  return type instanceof FieldShape
    ? type.spelling
    : new ScalarShape(type).spelling;
}

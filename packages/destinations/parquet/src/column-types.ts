import type { Shape } from '@eltjs/elt';

import type { ParquetColumn } from './parquet-column.ts';
import { identifiers } from './parquet-identifiers.ts';

// The type of a column: the storage, which two types share only when they are
// the same, and the spelling, which a refusal of another type says.
type ColumnType = {
  readonly name: string;
  readonly storage: string;
  readonly spelling: string;
};

// The type of each column by the key of its name. Whether the column may be
// null is not part of its type, since an older file that has no null reads the
// same.
export type ColumnTypes = ReadonlyMap<string, ColumnType>;

export const columnTypes = (columns: readonly ParquetColumn[]): ColumnTypes =>
  new Map(
    columns.map((column) => [identifiers.key(column.name), columnType(column)]),
  );

function columnType({ name, shape, elements }: ParquetColumn): ColumnType {
  // A scalar is what its element of the file is, so integer and int64 are one
  // type.
  if (shape.kind === 'scalar')
    return {
      name,
      storage: JSON.stringify(
        elements.map((element) => ({
          ...element,
          name: undefined,
          repetition_type: undefined,
        })),
      ),
      spelling: shape.spelling,
    };
  // Each change inside a list or an object is a change of its type: a field
  // that an object gains or loses, whether an item or a field may be null, and
  // the name that a field has in the file. DuckDB joins the objects of two files
  // by those names, and of two fields that would take one name, such as Name
  // and name, the order of the declaration decides which one gets it.
  const renamed = [...renames(shape)].toSorted();
  const spelling =
    renamed.length === 0
      ? shape.spelling
      : `${shape.spelling} (${renamed.join(', ')})`;
  return { name, storage: spelling, spelling };
}

// The path of each field inside a shape that has another name in the file, with
// that name: "Unit price" as Unit_price.
function* renames(shape: Shape, parent = ''): Generator<string> {
  if (shape.kind === 'list') yield* renames(shape.item, parent);
  if (shape.kind !== 'struct') return;
  const fields = shape.fields.map((field) => ({ ...field, field: field.name }));
  for (const [{ field, shape }, name] of identifiers.columns(fields)) {
    const path = `${parent}${JSON.stringify(field)}`;
    if (name !== field) yield `${path} as ${name}`;
    yield* renames(shape, `${path}.`);
  }
}

import { declaredFields } from './shapes/declared-shape.ts';
import type { Shape } from './shapes/shape.ts';
import type { Stream } from './stream.ts';

// A column of a stream's JSON Schema: the shape of its values, and whether the
// field may be null or absent.
export type SchemaColumn = {
  readonly field: string;
  readonly shape: Shape;
  readonly nullable: boolean;
  readonly optional: boolean;
};

// The columns that a destination of engine infers from the JSON Schema of a
// stream, in the order of its properties. Each destination makes its own
// column of each.
export function schemaColumns(
  { properties, required }: Stream['jsonSchema'],
  engine: string,
): readonly SchemaColumn[] {
  if (properties === undefined)
    throw new TypeError(
      `${engine} requires an object schema with explicit properties`,
    );
  const requiredFields = new Set(required);
  return declaredFields({ properties, required }, `${engine} schema`).map(
    ({ name, shape, nullable }) => ({
      field: name,
      shape,
      nullable,
      optional: !requiredFields.has(name),
    }),
  );
}

// Refuses an explicit column of a target that holds a field the stream's
// schema does not describe; a column that reads a file holds what its read
// gives. A stream that declares no properties lets its explicit columns
// stand alone.
export function requireDescribed(
  stream: Stream,
  columns: readonly { readonly field: string; readonly fileRead?: unknown }[],
): void {
  const { properties } = stream.jsonSchema;
  if (properties === undefined) return;
  for (const column of columns)
    if (
      column.fileRead === undefined &&
      !Object.hasOwn(properties, column.field)
    )
      throw new TypeError(
        `Stream ${stream.name} does not describe field ${column.field}`,
      );
}

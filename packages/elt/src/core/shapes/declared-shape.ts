import { declaredFormat } from '../formats/declared-format.ts';
import type {
  FieldSchema,
  ListFieldSchema,
  OpenObjectFieldSchema,
  ScalarFieldSchema,
  ScalarSchema,
  StreamSchema,
  StructFieldSchema,
} from '../record-validation.ts';
import { ListShape } from './list-shape.ts';
import { maxNesting, nestsWithin } from './nesting.ts';
import { OpenShape } from './open-shape.ts';
import { ScalarShape } from './scalar-shape.ts';
import type { Shape } from './shape.ts';
import { StructShape } from './struct-shape.ts';

// What a field schema declares: the shape of a value that is not null, and
// whether the value may be null.
type DeclaredShape = {
  readonly shape: Shape;
  readonly nullable: boolean;
};

const scalarKeywords = [
  'enum',
  'format',
  'precision',
  'scale',
  'contentEncoding',
  'minimum',
  'maximum',
  'minLength',
] as const satisfies readonly (keyof ScalarSchema)[];

const declaredTypes = ({ type }: FieldSchema): readonly unknown[] =>
  Array.isArray(type) ? type : [type];

export const isList = (schema: FieldSchema): schema is ListFieldSchema =>
  declaredTypes(schema).includes('array');

const isObject = (
  schema: FieldSchema,
): schema is StructFieldSchema | OpenObjectFieldSchema =>
  declaredTypes(schema).includes('object');

export const isStruct = (schema: FieldSchema): schema is StructFieldSchema =>
  isObject(schema) && schema.properties !== undefined;

export const isScalar = (schema: FieldSchema): schema is ScalarFieldSchema =>
  !isList(schema) && !isObject(schema);

// A schema that a host reads as JSON can hold any keyword.
function refuseKeywords(
  schema: FieldSchema,
  owner: string,
  keywords: readonly string[],
): void {
  const declared = keywords.filter(
    (keyword) => Reflect.get(schema, keyword) !== undefined,
  );
  if (declared.length > 0)
    throw new TypeError(`${owner} takes no ${declared.join(', ')}`);
}

function listShape(schema: ListFieldSchema): ListShape {
  refuseKeywords(schema, 'a list', [
    ...scalarKeywords,
    'properties',
    'required',
  ]);
  const { shape, nullable } = declaredShape(schema.items);
  return new ListShape(shape, nullable);
}

function structShape(schema: StructFieldSchema): StructShape {
  refuseKeywords(schema, 'an object', [...scalarKeywords, 'items']);
  const required: unknown = schema.required;
  const fields = Object.entries(schema.properties);
  if (
    fields.length === 0 ||
    !Array.isArray(required) ||
    required.length !== fields.length ||
    !fields.every(([name]) => required.includes(name))
  )
    throw new TypeError(
      'an object with properties has at least one, and requires each of them',
    );
  return new StructShape(
    fields.map(([name, field]) => ({ name, ...declaredShape(field) })),
  );
}

function openShape(schema: OpenObjectFieldSchema): OpenShape {
  refuseKeywords(schema, 'an object without properties', [
    ...scalarKeywords,
    'items',
    'required',
  ]);
  return new OpenShape();
}

function scalarShape(schema: ScalarFieldSchema): ScalarShape {
  refuseKeywords(schema, 'a scalar', ['items', 'properties', 'required']);
  const format = declaredFormat(schema);
  const [type] = declaredTypes(schema).filter((each) => each !== 'null');
  switch (type) {
    case 'string':
      return new ScalarShape(format ?? 'text');
    case 'integer':
      return new ScalarShape('integer');
    case 'number':
      return new ScalarShape('real');
    case 'boolean':
      return new ScalarShape('boolean');
    default:
      throw new TypeError(`no field has the type ${String(type)}`);
  }
}

function declaredShape(schema: FieldSchema): DeclaredShape {
  const declared: unknown = schema;
  if (declared === null || typeof declared !== 'object')
    throw new TypeError('a field schema is an object');
  const types = declaredTypes(schema);
  const nullable = types.includes('null');
  if (types.length !== (nullable ? 2 : 1))
    throw new TypeError('a field has one type, and may be null beside it');
  if (isList(schema)) return { shape: listShape(schema), nullable };
  if (isStruct(schema)) return { shape: structShape(schema), nullable };
  if (isScalar(schema)) return { shape: scalarShape(schema), nullable };
  return { shape: openShape(schema), nullable };
}

export type DeclaredField = DeclaredShape & {
  readonly name: string;
  readonly schema: FieldSchema;
};

// The fields of a schema, each with its shape. The one check of a schema: it
// refuses one that no destination can store, and names the field.
export function declaredFields(
  {
    properties = {},
    required = [],
  }: Pick<StreamSchema, 'properties' | 'required'>,
  owner: string,
): readonly DeclaredField[] {
  for (const name of required)
    if (!Object.hasOwn(properties, name))
      throw new TypeError(`${owner} does not describe field ${name}`);
  return Object.entries(properties).map(([name, schema]) => {
    try {
      if (!nestsWithin(schema, maxNesting))
        throw new TypeError(
          `a field schema nests at most ${maxNesting} levels`,
        );
      return { name, schema, ...declaredShape(schema) };
    } catch (cause) {
      throw new TypeError(`${owner}.${name} declares an unsupported type`, {
        cause,
      });
    }
  });
}

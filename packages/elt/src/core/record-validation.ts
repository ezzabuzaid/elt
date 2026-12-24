import {
  type DeclaredField,
  declaredFields,
  isList,
  isScalar,
  isStruct,
} from './shapes/declared-shape.ts';
import type { JsonValue } from './source.ts';

// The keywords of a scalar's JSON Schema beside its type: an enum, a range, a
// length and the format of a string.
export type ScalarSchema = {
  readonly description?: string;
  readonly format?:
    | 'date-time'
    | 'date'
    | 'date-time-local'
    | 'time-local'
    | 'int64'
    | 'decimal';
  // Fraction-of-second digits of a temporal format (3 when absent), or the
  // most significant digits of a decimal.
  readonly precision?: number;
  // Digits after the point of a decimal.
  readonly scale?: number;
  readonly contentEncoding?: 'base64';
  readonly minimum?: number;
  readonly maximum?: number;
  readonly minLength?: number;
  readonly enum?: readonly (string | number)[];
};

// One type, with 'null' beside it when the value may be null.
type Nullable<T extends string> =
  T | readonly [T] | readonly [T, 'null'] | readonly ['null', T];

// TypeScript lets a member of a union hold a keyword of any other member, so
// each member of FieldSchema names the keywords that it does not take.
type Without<Keyword extends string> = {
  readonly [K in Keyword]?: undefined;
};

type ScalarKeyword = Exclude<keyof ScalarSchema, 'description'>;

export type ScalarFieldSchema = ScalarSchema &
  Without<'items' | 'properties' | 'required'> & {
    readonly type:
      | Nullable<'string'>
      | Nullable<'integer'>
      | Nullable<'number'>
      | Nullable<'boolean'>;
  };

// A list of items of one schema, at any depth. A map is a list whose items
// are objects of key and value.
export type ListFieldSchema = Without<
  ScalarKeyword | 'properties' | 'required'
> & {
  readonly type: Nullable<'array'>;
  readonly description?: string;
  readonly items: FieldSchema;
};

// An object that has exactly its declared properties, such as a page's
// language copy { language, url }: required names each of them, as a record
// carries each of its fields.
export type StructFieldSchema = Without<ScalarKeyword | 'items'> & {
  readonly type: Nullable<'object'>;
  readonly description?: string;
  readonly properties: Readonly<Record<string, FieldSchema>>;
  readonly required: readonly string[];
};

// An object whose keys the source does not know before it reads.
export type OpenObjectFieldSchema = Without<
  ScalarKeyword | 'items' | 'properties' | 'required'
> & {
  readonly type: Nullable<'object'>;
  readonly description?: string;
};

export type FieldSchema =
  | ScalarFieldSchema
  | ListFieldSchema
  | StructFieldSchema
  | OpenObjectFieldSchema;

type ScalarValue<T> = T extends 'string'
  ? string
  : T extends 'integer' | 'number'
    ? number
    : T extends 'boolean'
      ? boolean
      : never;

type Types<F> = F extends { readonly type: infer T }
  ? T extends readonly (infer U)[]
    ? U
    : T
  : never;

type Value<F> = F extends { readonly items: infer I extends object }
  ? FieldValue<I>[]
  : F extends { readonly properties: infer P extends object }
    ? { -readonly [K in keyof P]: FieldValue<P[K]> }
    : 'object' extends Types<F>
      ? { [key: string]: JsonValue }
      : ScalarValue<Types<F>>;

type FieldValue<F> = Value<F> | ('null' extends Types<F> ? null : never);

export type Properties = Readonly<Record<string, FieldSchema>>;

// What a stream declares about its records: an object of required properties.
// A stream without properties loads only into explicit targets, and its
// records cannot be validated.
export type StreamSchema = {
  readonly type: 'object';
  readonly description?: string;
  readonly properties?: Properties;
  readonly required?: readonly string[];
};

// The record type an `as const` properties schema describes. A schema known
// only as Properties describes records only as named values.
export type SchemaRecord<P extends Properties> = string extends keyof P
  ? Record<string, unknown>
  : { -readonly [K in keyof P]: FieldValue<P[K]> };

// A record before validateRecords checks its values against the schema: every
// property named, none typed yet.
export type RecordDraft<P extends Properties> = {
  readonly [K in keyof P]: unknown;
};

// Whether a value that has the shape of its field also keeps the constraints
// that the field and its parts declare, which no shape holds. It keeps its own
// copy of them, so a later change of the schema changes no check.
function constraintCheck(field: FieldSchema): (value: unknown) => boolean {
  if (isList(field)) {
    const item = constraintCheck(field.items);
    return (value) => !Array.isArray(value) || value.every(item);
  }
  if (isStruct(field)) {
    const parts = Object.entries(field.properties).map(
      ([name, part]) => [name, constraintCheck(part)] as const,
    );
    return (value) =>
      value === null ||
      typeof value !== 'object' ||
      parts.every(([name, kept]) => kept(Reflect.get(value, name)));
  }
  if (!isScalar(field)) return () => true;
  const { minimum, maximum, minLength } = field;
  const members = field.enum?.slice();
  return (value) =>
    value === null ||
    ((members === undefined || members.some((member) => member === value)) &&
      !(
        typeof value === 'number' &&
        ((minimum !== undefined && value < minimum) ||
          (maximum !== undefined && value > maximum))
      ) &&
      !(
        typeof value === 'string' &&
        minLength !== undefined &&
        value.length < minLength
      ));
}

type CheckedField = {
  readonly name: string;
  // Whether a value of the field is valid.
  readonly valid: (value: unknown) => boolean;
};

// The checked fields of each schema, by the schema object. A refused schema is
// not here, so each use of it is refused.
const checkedFields = new WeakMap<object, readonly CheckedField[]>();

// Keeps the check of a schema's fields for every call of validateRecords that
// gives this schema object.
export function keepChecked(
  schema: object,
  declared: readonly DeclaredField[],
): readonly CheckedField[] {
  const fields = declared.map(
    ({ name, schema: field, shape, nullable }): CheckedField => {
      const kept = constraintCheck(field);
      return {
        name,
        valid: (value) =>
          value === null ? nullable : shape.accepts(value) && kept(value),
      };
    },
  );
  checkedFields.set(schema, fields);
  return fields;
}

// Every property is required and a record carries exactly those properties, so
// a projection that drops or misspells a field fails here instead of loading.
// A schema object is checked once, so do not change it after the first call.
export function validateRecords<P extends Properties>(
  stream: {
    readonly name: string;
    readonly jsonSchema: { readonly properties?: P };
  },
  records: unknown,
  source: string,
): SchemaRecord<P>[] {
  if (!Array.isArray(records))
    throw new TypeError(`${source} returned invalid ${stream.name} records`);
  const { jsonSchema } = stream;
  const { properties } = jsonSchema;
  if (properties === undefined)
    throw new TypeError(
      `Stream ${stream.name} declares no properties to validate`,
    );
  const fields =
    checkedFields.get(jsonSchema) ??
    keepChecked(
      jsonSchema,
      declaredFields({ properties }, `Stream ${stream.name}`),
    );
  const valid: SchemaRecord<P>[] = [];
  for (const record of records) {
    assertRecord<P>(record, fields, stream.name, source);
    valid.push(record);
  }
  return valid;
}

function assertRecord<P extends Properties>(
  record: unknown,
  fields: readonly CheckedField[],
  stream: string,
  source: string,
): asserts record is SchemaRecord<P> {
  const invalid = (problem: string) =>
    new TypeError(`${source} returned an invalid ${stream} record: ${problem}`);
  if (record === null) throw invalid('null');
  if (Array.isArray(record)) throw invalid('an array');
  if (typeof record !== 'object') throw invalid('not an object');
  const wrong = keyProblem(record, fields);
  if (wrong !== undefined) throw invalid(wrong);
  for (const { name, valid } of fields)
    if (!valid(Reflect.get(record, name)))
      throw new TypeError(`${source} returned invalid ${stream}.${name}`);
}

// The keys of a record that differ from the declared fields, or undefined
// when it has exactly those. It names keys, never values: a record can hold
// the user's data.
function keyProblem(
  record: object,
  fields: readonly CheckedField[],
): string | undefined {
  const declared = new Set(fields.map(({ name }) => name));
  const unexpected = Object.keys(record).filter((key) => !declared.has(key));
  const missing = fields
    .map(({ name }) => name)
    .filter((name) => !Object.hasOwn(record, name));
  const problems = [
    ...(unexpected.length === 0 ? [] : [`unexpected ${unexpected.join(', ')}`]),
    ...(missing.length === 0 ? [] : [`missing ${missing.join(', ')}`]),
  ];
  return problems.length === 0 ? undefined : problems.join('; ');
}

import type { JsonValue, OpenShape } from '@eltjs/elt';

import type { EncodedValue } from './parquet-value.ts';
import { ScalarValue } from './scalar-value.ts';

// A copy that hyparquet-writer spells as it is. An object that has a prototype
// it rebuilds by assignment, which loses a key named __proto__ with no error
// (toJson in node_modules/hyparquet/src/utils.js), so no object of the copy has
// one. The keys are sorted, so equal objects are equal text.
function plainObject(object: JsonValue & object): EncodedValue {
  const parts = Object.entries(object)
    .toSorted(([a], [b]) => (a < b ? -1 : 1))
    .map(([key, part]) => [key, plainValue(part)] as const);
  return { __proto__: null, ...Object.fromEntries(parts) };
}

function plainValue(value: JsonValue): EncodedValue | null {
  if (value === null || typeof value !== 'object') return value;
  if (Array.isArray(value))
    return value.map((item: JsonValue) => plainValue(item));
  return plainObject(value);
}

// An object whose keys its schema does not know, as JSON text. The writer takes
// the object and makes the text: a text that it is given becomes a JSON string
// in quotes. So the text in the file is not always the canonical text of elt:
// JavaScript puts the keys 9 and 10 first and in this order, where the
// canonical text (RFC 8785) puts 10 before 9.
export class OpenValue extends ScalarValue {
  readonly requirement = 'an object that JSON holds with no loss';
  protected readonly type = {
    type: 'BYTE_ARRAY',
    converted_type: 'JSON',
    logical_type: { type: 'JSON' },
  } as const;
  readonly #shape: OpenShape;

  constructor(shape: OpenShape) {
    super();
    this.#shape = shape;
  }

  override encode(value: unknown): EncodedValue | undefined {
    return this.#accepts(value) ? plainObject(value) : undefined;
  }

  #accepts(value: unknown): value is { readonly [key: string]: JsonValue } {
    return this.#shape.accepts(value);
  }
}

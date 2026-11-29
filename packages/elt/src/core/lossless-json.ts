import type { Json } from '@zukhruf/checkpoint';

// Whether JSON carries value exactly, as JSON.parse(JSON.stringify(value))
// strictly deep-equals it: null, a boolean, a string, a finite number other
// than -0, an array with every index and no other field, or an object of
// Object.prototype, none with an enumerable symbol key. A walk, not a round
// trip, so checking a state as large as a snapshot copies none of it.
export function lossless(value: unknown): value is Json {
  switch (typeof value) {
    case 'boolean':
    case 'string':
      return true;
    case 'number':
      return Number.isFinite(value) && !Object.is(value, -0);
    case 'object': {
      if (value === null) return true;
      if (
        Object.getOwnPropertySymbols(value).some((key) =>
          Object.prototype.propertyIsEnumerable.call(value, key),
        )
      )
        return false;
      const fields = Object.keys(value);
      if (Array.isArray(value)) {
        if (
          Object.getPrototypeOf(value) !== Array.prototype ||
          fields.length !== value.length
        )
          return false;
        for (let index = 0; index < value.length; index++)
          if (!Object.hasOwn(value, index) || !lossless(value[index]))
            return false;
        return true;
      }
      return (
        Object.getPrototypeOf(value) === Object.prototype &&
        fields.every((field) => lossless(Reflect.get(value, field)))
      );
    }
    default:
      return false;
  }
}

// Every store keeps text as Unicode: a lone surrogate would load as U+FFFD
// (SQLite) or be refused mid-load (Postgres), so no text reaches one.
export function wellFormed(value: unknown, path: string): void {
  if (typeof value === 'string') {
    if (!value.isWellFormed())
      throw new TypeError(`${path} has a lone surrogate`);
  } else if (Array.isArray(value))
    for (const [index, item] of value.entries())
      wellFormed(item, `${path}[${index}]`);
  else if (
    value !== null &&
    typeof value === 'object' &&
    (Object.getPrototypeOf(value) === Object.prototype ||
      Object.getPrototypeOf(value) === null)
  )
    for (const [name, item] of Object.entries(value)) {
      if (!name.isWellFormed())
        throw new TypeError(`${path} has a field name with a lone surrogate`);
      wellFormed(item, `${path} field ${name}`);
    }
}

// Whether a JSON value is an object of fields.
export function jsonObject(
  value: Json | undefined,
): value is { readonly [key: string]: Json } {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

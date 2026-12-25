import canonicalize from 'canonicalize';

import { maxNesting } from './nesting.ts';

// A string as text spells it. JSON text is Unicode, which has no lone surrogate.
function spelled(
  value: string,
  field: string,
  text: (value: string) => string,
): string {
  const spelling = text(value);
  if (!spelling.isWellFormed())
    throw new TypeError(`Field ${field} has a lone surrogate`);
  return spelling;
}

// A plain copy of a JSON value, of its own enumerable fields and its items
// alone, with every string and every key as text spells it. A toJSON of the
// value is no part of the copy.
function plainCopy(
  value: unknown,
  field: string,
  text: (value: string) => string,
  levels: number,
): unknown {
  if (typeof value === 'string') return spelled(value, field, text);
  if (value === null || typeof value !== 'object') return value;
  if (levels === 0)
    throw new TypeError(
      `Field ${field} nests deeper than ${maxNesting} levels`,
    );
  if (Array.isArray(value))
    return Array.from(value, (item: unknown) =>
      plainCopy(item, field, text, levels - 1),
    );
  const parts = Object.entries(value).map(
    ([key, part]: [string, unknown]) =>
      [
        spelled(key, field, text),
        plainCopy(part, field, text, levels - 1),
      ] as const,
  );
  const copy = Object.fromEntries(parts);
  if (Object.keys(copy).length !== parts.length)
    throw new TypeError(
      `Field ${field} has an object with two keys that are stored as one`,
    );
  return copy;
}

// What a value of a field is, apart from its nullability, its constraints and
// its description.
export abstract class FieldShape {
  abstract readonly kind: 'scalar' | 'list' | 'struct' | 'open';
  // One line that two shapes share only when they are the same: text, int64,
  // decimal(19,4), date-time(7), text[], struct(key text, value integer)[],
  // json. The fields of a struct are sorted by name. A ? follows an item or a
  // struct field that may be null: text?[], struct(floor integer?).
  abstract readonly spelling: string;
  // How many levels of lists and objects it declares: 0 of a scalar, 1 of an
  // open object, whose values may nest deeper, and one more than its deepest
  // part of a list or a struct. A store that reads fewer levels cannot hold
  // each value of it.
  abstract readonly declaredLevels: number;

  // Whether a value that is not null has this shape and nests at most so many
  // levels, of which each list or struct around it has taken one.
  abstract accepts(value: unknown, levels?: number): boolean;

  // The canonical JSON text (RFC 8785) of an accepted value of field, whose
  // keys are sorted at every depth, so equal values are equal text. A store
  // that cannot hold every string passes text, which spells each string and
  // key first; two keys of one object that it spells the same are refused,
  // since one of their values would be lost.
  json(
    value: unknown,
    field: string,
    text: (value: string) => string = (each) => each,
  ): string {
    const json = canonicalize(plainCopy(value, field, text, maxNesting));
    if (json === undefined)
      throw new TypeError(`Field ${field} has no JSON for ${typeof value}`);
    return json;
  }
}

// A list item or a struct field that may be null has a ? after its spelling.
export const partSpelling = (shape: FieldShape, nullable: boolean) =>
  `${shape.spelling}${nullable ? '?' : ''}`;

// Whether a list item or a struct field may hold value. It travels as JSON
// text, which drops the sign of -0.
export function partAccepted(
  shape: FieldShape,
  nullable: boolean,
  value: unknown,
  levels: number,
): boolean {
  if (value === null) return nullable;
  return !Object.is(value, -0) && shape.accepts(value, levels);
}

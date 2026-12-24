// How many levels of lists and objects a value may nest, and the schema of a
// field, so that no walk of either overflows the stack. Measured on Node.js 26
// with its default stack: the structuredClone that a stream makes of its schema
// overflows past 1,650 levels, the copy that FieldShape.json makes past 1,870,
// and every other walk of a value or a schema this deep later than those.
export const maxNesting = 1000;

// Whether value nests at most so many levels: none of a scalar, and one of an
// empty list or object.
export function nestsWithin(value: unknown, levels: number): boolean {
  return (
    value === null ||
    typeof value !== 'object' ||
    (levels > 0 &&
      Object.values(value).every((part: unknown) =>
        nestsWithin(part, levels - 1),
      ))
  );
}

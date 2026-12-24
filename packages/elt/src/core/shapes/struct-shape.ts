import { FieldShape, partAccepted, partSpelling } from './field-shape.ts';
import { maxNesting } from './nesting.ts';
import type { Shape } from './shape.ts';

export type StructField = {
  readonly name: string;
  readonly shape: Shape;
  readonly nullable: boolean;
};

// Quoted unless it is a plain word, so no name reads as the syntax around it.
const spelled = (name: string) =>
  /^\w+$/.test(name) ? name : JSON.stringify(name);

// An object that has exactly its declared fields.
export class StructShape extends FieldShape {
  readonly kind = 'struct';
  // In the order that the schema declares them.
  readonly fields: readonly StructField[];

  constructor(fields: readonly StructField[]) {
    super();
    this.fields = Object.freeze([...fields]);
    Object.freeze(this);
  }

  get spelling(): string {
    const fields = this.fields
      .toSorted((a, b) => (a.name < b.name ? -1 : 1))
      .map(
        ({ name, shape, nullable }) =>
          `${spelled(name)} ${partSpelling(shape, nullable)}`,
      );
    return `struct(${fields.join(', ')})`;
  }

  get depth(): number | undefined {
    let deepest = 0;
    for (const { shape } of this.fields) {
      const { depth } = shape;
      if (depth === undefined) return undefined;
      deepest = Math.max(deepest, depth);
    }
    return deepest + 1;
  }

  accepts(value: unknown, levels = maxNesting): boolean {
    return (
      levels > 0 &&
      value !== null &&
      typeof value === 'object' &&
      !Array.isArray(value) &&
      Object.keys(value).length === this.fields.length &&
      this.fields.every(
        ({ name, shape, nullable }) =>
          Object.prototype.propertyIsEnumerable.call(value, name) &&
          partAccepted(shape, nullable, Reflect.get(value, name), levels - 1),
      )
    );
  }
}

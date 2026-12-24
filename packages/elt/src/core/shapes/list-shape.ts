import { FieldShape, partAccepted, partSpelling } from './field-shape.ts';
import { maxNesting } from './nesting.ts';
import type { Shape } from './shape.ts';

export class ListShape extends FieldShape {
  readonly kind = 'list';
  readonly item: Shape;
  readonly itemNullable: boolean;

  constructor(item: Shape, itemNullable: boolean) {
    super();
    this.item = item;
    this.itemNullable = itemNullable;
    Object.freeze(this);
  }

  get spelling(): string {
    return `${partSpelling(this.item, this.itemNullable)}[]`;
  }

  get depth(): number | undefined {
    const { depth } = this.item;
    return depth === undefined ? undefined : depth + 1;
  }

  // The iterator gives a hole of a sparse array as undefined, which no item
  // is; every() of the array skips it.
  accepts(value: unknown, levels = maxNesting): boolean {
    return (
      levels > 0 &&
      Array.isArray(value) &&
      value
        .values()
        .every((item: unknown) =>
          partAccepted(this.item, this.itemNullable, item, levels - 1),
        )
    );
  }
}

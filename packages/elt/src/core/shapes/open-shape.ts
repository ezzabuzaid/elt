import { lossless } from '../lossless-json.ts';
import { FieldShape } from './field-shape.ts';
import { maxNesting, nestsWithin } from './nesting.ts';

// An object whose keys its schema does not know.
export class OpenShape extends FieldShape {
  readonly kind = 'open';
  readonly spelling = 'json';
  readonly declaredLevels = 1;

  constructor() {
    super();
    Object.freeze(this);
  }

  accepts(value: unknown, levels = maxNesting): boolean {
    return (
      value !== null &&
      typeof value === 'object' &&
      !Array.isArray(value) &&
      nestsWithin(value, levels) &&
      lossless(value)
    );
  }
}

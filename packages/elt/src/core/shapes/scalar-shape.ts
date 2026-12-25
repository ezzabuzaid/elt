import type { DeclaredFormat } from '../formats/declared-format.ts';
import { FieldShape } from './field-shape.ts';

// What a scalar holds: the kind of its JSON Schema type, or the format of a
// string, which decides the kind.
export type SchemaColumnType =
  'text' | 'integer' | 'real' | 'boolean' | DeclaredFormat;

export class ScalarShape extends FieldShape {
  readonly kind = 'scalar';
  readonly declaredLevels = 0;
  readonly type: SchemaColumnType;

  constructor(type: SchemaColumnType) {
    super();
    this.type = type;
    Object.freeze(this);
  }

  get spelling(): string {
    const { type } = this;
    if (typeof type === 'string') return type;
    switch (type.name) {
      case 'date-time':
      case 'date-time-local':
      case 'time-local':
        return `${type.name}(${type.precision})`;
      case 'decimal':
        return type.precision === undefined
          ? type.name
          : `${type.name}(${type.precision},${type.scale ?? ''})`;
      default:
        return type.name;
    }
  }

  accepts(value: unknown): boolean {
    const { type } = this;
    switch (type) {
      case 'text':
        return typeof value === 'string';
      case 'boolean':
        return typeof value === 'boolean';
      case 'integer':
        return Number.isSafeInteger(value);
      case 'real':
        return typeof value === 'number' && Number.isFinite(value);
      default:
        return typeof value === 'string' && type.accepts(value);
    }
  }
}

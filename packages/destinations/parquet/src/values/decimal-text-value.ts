import type { DeclaredFormat } from '@eltjs/elt';

import { TextValue } from './text-value.ts';

// A decimal that no Parquet DECIMAL holds, as its exact text.
export class DecimalTextValue extends TextValue {
  override readonly requirement = 'a canonical decimal';
  readonly #format: Extract<DeclaredFormat, { name: 'decimal' }>;

  constructor(format: Extract<DeclaredFormat, { name: 'decimal' }>) {
    super();
    this.#format = format;
  }

  override encode(value: unknown): string | undefined {
    const text = super.encode(value);
    return text !== undefined && this.#format.accepts(text) ? text : undefined;
  }
}

import type { DeclaredFormat } from '@eltjs/elt';

import { ScalarValue } from './scalar-value.ts';

// An integer that a stream spells as decimal text (format int64).
export class Int64TextValue extends ScalarValue {
  readonly requirement = 'a canonical int64';
  protected readonly type = { type: 'INT64' } as const;
  readonly #format: Extract<DeclaredFormat, { name: 'int64' }>;

  constructor(format: Extract<DeclaredFormat, { name: 'int64' }>) {
    super();
    this.#format = format;
  }

  override encode(value: unknown): bigint | undefined {
    return typeof value === 'string' && this.#format.accepts(value)
      ? BigInt(value)
      : undefined;
  }
}

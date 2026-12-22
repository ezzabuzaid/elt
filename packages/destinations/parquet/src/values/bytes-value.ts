import type { DeclaredFormat } from '@eltjs/elt';

import { ScalarValue } from './scalar-value.ts';

// The bytes that a stream spells as base64.
export class BytesValue extends ScalarValue {
  readonly requirement = 'canonical base64';
  protected readonly type = { type: 'BYTE_ARRAY' } as const;
  readonly #format: Extract<DeclaredFormat, { name: 'base64' }>;

  constructor(format: Extract<DeclaredFormat, { name: 'base64' }>) {
    super();
    this.#format = format;
  }

  override encode(value: unknown): Uint8Array | undefined {
    return typeof value === 'string' && this.#format.accepts(value)
      ? Uint8Array.fromBase64(value)
      : undefined;
  }
}

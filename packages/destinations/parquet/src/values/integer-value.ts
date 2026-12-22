import { ScalarValue } from './scalar-value.ts';

export class IntegerValue extends ScalarValue {
  readonly requirement = 'an integer of 64 bits';
  protected readonly type = { type: 'INT64' } as const;

  override encode(value: unknown): bigint | undefined {
    if (typeof value === 'bigint')
      return BigInt.asIntN(64, value) === value ? value : undefined;
    return typeof value === 'number' && Number.isSafeInteger(value)
      ? BigInt(value)
      : undefined;
  }
}

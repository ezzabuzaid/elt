import { ScalarValue } from './scalar-value.ts';

export class RealValue extends ScalarValue {
  readonly requirement = 'a finite number';
  protected readonly type = { type: 'DOUBLE' } as const;

  override encode(value: unknown): number | undefined {
    return typeof value === 'number' && Number.isFinite(value)
      ? value
      : undefined;
  }
}

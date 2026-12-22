import { ScalarValue } from './scalar-value.ts';

export class BooleanValue extends ScalarValue {
  readonly requirement = 'a boolean';
  protected readonly type = { type: 'BOOLEAN' } as const;

  override encode(value: unknown): boolean | undefined {
    return typeof value === 'boolean' ? value : undefined;
  }
}

import { ScalarValue } from './scalar-value.ts';

export class TextValue extends ScalarValue {
  readonly requirement: string = 'text';
  protected readonly type = {
    type: 'BYTE_ARRAY',
    converted_type: 'UTF8',
    logical_type: { type: 'STRING' },
  } as const;

  override encode(value: unknown): string | undefined {
    return typeof value === 'string' ? value : undefined;
  }
}

import type { SchemaElement } from 'hyparquet';

import type { DeclaredFormat } from '@eltjs/elt';

import { ScalarValue } from './scalar-value.ts';
import { TimeUnit } from './time-unit.ts';

// A time of day with no zone.
export class TimeValue extends ScalarValue {
  readonly requirement = 'a canonical time-local';
  protected readonly type: Omit<SchemaElement, 'name' | 'repetition_type'>;
  readonly #format: Extract<DeclaredFormat, { name: 'time-local' }>;
  readonly #unit: TimeUnit;

  constructor(format: Extract<DeclaredFormat, { name: 'time-local' }>) {
    super();
    this.#format = format;
    this.#unit = new TimeUnit(format.precision);
    this.type = {
      type: 'INT64',
      logical_type: {
        type: 'TIME',
        isAdjustedToUTC: false,
        unit: this.#unit.name,
      },
    };
  }

  override encode(value: unknown): bigint | undefined {
    return typeof value === 'string' && this.#format.accepts(value)
      ? this.#unit.count(`1970-01-01T${value}`)
      : undefined;
  }
}

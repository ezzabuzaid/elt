import type { SchemaElement } from 'hyparquet';

import type { DeclaredFormat } from '@eltjs/elt';

import { ScalarValue } from './scalar-value.ts';
import { TimeUnit } from './time-unit.ts';

// A date and time: an instant in UTC (date-time), or a wall clock with no zone
// (date-time-local).
export class TimestampValue extends ScalarValue {
  readonly requirement: string;
  protected readonly type: Omit<SchemaElement, 'name' | 'repetition_type'>;
  readonly #format: Extract<
    DeclaredFormat,
    { name: 'date-time' | 'date-time-local' }
  >;
  readonly #unit: TimeUnit;

  constructor(
    format: Extract<DeclaredFormat, { name: 'date-time' | 'date-time-local' }>,
  ) {
    super();
    this.#format = format;
    this.#unit = new TimeUnit(format.precision);
    this.requirement = `a canonical ${format.name}${this.#unit.name === 'NANOS' ? ' from 1677-09-21T00:12:43.145224192 to 2262-04-11T23:47:16.854775807, which nanoseconds in 64 bits reach' : ''}`;
    this.type = {
      type: 'INT64',
      logical_type: {
        type: 'TIMESTAMP',
        isAdjustedToUTC: format.name === 'date-time',
        unit: this.#unit.name,
      },
    };
  }

  override encode(value: unknown): bigint | undefined {
    if (typeof value !== 'string' || !this.#format.accepts(value))
      return undefined;
    const count = this.#unit.count(value);
    return BigInt.asIntN(64, count) === count ? count : undefined;
  }
}

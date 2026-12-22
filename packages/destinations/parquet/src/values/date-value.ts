import { isCalendarDate } from '@eltjs/elt';

import { ScalarValue } from './scalar-value.ts';

const millisecondsOfDay = 86_400_000;

// A day of the calendar, as its number of days since 1970-01-01.
export class DateValue extends ScalarValue {
  readonly requirement = 'a canonical date';
  protected readonly type = {
    type: 'INT32',
    converted_type: 'DATE',
    logical_type: { type: 'DATE' },
  } as const;

  override encode(value: unknown): number | undefined {
    return isCalendarDate(value)
      ? Date.parse(value) / millisecondsOfDay
      : undefined;
  }
}

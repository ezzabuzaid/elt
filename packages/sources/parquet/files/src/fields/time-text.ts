import { UnstorableValue } from './field.ts';

export const unitDigits = { millis: 3, micros: 6, nanos: 9 } as const;
export const unitNanoseconds = {
  millis: 1_000_000n,
  micros: 1000n,
  nanos: 1n,
} as const;
export const dayNanoseconds = 86_400_000_000_000n;

// The date-time format of elt has the years 0000 to 9999.
const { epochNanoseconds: first } = Temporal.Instant.from(
  '0000-01-01T00:00:00Z',
);
const { epochNanoseconds: last } = Temporal.Instant.from(
  '9999-12-31T23:59:59.999999999Z',
);

// The date and the time in UTC, such as 2026-12-25T10:00:00.000Z.
export function timeText(
  epochNanoseconds: bigint,
  fractionalSecondDigits: 0 | 3 | 6 | 9,
): string {
  if (epochNanoseconds < first || epochNanoseconds > last)
    throw new UnstorableValue('it is outside the years 0000 to 9999');
  return new Temporal.Instant(epochNanoseconds).toString({
    fractionalSecondDigits,
  });
}

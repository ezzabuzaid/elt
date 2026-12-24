// The value of a decimal is unscaled / 10^scale.
export class ParquetDecimal {
  readonly unscaled: bigint;
  readonly scale: number;

  constructor(unscaled: bigint, scale: number) {
    this.unscaled = unscaled;
    this.scale = scale;
  }

  // Every digit, with as many after the point as the scale says.
  toString(): string {
    const sign = this.unscaled < 0n ? '-' : '';
    const digits = this.unscaled
      .toString()
      .slice(sign.length)
      .padStart(this.scale + 1, '0');
    const point = digits.length - this.scale;
    return this.scale === 0
      ? `${sign}${digits}`
      : `${sign}${digits.slice(0, point)}.${digits.slice(point)}`;
  }
}

// An INT96 timestamp, as the two words the file stores.
export class ParquetInt96 {
  // 2440588 is 1970-01-01.
  readonly julianDay: number;
  // Signed: Spark writes a negative count for a date far from now.
  readonly nanoseconds: bigint;

  constructor(julianDay: number, nanoseconds: bigint) {
    this.julianDay = julianDay;
    this.nanoseconds = nanoseconds;
  }
}

// Three counts that do not convert into each other: a month has no fixed number
// of days, and a day no fixed number of milliseconds.
export class ParquetInterval {
  readonly months: number;
  readonly days: number;
  readonly milliseconds: number;

  constructor(months: number, days: number, milliseconds: number) {
    this.months = months;
    this.days = days;
    this.milliseconds = milliseconds;
  }
}

export type ParquetGroup = { [field: string]: ParquetValue };

// One value of a row. ParquetType says which of these each type gives.
export type ParquetValue =
  | null
  | boolean
  | number
  | bigint
  | string
  | Uint8Array
  | ParquetDecimal
  | ParquetInt96
  | ParquetInterval
  | ParquetValue[]
  | ParquetGroup;

// The values of one row, in the order of the columns.
export type ParquetRow = ParquetValue[];

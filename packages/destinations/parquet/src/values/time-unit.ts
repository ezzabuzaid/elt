// The unit that counts the times of a field: microseconds, which every reader
// takes, or nanoseconds for a field that declares more than 6 digits for the
// fraction of a second.
export class TimeUnit {
  readonly name: 'MICROS' | 'NANOS';
  readonly #digits: number;

  constructor(precision: number) {
    this.name = precision > 6 ? 'NANOS' : 'MICROS';
    this.#digits = this.name === 'NANOS' ? 9 : 6;
  }

  // The units from 1970-01-01T00:00:00 to a canonical `YYYY-MM-DDTHH:MM:SS`
  // that a fraction or a Z may follow.
  count(time: string): bigint {
    const seconds = BigInt(Date.parse(`${time.slice(0, 19)}Z`) / 1000);
    const fraction = time.slice(20).replace('Z', '');
    return (
      seconds * 10n ** BigInt(this.#digits) +
      BigInt(fraction.padEnd(this.#digits, '0'))
    );
  }
}

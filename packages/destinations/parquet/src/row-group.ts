import type { ParquetColumn } from './parquet-column.ts';
import type { EncodedValue } from './values/parquet-value.ts';

// The most that one row group holds. A group is in memory until it is written,
// so large rows end it early.
const maxRows = 100_000;
const maxBytes = 32 * 1024 * 1024;

// About how many bytes of memory a value takes.
function size(value: EncodedValue | null): number {
  if (typeof value === 'string') return value.length;
  if (value instanceof Uint8Array) return value.byteLength;
  if (value === null || typeof value !== 'object') return 8;
  if (Array.isArray(value))
    return value.reduce<number>(
      (total, item: EncodedValue | null) => total + size(item),
      8,
    );
  // The keys of an open object are data too.
  return Object.entries(value).reduce(
    (total, [key, item]) => total + key.length + size(item),
    8,
  );
}

// The rows that the next row group of a file takes, column by column.
export class RowGroup {
  readonly #columns: readonly {
    readonly column: ParquetColumn;
    readonly data: (EncodedValue | null)[];
  }[];
  #rows = 0;
  #bytes = 0;

  constructor(columns: readonly ParquetColumn[]) {
    this.#columns = columns.map((column) => ({ column, data: [] }));
  }

  add(record: object): void {
    for (const { column, data } of this.#columns) {
      const value = column.encode(record);
      data.push(value);
      this.#bytes += size(value);
    }
    this.#rows += 1;
  }

  get rows(): number {
    return this.#rows;
  }

  get full(): boolean {
    return this.#rows >= maxRows || this.#bytes >= maxBytes;
  }

  get columnData() {
    return this.#columns.map(({ column, data }) => ({
      name: column.name,
      data,
      statistics: column.statistics,
    }));
  }
}

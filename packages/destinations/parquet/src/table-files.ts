// The file of an overwritten table, which each overwrite replaces (ADR 0001).
export const overwrittenFile = 'data.parquet';

// The file of an append, by its number. 12 digits keep the files of a table
// in the order of their commits when they sort by name.
export function numberedFile(number: number): string {
  return `${String(number).padStart(12, '0')}.parquet`;
}

const numbered = /^(\d{12,})\.parquet$/;

// The number of an appended file; undefined for any other name.
export function fileNumber(name: string): number | undefined {
  const digits = numbered.exec(name)?.[1];
  return digits === undefined ? undefined : Number(digits);
}

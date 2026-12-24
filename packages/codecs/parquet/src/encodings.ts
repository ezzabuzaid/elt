import type { Encoding, FieldRepetitionType } from 'hyparquet';

// The encodings that readDataPage and readDataPageV2 of hyparquet 1.35.3 decode:
// https://github.com/hyparam/hyparquet/blob/master/src/datapage.js
const readable: ReadonlySet<Encoding | undefined> = new Set<Encoding>([
  'PLAIN',
  'PLAIN_DICTIONARY',
  'RLE_DICTIONARY',
  'RLE',
  'BYTE_STREAM_SPLIT',
  'ALP',
  'DELTA_BINARY_PACKED',
  'DELTA_LENGTH_BYTE_ARRAY',
  'DELTA_BYTE_ARRAY',
  // Only levels have it, and never values: see canHaveBitPackedLevels.
  'BIT_PACKED',
]);

// hyparquet gives undefined for an encoding that it does not know.
export function isReadableEncoding(encoding: Encoding | undefined): boolean {
  return readable.has(encoding);
}

// Whether a column chunk can have levels in BIT_PACKED, which hyparquet reads as
// RLE, so that values can be lost with no error. Old writers also list it for the
// levels that a column does not have, and no page then holds it. The repetitions
// are those of the column and of each group above it.
// Not found: a column with only definition levels that lists RLE too, and has
// them in BIT_PACKED. Its footer is the one of a column that has them in RLE.
export function canHaveBitPackedLevels(
  encodings: readonly (Encoding | undefined)[],
  repetitions: readonly (FieldRepetitionType | undefined)[],
): boolean {
  if (!encodings.includes('BIT_PACKED')) return false;
  if (repetitions.includes('REPEATED')) return true;
  return (
    repetitions.some((repetition) => repetition !== 'REQUIRED') &&
    !encodings.includes('RLE')
  );
}

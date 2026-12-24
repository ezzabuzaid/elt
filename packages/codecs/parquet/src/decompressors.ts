import {
  brotliDecompressSync,
  gunzipSync,
  zstdDecompressSync,
} from 'node:zlib';

import type { CompressionCodec, Compressors } from 'hyparquet';

import { lz4, lz4Raw } from './lz4.ts';

// The codecs that hyparquet does not read by itself. Node reads three of them.
// A RangeError of theirs says that the memory for the page ran out: damage is an
// error of another type.
export const decompressors = {
  GZIP: (input) => gunzipSync(input),
  BROTLI: (input) => brotliDecompressSync(input),
  ZSTD: (input) => zstdDecompressSync(input),
  LZ4: lz4,
  LZ4_RAW: lz4Raw,
} satisfies Compressors;

const readable: ReadonlySet<string> = new Set([
  'UNCOMPRESSED',
  'SNAPPY',
  ...Object.keys(decompressors),
]);

export function isReadable(codec: CompressionCodec): boolean {
  return readable.has(codec);
}

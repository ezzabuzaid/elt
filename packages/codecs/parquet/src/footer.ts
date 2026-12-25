import type { AsyncBuffer } from 'hyparquet';

import {
  EncryptedParquetError,
  NotParquetError,
  UnfinishedParquetError,
} from './errors.ts';

const magicLength = 4;
// The length of the metadata, an INT32, and the magic bytes after it.
const tailLength = 4 + magicLength;

// The bytes of a footer: the metadata of the file, its length and the magic
// bytes, to the end of the file. hyparquet's own errors have no type, so the
// magic bytes say here what the file is:
// https://parquet.apache.org/docs/file-format/
export async function footerBytes(
  buffer: AsyncBuffer,
  path: string,
): Promise<Uint8Array> {
  const { byteLength: size } = buffer;
  const head = magic(await buffer.slice(0, Math.min(magicLength, size)));
  // An encrypted footer puts PARE at both ends of the file, in place of PAR1. A
  // file that ends within these bytes, or is empty, can be one that a writer has
  // just begun.
  if (!['PAR1', 'PARE'].some((start) => start.startsWith(head)))
    throw new NotParquetError(path);
  const tail = await buffer.slice(Math.max(size - tailLength, 0), size);
  const end = magic(tail.slice(-magicLength));
  if (end === 'PARE') throw new EncryptedParquetError(path, 'its footer');
  if (end !== 'PAR1' || size < magicLength + tailLength)
    throw new UnfinishedParquetError(path);
  const length = new DataView(tail).getUint32(0, true);
  const start = size - tailLength - length;
  // A file cut short can end in bytes that look like the end of a footer.
  if (start < magicLength) throw new UnfinishedParquetError(path);
  return new Uint8Array(await buffer.slice(start, size));
}

function magic(bytes: ArrayBuffer): string {
  return new TextDecoder('latin1').decode(bytes);
}

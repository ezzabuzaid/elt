import type { FileHandle } from 'node:fs/promises';

import type { AsyncBuffer, Compressors } from 'hyparquet';

import { decompressors } from './decompressors.ts';

// The most bytes that one read asks for: Node refuses a read of 2 GiB, and
// Linux gives less than that.
const readLength = 2 ** 30;

// A file that is open for as long as its Parquet file is read. Every read goes
// through the one handle, so a file that is replaced by a rename still reads as
// the old file: its footer never meets the bytes of the new one.
export class OpenFile {
  readonly path: string;
  readonly size: number;
  readonly #handle: FileHandle;
  readonly #signal: AbortSignal | undefined;
  readonly #failures = new Set<unknown>();

  constructor(
    path: string,
    size: number,
    handle: FileHandle,
    signal: AbortSignal | undefined,
  ) {
    this.path = path;
    this.size = size;
    this.#handle = handle;
    this.#signal = signal;
  }

  // hyparquet reads a file through an AsyncBuffer: each slice is positional
  // reads of the open file until it is full, and a slice that the file cannot
  // fill is refused. A signal that is aborted, that of the file or that of this
  // read, stops a slice before its first read, and after each, since hyparquet
  // starts every slice of a row group at once and decodes each when its bytes
  // are there. A copy of asyncBuffer of @zukhruf/evals; see
  // docs/copied-code.md.
  buffer(signal?: AbortSignal): AsyncBuffer {
    return {
      byteLength: this.size,
      slice: async (start, end = this.size) => {
        const { bytes, filled } = await this.#read(start, end, signal);
        if (filled < bytes.length)
          throw new Error(
            `${this.path} gave ${filled} of the ${bytes.length} bytes at ${start}`,
          );
        return bytes.buffer;
      },
    };
  }

  // What hyparquet decompresses the pages of the file with. No test reaches the
  // error of the memory for a page, for the reason that #read gives.
  decompressors(): Compressors {
    return Object.fromEntries(
      Object.entries(decompressors).map(([codec, decompress]) => [
        codec,
        (page: Uint8Array, length: number) => {
          try {
            return decompress(page, length);
          } catch (error) {
            if (error instanceof RangeError) this.#failures.add(error);
            throw error;
          }
        },
      ]),
    );
  }

  // Whether an error is why bytes could not be read or decompressed: that of the
  // file system, that of the memory for them, or the reason of a signal. It says
  // nothing of what the file holds.
  isReadFailure(error: unknown): boolean {
    return this.#failures.has(error);
  }

  // The bytes from start to end, of which the file gave the first ones.
  async #read(
    start: number,
    end: number,
    signal: AbortSignal | undefined,
  ): Promise<{ bytes: Uint8Array<ArrayBuffer>; filled: number }> {
    try {
      this.throwIfAborted(signal);
      // No test reaches the error of this allocation: how many bytes a process
      // can have differs with the machine, and Linux can promise more memory
      // than there is.
      const bytes = new Uint8Array(end - start);
      let filled = 0;
      while (filled < bytes.length) {
        const { bytesRead } = await this.#handle.read(
          bytes,
          filled,
          Math.min(bytes.length - filled, readLength),
          start + filled,
        );
        this.throwIfAborted(signal);
        if (bytesRead === 0) break;
        filled += bytesRead;
      }
      return { bytes, filled };
    } catch (error) {
      this.#failures.add(error);
      throw error;
    }
  }

  throwIfAborted(signal: AbortSignal | undefined): void {
    this.#signal?.throwIfAborted();
    signal?.throwIfAborted();
  }

  close(): Promise<void> {
    return this.#handle.close();
  }
}

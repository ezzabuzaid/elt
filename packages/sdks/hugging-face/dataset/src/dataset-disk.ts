import { stat } from 'node:fs/promises';

import { isErrno, isMissingFileError, isPermissionError } from '@zukhruf/fs';

import { ParquetFolderUnavailableError } from '@eltjs/sdk-parquet-files';

import type { DatasetOrigin } from './dataset-origin.ts';
import { DatasetUnavailableError } from './dataset-unavailable-error.ts';

// The disk as one pass asks it. What is missing or refused is a
// DatasetUnavailableError, and every other error of the file system passes.
export class DatasetDisk {
  // What an error of this disk says to do.
  readonly origin: DatasetOrigin;
  readonly signal: AbortSignal | undefined;

  constructor(origin: DatasetOrigin, signal: AbortSignal | undefined) {
    this.origin = origin;
    this.signal = signal;
  }

  async ask<T>(question: () => Promise<T>): Promise<T> {
    this.signal?.throwIfAborted();
    try {
      return await question();
    } catch (error) {
      if (!Error.isError(error)) throw error;
      // A LinkedFileSystem has the error of the file system as the cause of its own.
      const unavailable = error instanceof ParquetFolderUnavailableError;
      if (isPermissionError(unavailable ? error.cause : error))
        throw new DatasetUnavailableError(
          error.message,
          'Let this process read it',
          { cause: error },
        );
      // ELOOP is a link that leads to itself.
      if (unavailable || isMissingFileError(error) || isErrno(error, 'ELOOP'))
        throw this.origin.unavailable(error.message, { cause: error });
      throw error;
    }
  }

  // undefined when nothing is at the path that the question is about.
  async askIfThere<T>(question: () => Promise<T>): Promise<T | undefined> {
    return this.ask(async () => {
      try {
        return await question();
      } catch (error) {
        if (isMissingFileError(error)) return undefined;
        throw error;
      }
    });
  }

  // A link is what it leads to: a file of a cache is two links away.
  async isFile(path: string): Promise<boolean> {
    return (await this.askIfThere(() => stat(path)))?.isFile() ?? false;
  }
}

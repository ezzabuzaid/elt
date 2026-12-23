import { randomUUID } from 'node:crypto';
import { rmdir } from 'node:fs/promises';
import { join } from 'node:path';

import { isErrno, syncDirectory } from '@zukhruf/fs';

import { Draft } from './draft.ts';
import type { ParquetColumn } from './parquet-column.ts';

// The drafts of a load that runs, in a folder of its own.
export class OpenDrafts implements AsyncDisposable {
  // The name of the load.
  readonly load: string;
  readonly #folder: string;
  readonly #member: AsyncDisposable;

  constructor(load: string, folder: string, member: AsyncDisposable) {
    this.load = load;
    this.#folder = folder;
    this.#member = member;
  }

  create(columns: readonly ParquetColumn[]): Draft {
    return new Draft(join(this.#folder, `${randomUUID()}.tmp`), columns);
  }

  // Puts the names of the drafts on the disk.
  async sync(): Promise<void> {
    await syncDirectory(this.#folder);
  }

  // Ends the load. The folder stays while a draft that a table waits for is
  // in it, for the next load of the table to finish.
  async [Symbol.asyncDispose](): Promise<void> {
    try {
      await rmdir(this.#folder);
    } catch (error) {
      if (!isErrno(error, 'ENOTEMPTY') && !isErrno(error, 'ENOENT'))
        throw error;
    } finally {
      await this.#member[Symbol.asyncDispose]();
    }
  }
}

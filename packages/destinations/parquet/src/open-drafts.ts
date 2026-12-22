import { randomUUID } from 'node:crypto';
import { rmdir } from 'node:fs/promises';
import { join } from 'node:path';

import { type Presence, isErrno, syncDirectory } from '@zukhruf/fs';

import type { PipelineClock } from '@eltjs/elt';

import { Draft } from './draft.ts';
import type { ParquetColumn } from './parquet-column.ts';

// The drafts of a load that runs, in a folder of its own.
export class OpenDrafts implements AsyncDisposable {
  // The name of the load.
  readonly load: string;
  readonly #folder: string;
  readonly #presence: Presence;
  readonly #clock: PipelineClock;

  constructor(
    load: string,
    folder: string,
    presence: Presence,
    clock: PipelineClock,
  ) {
    this.load = load;
    this.#folder = folder;
    this.#presence = presence;
    this.#clock = clock;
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
      await this.#presence.remove({ clock: this.#clock });
    }
  }
}

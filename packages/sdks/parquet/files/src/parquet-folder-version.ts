import { join } from 'node:path';

import { type Check, Gauge } from '@zukhruf/async';
import { FileStamps } from '@zukhruf/fs';

import { ParquetFolderUnavailableError } from './parquet-folder-unavailable-error.ts';
import type { ParquetFolder } from './parquet-folder.ts';

// What a change watcher reads of the folder: the paths of its files and the
// stamp of each. It opens no file. The stamps are compared for equality and not
// by their order, so a new file that is older than the others is a change. A
// folder that cannot be read whole reads as unavailable, so that it is a change
// when it goes away and another one when it is back, and the read of its files
// reports why. It holds nothing open between two reads.
export class ParquetFolderVersion extends Gauge<string> {
  readonly #folder: ParquetFolder;

  constructor(folder: ParquetFolder) {
    super();
    this.#folder = folder;
  }

  protected async read({ signal }: Check): Promise<string> {
    try {
      const { files } = await this.#folder.list({ signal });
      return String(
        await FileStamps.read(
          files.map(({ path }) => join(this.#folder.root, path)),
        ),
      );
    } catch (error) {
      if (error instanceof ParquetFolderUnavailableError) return 'unavailable';
      throw error;
    }
  }
}

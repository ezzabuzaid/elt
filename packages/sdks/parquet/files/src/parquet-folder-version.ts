import { join } from 'node:path';

import { Gauge } from '@zukhruf/async';
import { FileStamps } from '@zukhruf/fs';

import type { ParquetFolder } from './parquet-folder.ts';

// What a change watcher reads of the folder: the paths of its files and the
// stamp of each. It opens no file. The stamps are compared for equality and not
// by their order, so a new file that is older than the others is a change. It
// holds nothing open between two reads.
export class ParquetFolderVersion extends Gauge<string> {
  readonly #folder: ParquetFolder;

  constructor(folder: ParquetFolder) {
    super();
    this.#folder = folder;
  }

  protected async read(): Promise<string> {
    const { files } = await this.#folder.list();
    return String(
      await FileStamps.read(
        files.map(({ path }) => join(this.#folder.root, path)),
      ),
    );
  }
}

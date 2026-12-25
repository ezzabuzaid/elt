import { join } from 'node:path';

import { type Check, TargetGauge } from '@zukhruf/async';
import { FileStamps } from '@zukhruf/fs';

import { ParquetFolderUnavailableError } from './parquet-folder-unavailable-error.ts';
import type { ParquetFolder } from './parquet-folder.ts';

// What a change watcher reads of the folder: the paths of its files and the
// stamp of each. It opens no file. The stamps are compared for equality and not
// by their order, so a new file that is older than the others is a change. A
// folder that cannot be read whole reads undefined, so that it is a change when
// it goes away and another one when it is back, and the read of its files
// reports why. It holds nothing open between two reads. The partition values of a
// manifest are not in it, since those of a ParquetFolder never change.
export class ParquetFolderVersion extends TargetGauge<string> {
  readonly #folder: ParquetFolder;

  constructor(folder: ParquetFolder) {
    super();
    this.#folder = folder;
  }

  protected async readTarget({ signal }: Check): Promise<string> {
    const { files } = await this.#folder.list({ signal });
    return String(
      await FileStamps.read(
        files.map(({ path }) => join(this.#folder.root, path)),
      ),
    );
  }

  protected unavailable(error: unknown): boolean {
    return error instanceof ParquetFolderUnavailableError;
  }
}

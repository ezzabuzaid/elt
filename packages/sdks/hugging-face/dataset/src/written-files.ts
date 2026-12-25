import { posix } from 'node:path';

import { LinkedFileSystem, type LinkedWalk } from '@eltjs/sdk-parquet-files';

import type { DatasetDisk } from './dataset-disk.ts';
import { WrittenListing } from './written-listing.ts';

// Every file below a folder that a program wrote. A link is what it leads to,
// and one that leads to nothing fails the listing: to leave it out would say that
// the files behind it are deleted.
export class WrittenFiles {
  readonly #disk: DatasetDisk;
  readonly #fileSystem: LinkedFileSystem;

  constructor(root: string, disk: DatasetDisk) {
    this.#disk = disk;
    this.#fileSystem = new LinkedFileSystem(root, disk.signal);
  }

  async list(): Promise<WrittenListing> {
    const { identity, attachedFolders, found } = await this.#disk.ask(() =>
      this.#fileSystem.atOneMoment((walk) => this.#below(walk, '.')),
    );
    return new WrittenListing(
      {
        root: this.#fileSystem.root,
        paths: found.sort(),
        identity,
        attachedFolders,
      },
      this.#disk.origin,
    );
  }

  async #below(walk: LinkedWalk, folder: string): Promise<string[]> {
    const entries = await walk.readDir(folder);
    const found = await Promise.all(
      entries.map(async ({ name, isDirectory }) => {
        const path = posix.join(folder, name);
        if (this.#isBookkeeping(path)) return [];
        if (isDirectory) return this.#below(walk, path);
        return (await walk.isFile(path)) ? [path] : [];
      }),
    );
    return found.flat();
  }

  // DEFAULT_IGNORE_PATTERNS of huggingface_hub (utils/_paths.py): the Hub takes
  // neither into a dataset.
  #isBookkeeping(path: string): boolean {
    return /(?:^|\/)(?:\.git|\.cache\/huggingface)$/.test(path);
  }
}

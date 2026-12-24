import { opendir, stat } from 'node:fs/promises';
import { isAbsolute, resolve } from 'node:path';

import { glob, isErrno } from '@zukhruf/fs';

import { LinkedFileSystem } from './linked-file-system.ts';
import { ParquetFolderUnavailableError } from './parquet-folder-unavailable-error.ts';
import { ParquetListing } from './parquet-listing.ts';

export interface ParquetFolderOptions {
  // An absolute path.
  readonly root: string;
  // Relative to the root, as path.posix.matchesGlob of Node reads them.
  readonly globs: readonly [string, ...string[]];
}

const refusals = ['ENOENT', 'ENOTDIR', 'EACCES', 'EPERM'];

// A folder on the local disk that holds Parquet files another program wrote.
export class ParquetFolder {
  readonly root: string;
  readonly #globs: readonly string[];

  constructor({ root, globs }: ParquetFolderOptions) {
    if (!isAbsolute(root))
      throw new TypeError(
        `The folder ${JSON.stringify(root)} is not an absolute path`,
      );
    this.root = resolve(root);
    this.#globs = globs;
  }

  // Every file that a glob matches, once, also through symbolic links. Throws a
  // ParquetFolderUnavailableError for a folder that it cannot read whole, since
  // a caller deletes what a listing lacks.
  async list(): Promise<ParquetListing> {
    const identity = await this.#identity();
    const paths = await this.#matchedFiles();
    // The glob takes a root that went away meanwhile for one with no files.
    if ((await this.#identity()) !== identity)
      throw new ParquetFolderUnavailableError(
        this.root,
        'another folder took its place while it was listed',
      );
    return new ParquetListing(identity, this.root, paths);
  }

  // In the byte order of their paths.
  async #matchedFiles(): Promise<string[]> {
    const fileSystem = new LinkedFileSystem(this.root);
    const matched = await Promise.all(
      this.#globs.map((pattern) => glob(fileSystem, pattern)),
    );
    const files = await Promise.all(
      [...new Set(matched.flat())].map(async (path) =>
        (await fileSystem.isFile(path)) ? [path] : [],
      ),
    );
    return files
      .flat()
      .sort((a, b) => Buffer.compare(Buffer.from(a), Buffer.from(b)));
  }

  // A new folder can get the inode of a deleted one, and the roots of two disks
  // can have one inode, so the birth time is beside it. The open tells of a
  // folder that stat finds and no read may list.
  async #identity(): Promise<string> {
    try {
      await using _opened = await opendir(this.root);
      const { ino, birthtimeNs } = await stat(this.root, { bigint: true });
      return `${ino}:${birthtimeNs}`;
    } catch (cause) {
      if (Error.isError(cause) && refusals.some((code) => isErrno(cause, code)))
        throw new ParquetFolderUnavailableError(this.root, cause.message, {
          cause,
        });
      throw cause;
    }
  }
}

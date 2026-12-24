import type { BigIntStats } from 'node:fs';
import { lstat, stat } from 'node:fs/promises';
import { join, posix } from 'node:path';

import {
  type DirEntry,
  DirFileSystem,
  FileNotFoundError,
  isErrno,
} from '@zukhruf/fs';

import { ParquetFolderUnavailableError } from './parquet-folder-unavailable-error.ts';

// A folder on the disk whose symbolic links are what they lead to, as `find -L`
// has them. A folder that `hf download` makes holds only links, and a glob of
// DirFileSystem goes through none.
export class LinkedFileSystem extends DirFileSystem {
  override async readDir(folder: string): Promise<readonly DirEntry[]> {
    const entries = await this.#entries(folder);
    return Promise.all(
      entries.map(async ({ name, isDirectory }) => ({
        name,
        isDirectory:
          isDirectory ||
          (await this.#canBeFolder(folder, posix.join(folder, name))),
      })),
    );
  }

  async isFile(path: string): Promise<boolean> {
    const target = await this.#stat(path);
    if (target === undefined) await this.#refuseLostLink(path);
    return target?.isFile() ?? false;
  }

  async #entries(folder: string): Promise<readonly DirEntry[]> {
    try {
      return await super.readDir(folder);
    } catch (error) {
      // The glob takes a folder that is not there for one with no files.
      if (error instanceof FileNotFoundError)
        await this.#refuseLostLink(folder);
      throw error;
    }
  }

  // True for a link that leads to nothing, so that a glob whose pattern goes
  // below it lists it, which refuses it.
  async #canBeFolder(folder: string, path: string): Promise<boolean> {
    const target = await this.#stat(path);
    if (target === undefined) return true;
    return target.isDirectory() && !(await this.#isAbove(target, folder));
  }

  // Whether target is folder or one that holds it, by the path that led here. A
  // link to it is a loop, which a glob would go round without an end.
  async #isAbove(target: BigIntStats, folder: string): Promise<boolean> {
    const above = await this.#stat(folder);
    if (above?.dev === target.dev && above.ino === target.ino) return true;
    return folder !== '.' && this.#isAbove(target, posix.dirname(folder));
  }

  // A link to a disk that is not mounted leads to nothing. To leave it out would
  // say that the files behind it are deleted.
  async #refuseLostLink(path: string): Promise<void> {
    const parent = posix.dirname(path);
    if (parent !== '.' && (await this.#stat(parent)) === undefined)
      return this.#refuseLostLink(parent);
    if (await this.#isLink(path))
      throw new ParquetFolderUnavailableError(
        this.root,
        `the link ${JSON.stringify(path)} in it leads to nothing`,
      );
  }

  async #isLink(path: string): Promise<boolean> {
    try {
      return (await lstat(join(this.root, path))).isSymbolicLink();
    } catch (error) {
      if (isMissing(error)) return false;
      throw error;
    }
  }

  // Undefined for a path with nothing at it, or at what it links to.
  async #stat(path: string): Promise<BigIntStats | undefined> {
    try {
      return await stat(join(this.root, path), { bigint: true });
    } catch (error) {
      if (isMissing(error)) return undefined;
      throw error;
    }
  }
}

function isMissing(error: unknown): boolean {
  return isErrno(error, 'ENOENT') || isErrno(error, 'ENOTDIR');
}

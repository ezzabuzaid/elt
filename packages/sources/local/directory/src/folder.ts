import type { BigIntStats } from 'node:fs';
import { opendir, stat } from 'node:fs/promises';
import { isAbsolute, relative, resolve } from 'node:path';

import pMemoize from 'p-memoize';

import { DirectoryUnavailableError } from './directory-unavailable-error.ts';
import { folderIdentity } from './folder-identity.ts';

// One path of `directories`, with everything below it.
export class Folder {
  readonly path: string;
  // What a change signal reads: a folder that goes away, comes back or gives
  // its place to another one has another presence. A folder that does not
  // answer, such as a network disk, is not asked again meanwhile: each
  // question holds one of the few threads that Node reads every file with.
  readonly presence = pMemoize(() => this.#presence(), { cache: false });

  constructor(path: string) {
    if (!isAbsolute(path))
      throw new TypeError(`The folder ${path} is not an absolute path`);
    // A partition is named by its path, so each spelling of it is one.
    this.path = resolve(path);
  }

  // Whether path is this folder or is below it.
  holds(path: string): boolean {
    const [first] = relative(this.path, path).split('/');
    return first !== '..';
  }

  // Throws a DirectoryUnavailableError for a folder that is missing or
  // refused. The open tells of a folder that stat finds and no read may list.
  async stat(): Promise<BigIntStats> {
    try {
      await using _opened = await opendir(this.path);
      return await stat(this.path, { bigint: true });
    } catch (cause) {
      throw this.unavailable(cause);
    }
  }

  async #presence(): Promise<string> {
    try {
      return folderIdentity(await this.stat());
    } catch (error) {
      if (error instanceof DirectoryUnavailableError) return 'unavailable';
      throw error;
    }
  }

  unavailable(cause: unknown): DirectoryUnavailableError {
    const reason = Error.isError(cause) ? cause.message : String(cause);
    return new DirectoryUnavailableError(this.path, reason, { cause });
  }
}

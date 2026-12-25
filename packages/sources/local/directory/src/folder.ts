import type { BigIntStats } from 'node:fs';
import { opendir, stat } from 'node:fs/promises';
import { isAbsolute, relative, resolve } from 'node:path';

import { DirectoryUnavailableError } from './directory-unavailable-error.ts';

// One path of `directories`, with everything below it.
export class Folder {
  readonly path: string;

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

  unavailable(cause: unknown): DirectoryUnavailableError {
    const reason = Error.isError(cause) ? cause.message : String(cause);
    return new DirectoryUnavailableError(this.path, reason, { cause });
  }
}

import { opendir, stat } from 'node:fs/promises';
import { isAbsolute, relative } from 'node:path';

import { DirectoryUnavailableError } from './directory-unavailable-error.ts';

// One path of `directories`, with everything below it.
export class Folder {
  readonly path: string;

  constructor(path: string) {
    if (!isAbsolute(path))
      throw new TypeError(`The folder ${path} is not an absolute path`);
    this.path = path;
  }

  // Whether path is this folder or is below it.
  holds(path: string): boolean {
    const [first] = relative(this.path, path).split('/');
    return first !== '..';
  }

  // Throws a DirectoryUnavailableError for a folder that is missing or
  // refused. The open tells of a folder that stat finds and no read may list.
  async inode(): Promise<string> {
    try {
      await using _opened = await opendir(this.path);
      const { ino } = await stat(this.path, { bigint: true });
      return String(ino);
    } catch (cause) {
      throw this.unavailable(cause);
    }
  }

  // What a change signal reads: a folder that goes away, comes back or gives
  // its place to another one has another presence.
  async presence(): Promise<string> {
    try {
      return await this.inode();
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

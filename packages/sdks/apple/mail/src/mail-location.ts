import { readFile } from 'node:fs/promises';
import { join } from 'node:path';

import { UnavailableError } from '@zukhruf/sqlite-data-version';

import { isBinaryPlist, parseBinaryPlist, readPlist } from '@eltjs/codec-plist';
import { StoreUnavailableError } from '@eltjs/sdk-macos-app-database';

import { mailStore } from './app-database.ts';
import { MailSchemaError } from './errors.ts';
import { plistObject } from './mail-plists.ts';

// Mail's store in the home folder `home`.
export const mailDirectory = (home: string): string =>
  join(home, 'Library/Mail');

// Mail keeps each layout of its store in a version folder, such as V10, and
// names the current one in PersistenceInfo.plist. Each read reads the file
// before it parses it, so a store this process cannot read fails as
// unavailable, and a file it can read but not parse fails as itself. Mail
// writes the file as XML, which only plutil parses, so a read whose bytes are
// the ones the last read parsed keeps that folder and starts no process. A
// Mail upgrade rewrites the file, and the next read parses it again.
export class MailVersionDirectory {
  readonly #root: string;
  // The folder that the last parsed file names, keyed by the file's bytes.
  readonly #parsed = new Map<string, string>();

  constructor(root: string) {
    this.#root = root;
  }

  async read(): Promise<string> {
    const path = join(this.#root, 'PersistenceInfo.plist');
    const bytes = await readFile(path).catch((cause: unknown) => {
      const unavailable = UnavailableError.from(path, cause);
      if (unavailable === undefined) throw cause;
      throw new StoreUnavailableError(mailStore, this.#root, unavailable);
    });
    const key = bytes.toString('latin1');
    const parsed = this.#parsed.get(key);
    if (parsed !== undefined) return parsed;
    const info = plistObject(
      isBinaryPlist(bytes) ? parseBinaryPlist(bytes) : await readPlist(path),
    );
    const version = info.LastUsedVersionDirectoryName;
    if (typeof version !== 'string' || !/^V\d+$/.test(version))
      throw new MailSchemaError('Mail has no valid current version directory');
    const directory = join(this.#root, version);
    this.#parsed.clear();
    this.#parsed.set(key, directory);
    return directory;
  }
}

// The index of a version folder.
export const envelopeIndexPath = (directory: string) =>
  join(directory, 'MailData/Envelope Index');

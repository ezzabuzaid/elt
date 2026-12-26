import { readdirSync, statSync } from 'node:fs';
import { join } from 'node:path';

import { isPermissionError } from '@zukhruf/fs';

import {
  type Store,
  StoreUnavailableError,
} from '@eltjs/sdk-macos-app-database';

import type { ChromiumProfile } from './chromium-browser.ts';

// A profile folder with the files it holds of those that were asked for: all
// of them for a folder that this process may not enter, since each can be
// there, and the read of one says that it is denied.
export type ChromiumProfileFolder = ChromiumProfile & {
  readonly files: readonly string[];
};

// What a read saw of one folder: its stamp, and the files it held. A look
// that was refused has no stamp, since a grant of access need not change the
// stamp of the folder: the next read looks again.
type Seen = {
  readonly stamp: string | undefined;
  readonly files: readonly string[];
};

// What a read saw of the data folder: its stamp, undefined when it was not
// there, and what it saw of each folder in it.
type Listing = {
  readonly stamp: string | undefined;
  readonly folders: ReadonlyMap<string, Seen>;
};

// The profile folders of one data folder that hold one of files, such as
// History and Bookmarks, read again only where they changed. A profile folder
// is made or removed only as an entry of the data folder, and gains or loses
// a file only as an entry of its own folder. macOS sets the modification time
// of a folder each time an entry is added to it, removed from it or renamed
// in it. So a read lists the data folder again only when its stamp changed,
// and looks into a folder again only when the stamp of that folder changed: a
// read that finds no change stats the data folder and each folder in it, and
// lists none. A data folder that is not there has no profiles, and one that
// this process may not list or enter fails the read.
export class ChromiumProfileFolders {
  readonly #root: string;
  readonly #files: readonly string[];
  readonly #store: Store;
  // What the last read saw. Before the first read, the data folder counts as
  // one that is not there, so the first read that finds it lists it.
  #listed: Listing = { stamp: undefined, folders: new Map() };

  // store names the data folder in the error of a read that is refused.
  constructor(root: string, files: readonly string[], store: Store) {
    this.#root = root;
    this.#files = files;
    this.#store = store;
  }

  // Each folder that holds one of the files now, in the order of the listing.
  read(): ChromiumProfileFolder[] {
    try {
      return this.#read();
    } catch (error) {
      if (!isPermissionError(error)) throw error;
      throw new StoreUnavailableError(this.#store, this.#root, error);
    }
  }

  #read(): ChromiumProfileFolder[] {
    // The stamp comes before the listing, so a change that the listing
    // misses changes the stamp that the next read compares.
    const stamp = folderStamp(this.#root);
    const before = this.#listed;
    const names =
      stamp === before.stamp
        ? [...before.folders.keys()]
        : stamp === undefined
          ? []
          : readdirSync(this.#root, { withFileTypes: true })
              .filter((entry) => entry.isDirectory())
              .map(({ name }) => name);
    const folders = new Map(
      names.flatMap((name) => {
        const seen = this.#look(name, before.folders.get(name));
        return seen === undefined ? [] : [[name, seen] as const];
      }),
    );
    this.#listed = { stamp, folders };
    return [...folders].flatMap(([folder, { files }]) =>
      files.length === 0
        ? []
        : [{ folder, path: join(this.#root, folder), files }],
    );
  }

  // The files that folder holds, looked up again only when its stamp is not
  // the one of before; undefined when the folder went since the listing.
  #look(folder: string, before: Seen | undefined): Seen | undefined {
    const path = join(this.#root, folder);
    const stamp = folderStamp(path);
    if (stamp === undefined) return undefined;
    if (before?.stamp === stamp) return before;
    try {
      return {
        stamp,
        files: this.#files.filter(
          (file) =>
            statSync(join(path, file), { throwIfNoEntry: false }) !== undefined,
        ),
      };
    } catch (error) {
      if (!isPermissionError(error)) throw error;
      return { stamp: undefined, files: this.#files };
    }
  }
}

// The identity and modification time of a folder, which change when an entry
// of the folder changes or the folder is made again; undefined when it is
// not there.
function folderStamp(path: string): string | undefined {
  const stats = statSync(path, { bigint: true, throwIfNoEntry: false });
  return stats === undefined ? undefined : `${stats.ino}:${stats.mtimeNs}`;
}

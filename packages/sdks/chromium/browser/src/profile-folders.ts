import { existsSync, readdirSync, statSync } from 'node:fs';
import { join } from 'node:path';

import type { ChromiumProfile } from './chromium-browser.ts';

// A profile folder with the files it holds of those that were asked for.
export type ChromiumProfileFolder = ChromiumProfile & {
  readonly files: readonly string[];
};

// What a read saw of one folder: its stamp, and the files it held.
type Seen = { readonly stamp: string; readonly files: readonly string[] };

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
// lists none. A data folder that is not there has no profiles.
export class ChromiumProfileFolders {
  readonly #root: string;
  readonly #files: readonly string[];
  // What the last read saw. Before the first read, the data folder counts as
  // one that is not there, so the first read that finds it lists it.
  #listed: Listing = { stamp: undefined, folders: new Map() };

  constructor(root: string, files: readonly string[]) {
    this.#root = root;
    this.#files = files;
  }

  // Each folder that holds one of the files now, in the order of the listing.
  read(): ChromiumProfileFolder[] {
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
    if (before !== undefined && before.stamp === stamp) return before;
    return {
      stamp,
      files: this.#files.filter((file) => existsSync(join(path, file))),
    };
  }
}

// The identity and modification time of a folder, which change when an entry
// of the folder changes or the folder is made again; undefined when it is
// not there.
function folderStamp(path: string): string | undefined {
  const stats = statSync(path, { bigint: true, throwIfNoEntry: false });
  return stats === undefined ? undefined : `${stats.ino}:${stats.mtimeNs}`;
}

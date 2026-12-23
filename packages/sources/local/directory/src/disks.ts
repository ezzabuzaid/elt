import { lstat } from 'node:fs/promises';
import { dirname, join } from 'node:path';

import type { FileSelection } from './file-selection.ts';
import { folderIdentity } from './folder-identity.ts';
import type { Disk } from './folder-state.ts';
import type { Folder } from './folder.ts';
import { upward } from './upward.ts';

// The disks below a folder: those that the last STATE saved, and those that
// this pass finds. A disk that is not mounted leaves an empty folder in its
// place, or nothing, and an empty disk can cover a folder that has files. Each
// looks as if the user deleted the files, so the disk hides them.
export class Disks {
  readonly #folder: Folder;
  readonly #selection: FileSelection;
  readonly #saved: Map<string, string>;
  readonly #found = new Map<string, string>();
  readonly #withFiles = new Set<string>();
  readonly #hiding = new Set<string>();
  readonly #missed = new Set<string>();

  constructor(
    folder: Folder,
    selection: FileSelection,
    saved: readonly Disk[],
  ) {
    this.#folder = folder;
    this.#selection = selection;
    this.#saved = new Map(saved.map(({ path, identity }) => [path, identity]));
  }

  // The disks that are unread entries: those that hide a file with a row. A
  // disk that no row is on is no news.
  get unread(): ReadonlySet<string> {
    return this.#missed;
  }

  // What a STATE saves at this moment. A disk counts from when the listing
  // finds files at its path, which are then what the rows follow.
  get state(): readonly Disk[] {
    return this.#paths().flatMap((path) => {
      const identity = this.#withFiles.has(path)
        ? this.#found.get(path)
        : this.#saved.get(path);
      return identity === undefined ? [] : [{ path, identity }];
    });
  }

  // Whether folder is below a disk that hides its files.
  isHidden(folder: string): boolean {
    return upward(folder).some((path) => this.#hiding.has(path));
  }

  // Whether a disk hides the vanished file of path, whose row then stays. The
  // disk becomes an unread entry.
  hides(path: string): boolean {
    const disk = upward(dirname(path)).find((at) => this.#hiding.has(at));
    if (disk === undefined) return false;
    this.#missed.add(disk);
    return true;
  }

  addFound(path: string, identity: string): void {
    this.#found.set(path, identity);
  }

  // Takes a folder in which the listing found files.
  holdFiles(folder: string): void {
    for (const path of upward(folder))
      if (this.#saved.has(path) || this.#found.has(path))
        this.#withFiles.add(path);
  }

  // Decides, once the walk has ended, which disks hide files. unseen tells
  // whether a path is in an unread entry, which then stands for its disks.
  async settle(unseen: (path: string) => boolean): Promise<void> {
    for (const path of this.#paths()) {
      if (unseen(path)) continue;
      if (!this.#selection.reaches(path)) this.#saved.delete(path);
      else if (await this.#hidesFiles(path)) this.#hiding.add(path);
    }
  }

  // The files of a disk were deleted only when the same disk is still there.
  async #hidesFiles(path: string): Promise<boolean> {
    const found = this.#found.get(path);
    if (found !== undefined && found !== (await this.#identityNow(path)))
      return true;
    return !this.#withFiles.has(path) && found !== this.#saved.get(path);
  }

  // undefined for a disk that the system does not show any more.
  async #identityNow(path: string): Promise<string | undefined> {
    try {
      return folderIdentity(
        await lstat(join(this.#folder.path, path), { bigint: true }),
      );
    } catch (error) {
      if (!(Error.isError(error) && 'syscall' in error)) throw error;
      return undefined;
    }
  }

  // In the order that gives a disk before the disks below it.
  #paths(): string[] {
    return [
      ...new Set([...this.#saved.keys(), ...this.#found.keys()]),
    ].toSorted();
  }
}

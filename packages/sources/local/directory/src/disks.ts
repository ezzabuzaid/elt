import { type BigIntStats, lstatSync } from 'node:fs';
import { dirname, join } from 'node:path';

import type { FileSelection } from './file-selection.ts';
import { folderIdentity } from './folder-identity.ts';
import type { Disk } from './folder-state.ts';
import type { Folder } from './folder.ts';
import { upward } from './upward.ts';

// The disks below a folder: those that the last STATE saved, and those that
// this pass finds. A disk that is not mounted leaves an empty folder in its
// place, or nothing, and an empty disk can cover a folder that has files. Each
// looks as if the user deleted the files, so the disk hides them. A file is
// only on the nearest disk that is mounted above it.
export class Disks {
  readonly #folder: Folder;
  readonly #selection: FileSelection;
  readonly #saved: ReadonlyMap<string, string>;
  readonly #found = new Map<string, string>();
  // Those at whose path the listing found files, and '' for the source's
  // folder itself.
  readonly #withFiles = new Set<string>();
  readonly #missed = new Set<string>();
  // The folders above the vanished files as they are now, by their path.
  readonly #now: Map<string, BigIntStats | undefined>;

  constructor(
    folder: Folder,
    // The folder at the path when the pass started.
    root: BigIntStats,
    selection: FileSelection,
    saved: readonly Disk[],
  ) {
    this.#folder = folder;
    this.#now = new Map([['.', root]]);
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
    const paths = new Set([...this.#saved.keys(), ...this.#found.keys()]);
    return [...paths].flatMap((path) => {
      const identity = this.#withFiles.has(path)
        ? this.#found.get(path)
        : this.#saved.get(path);
      return identity === undefined ? [] : [{ path, identity }];
    });
  }

  // Whether a disk hides the vanished file of path, whose row then stays. The
  // disk becomes an unread entry. The nearest disk that is mounted, or that
  // hides files, answers, also when one further up hides files.
  hides(path: string): boolean {
    // The row of a file that the options no longer take goes. This comes
    // first: a user excludes a disk that never answers, and a question to it
    // stops the process.
    if (!this.#selection.reachesFile(path)) return false;
    const nearest = upward(dirname(path)).find(
      (at) => this.#found.has(at) || this.#hidesFiles(at),
    );
    if (nearest === undefined || !this.#hidesFiles(nearest)) return false;
    this.#missed.add(nearest);
    return true;
  }

  addFound(path: string, identity: string): void {
    this.#found.set(path, identity);
  }

  // Takes a folder in which the listing found files.
  holdFiles(folder: string): void {
    for (const path of upward(folder)) {
      const mounted = this.#found.has(path);
      if (mounted || this.#saved.has(path)) this.#withFiles.add(path);
      if (mounted) return;
    }
    this.#withFiles.add('');
  }

  // Whether the listing found a file of the source's folder itself, one that
  // is on no disk below it.
  get folderHasFile(): boolean {
    return this.#withFiles.has('');
  }

  // The files at path were deleted only when the disk there, or no disk, is
  // what this pass found and what the last STATE saved. A disk can come or go
  // after the pass listed the folder.
  #hidesFiles(path: string): boolean {
    const found = this.#found.get(path);
    return (
      found !== this.#mountedNow(path) ||
      (!this.#withFiles.has(path) && found !== this.#saved.get(path))
    );
  }

  #mountedNow(path: string): string | undefined {
    const stat = this.#statNow(path);
    return stat === undefined || stat.dev === this.#statNow(dirname(path))?.dev
      ? undefined
      : folderIdentity(stat);
  }

  // undefined for a folder that the system does not show any more. What is
  // below it is gone too, so a deleted tree costs one question.
  #statNow(path: string): BigIntStats | undefined {
    return this.#now.getOrInsertComputed(
      path,
      () =>
        this.#statNow(dirname(path)) && shown(join(this.#folder.path, path)),
    );
  }
}

function shown(path: string): BigIntStats | undefined {
  try {
    return lstatSync(path, { bigint: true });
  } catch (error) {
    if (!(Error.isError(error) && 'syscall' in error)) throw error;
    return undefined;
  }
}

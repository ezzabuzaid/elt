import { isUtf8 } from 'node:buffer';
import type { BigIntStats } from 'node:fs';
import { lstat, opendir, readdir, stat } from 'node:fs/promises';
import { join, posix } from 'node:path';
import { isDeepStrictEqual } from 'node:util';

import {
  type DirEntry,
  DirFileSystem,
  isErrno,
  isPermissionError,
} from '@zukhruf/fs';

import { folderIdentity } from './folder-identity.ts';
import { ParquetFolderUnavailableError } from './parquet-folder-unavailable-error.ts';

// A folder below the root that can go away without it.
export interface AttachedFolder {
  // A link leads to the folder, or the folder is on another device than the one
  // that holds it. A link to another device is a link.
  readonly by: 'link' | 'device';
  readonly identity: string;
}

// The codes for a path with nothing at it. ELOOP is a link that leads to itself.
const missing = ['ENOENT', 'ENOTDIR', 'ELOOP'];

// A folder that the glob listed.
interface ListedFolder {
  readonly stat: BigIntStats;
  // The folder that holds it, by the path that led here. None for the root.
  readonly above: ListedFolder | undefined;
  // None for a folder that is a plain part of the one above.
  readonly attached: AttachedFolder | undefined;
}

// One listing of a folder on the disk whose symbolic links are what they lead
// to, as `find -L` has them. A folder that `hf download` makes holds only links,
// and a glob of DirFileSystem goes through none.
export class LinkedFileSystem extends DirFileSystem {
  readonly #signal: AbortSignal | undefined;
  readonly #folders = new Map<string, ListedFolder>();
  // Up to 1,000 globs come from one with braces, and share their folders.
  readonly #entries = new Map<string, readonly DirEntry[]>();
  // The entries whose names are not UTF-8, by the path that the glob sees, with
  // U+FFFD in place of the bad bytes. No path of a listing can name one, so each
  // is an error once the glob goes into it, or takes it for a file.
  readonly #misnamedFolders = new Map<string, string>();
  readonly #misnamedFiles = new Map<string, string>();

  constructor(root: string, signal: AbortSignal | undefined) {
    super(root);
    this.#signal = signal;
  }

  // The open tells of a root that stat finds and no read may list.
  async rootIdentity(): Promise<string> {
    this.#signal?.throwIfAborted();
    try {
      await using _opened = await opendir(this.root);
      return folderIdentity(await stat(this.root, { bigint: true }));
    } catch (error) {
      throw this.#failure(error);
    }
  }

  // Each folder below the root that a link or another device attaches there, by
  // its path, of those that the glob listed. Throws when one of them is not what
  // it was then: a disk that went away takes its files with it, and the rest of
  // the listing took them for no files.
  async attachedFolders(): Promise<ReadonlyMap<string, AttachedFolder>> {
    const folders = [...this.#folders].sort(([a], [b]) => (a < b ? -1 : 1));
    await Promise.all(
      folders.map(async ([path, { attached }]) => {
        if (!isDeepStrictEqual(await this.#attached(path), attached))
          throw this.#unavailable(
            `another folder took the place of ${JSON.stringify(path)} in it while it was listed`,
          );
      }),
    );
    const byPath = new Map<string, AttachedFolder>();
    for (const [path, { attached }] of folders)
      if (attached !== undefined) byPath.set(path, attached);
    return byPath;
  }

  override async readDir(path: string): Promise<readonly DirEntry[]> {
    const known = this.#entries.get(path);
    if (known !== undefined) return known;
    const entries = await this.#read(path);
    this.#entries.set(path, entries);
    return entries;
  }

  async #read(path: string): Promise<readonly DirEntry[]> {
    this.#refuseMisnamed(this.#misnamedFolders.get(path));
    const folder = await this.#folder(path);
    // The glob takes a folder that is not there for one with no entries.
    if (folder === undefined) return [];
    // As text, a name that is not UTF-8 would be the name of no file, and its
    // file would be left out.
    const entries = await this.#answer(() =>
      readdir(join(this.root, path), {
        withFileTypes: true,
        encoding: 'buffer',
      }),
    );
    if (entries === undefined) return [];
    entries.sort((a, b) => Buffer.compare(a.name, b.name));
    return Promise.all(
      entries.map(async (entry) => {
        const name = entry.name.toString();
        const isDirectory =
          (entry.isDirectory() || entry.isSymbolicLink()) &&
          (await this.#canBeEntered(
            Buffer.concat([
              Buffer.from(join(this.root, path, '/')),
              entry.name,
            ]),
            folder,
          ));
        if (!isUtf8(entry.name)) {
          const reason = `the folder ${JSON.stringify(path)} in it has the entry ${shownName(entry.name)}, whose name is not UTF-8`;
          const at = posix.join(path, name);
          if (isDirectory) this.#misnamedFolders.set(at, reason);
          // A link can lead to a file, also one that leads to nothing now.
          if (!entry.isDirectory()) this.#misnamedFiles.set(at, reason);
        }
        return { name, isDirectory };
      }),
    );
  }

  async isFile(path: string): Promise<boolean> {
    this.#refuseMisnamed(this.#misnamedFiles.get(path));
    return (await this.#target(path))?.isFile() ?? false;
  }

  #refuseMisnamed(reason: string | undefined): void {
    if (reason !== undefined) throw this.#unavailable(reason);
  }

  // undefined for a path with no folder at it.
  async #folder(path: string): Promise<ListedFolder | undefined> {
    const known = this.#folders.get(path);
    if (known !== undefined) return known;
    const above =
      path === '.' ? undefined : await this.#folder(posix.dirname(path));
    if (path !== '.' && above === undefined) return undefined;
    const attached = await this.#attached(path);
    const target = await this.#target(path);
    if (!target?.isDirectory()) return undefined;
    const folder = { stat: target, above, attached };
    this.#folders.set(path, folder);
    return folder;
  }

  // A link counts also when it leads to a folder on the same disk: when the disk
  // of its target is not mounted, the empty mount point is on this one.
  async #attached(path: string): Promise<AttachedFolder | undefined> {
    if (path === '.') return undefined;
    const [entry, target, above] = await Promise.all([
      this.#answer(() => lstat(join(this.root, path))),
      this.#stat(path),
      this.#stat(posix.dirname(path)),
    ]);
    if (target === undefined) return undefined;
    const identity = folderIdentity(target);
    if (entry?.isSymbolicLink()) return { by: 'link', identity };
    return target.dev === above?.dev ? undefined : { by: 'device', identity };
  }

  // Whether the glob may go into the folder or the link at the path on the disk,
  // which is in folder. True for one that leads to nothing or that the system
  // refuses, so that it is an error once the glob reaches it.
  async #canBeEntered(path: Buffer, folder: ListedFolder): Promise<boolean> {
    let target: BigIntStats;
    try {
      target = await stat(path, { bigint: true });
    } catch (error) {
      if (isMissingOrDenied(error)) return true;
      throw error;
    }
    return target.isDirectory() && !isAbove(target, folder);
  }

  // What is at the path. A link that leads to nothing is an error, since to
  // leave it out would say that the files behind it are deleted.
  async #target(path: string): Promise<BigIntStats | undefined> {
    const target = await this.#stat(path);
    if (target !== undefined) return target;
    const entry = await this.#answer(() => lstat(join(this.root, path)));
    if (entry?.isSymbolicLink())
      throw this.#unavailable(
        `the link ${JSON.stringify(path)} in it leads to nothing`,
      );
    return undefined;
  }

  #stat(path: string): Promise<BigIntStats | undefined> {
    return this.#answer(() => stat(join(this.root, path), { bigint: true }));
  }

  // undefined when nothing is at the path that the question is about.
  async #answer<T>(ask: () => Promise<T>): Promise<T | undefined> {
    this.#signal?.throwIfAborted();
    try {
      return await ask();
    } catch (error) {
      if (isMissing(error)) return undefined;
      throw this.#failure(error);
    }
  }

  #failure(error: unknown): unknown {
    return isMissingOrDenied(error)
      ? this.#unavailable(error.message, { cause: error })
      : error;
  }

  #unavailable(
    reason: string,
    options?: ErrorOptions,
  ): ParquetFolderUnavailableError {
    return new ParquetFolderUnavailableError(this.root, reason, options);
  }
}

// Whether target is folder or one that holds it. A path to it from there is a
// loop, which a glob would go round without an end.
function isAbove(target: BigIntStats, folder: ListedFolder): boolean {
  for (let at: ListedFolder | undefined = folder; at; at = at.above)
    if (at.stat.dev === target.dev && at.stat.ino === target.ino) return true;
  return false;
}

// The name in quotes, with each byte that is not UTF-8 as `\xE9`.
function shownName(name: Buffer): string {
  let shown = '';
  for (let at = 0; at < name.length;) {
    const length = [1, 2, 3, 4].find(
      (bytes) =>
        at + bytes <= name.length && isUtf8(name.subarray(at, at + bytes)),
    );
    shown +=
      length === undefined
        ? String.raw`\x${name.toString('hex', at, at + 1).toUpperCase()}`
        : JSON.stringify(name.toString('utf8', at, at + length)).slice(1, -1);
    at += length ?? 1;
  }
  return `"${shown}"`;
}

function isMissing(error: unknown): boolean {
  return missing.some((code) => isErrno(error, code));
}

function isMissingOrDenied(error: unknown): error is Error {
  return isMissing(error) || isPermissionError(error);
}

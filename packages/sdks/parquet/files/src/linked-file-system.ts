import { isUtf8 } from 'node:buffer';
import type { BigIntStats, Dirent } from 'node:fs';
import { lstat, opendir, readdir, stat } from 'node:fs/promises';
import { join, posix } from 'node:path';
import { isDeepStrictEqual } from 'node:util';

import { Future } from '@zukhruf/async';
import {
  type DirEntry,
  DirFileSystem,
  type FileSystem,
  isErrno,
  isPermissionError,
} from '@zukhruf/fs';

import { absoluteRoot } from './absolute-root.ts';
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

// A folder that the listing went through.
interface ListedFolder {
  readonly stat: BigIntStats;
  // The folder that holds it, by the path that led here. None for the root.
  readonly above: ListedFolder | undefined;
  // None for a folder that is a plain part of the one above.
  readonly attached: AttachedFolder | undefined;
}

// What `atOneMoment` gives to read through.
export interface LinkedWalk extends FileSystem {
  readonly root: string;
  isFile(path: string): Promise<boolean>;
}

// A folder on the disk whose symbolic links are what they lead to, as `find -L`
// has them. A folder that `hf download` makes holds only links, and a glob of
// DirFileSystem goes through none.
export class LinkedFileSystem {
  readonly root: string;
  readonly #signal: AbortSignal | undefined;

  // The root is an absolute path with no `..`.
  constructor(root: string, signal: AbortSignal | undefined) {
    this.root = absoluteRoot(root);
    this.#signal = signal;
  }

  // What `read` finds in a walk of its own, and the folders that it was in. A walk
  // keeps what the disk said of each folder, so each call makes another one.
  //
  // Throws a ParquetFolderUnavailableError when another folder took the place of
  // the root or of an attached folder meanwhile: what `read` did not find can then
  // be in the other one. It does not see that for a plain folder below the root.
  async atOneMoment<T>(read: (walk: LinkedWalk) => Promise<T>): Promise<{
    // Of the root.
    readonly identity: string;
    readonly attachedFolders: ReadonlyMap<string, AttachedFolder>;
    readonly found: T;
  }> {
    const walk = new DiskWalk(this.root, this.#signal);
    const identity = await walk.rootIdentity();
    let found: T;
    let attachedFolders: ReadonlyMap<string, AttachedFolder>;
    try {
      found = await read(walk);
    } finally {
      // Its error replaces that of `read`, which misses a file because the folder
      // of the file went away, and would say that only the file is gone.
      attachedFolders = await walk.attachedFolders(identity);
    }
    return { identity, attachedFolders, found };
  }
}

class DiskWalk extends DirFileSystem implements LinkedWalk {
  readonly #signal: AbortSignal | undefined;
  // A folder is here from the first question about it, so that files that ask at
  // once get one answer: between two answers a link can move to another folder.
  readonly #folders = new Map<string, Future<ListedFolder | undefined>>();
  // Up to 1,000 globs come from one with braces, and share their folders.
  readonly #entries = new Map<string, Future<readonly DirEntry[]>>();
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
  // its path, of those that the listing went through. Throws when the root has
  // another identity now, or one of them is not what it was then: a disk that
  // went away takes its files with it, and the listing took them for no files.
  async attachedFolders(
    rootIdentity: string,
  ): Promise<ReadonlyMap<string, AttachedFolder>> {
    if ((await this.rootIdentity()) !== rootIdentity)
      throw this.#unavailable(
        'another folder took its place while it was listed',
      );
    const attachedFolders = await Promise.all(
      [...this.#folders.keys()]
        .sort()
        .map(async (path): Promise<[string, AttachedFolder][]> => {
          const folder = await this.#folder(path);
          if (folder === undefined) return [];
          const { attached } = folder;
          if (!isDeepStrictEqual(await this.#attached(path), attached))
            throw this.#unavailable(
              `another folder took the place of ${JSON.stringify(path)} in it while it was listed`,
            );
          return attached === undefined ? [] : [[path, attached]];
        }),
    );
    return new Map(attachedFolders.flat());
  }

  override async readDir(path: string): Promise<readonly DirEntry[]> {
    return this.#entries
      .getOrInsertComputed(path, () => Future.run(() => this.#read(path)))
      .wait();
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
        const type = await this.#classify(
          entry,
          Buffer.concat([Buffer.from(join(this.root, path, '/')), entry.name]),
          folder,
        );
        if (!isUtf8(entry.name)) {
          const reason = `the folder ${JSON.stringify(path)} in it has the entry ${shownName(entry.name)}, whose name is not UTF-8`;
          const at = posix.join(path, name);
          if (type === 'folder') this.#misnamedFolders.set(at, reason);
          // A link can lead to a file, also one that leads to nothing now.
          if (!entry.isDirectory()) this.#misnamedFiles.set(at, reason);
        }
        return type === 'folder'
          ? { name, isDirectory: true }
          : { name, isDirectory: false, type };
      }),
    );
  }

  async isFile(path: string): Promise<boolean> {
    this.#refuseMisnamed(this.#misnamedFiles.get(path));
    // The folders of a file that no glob led to are of the listing too.
    if ((await this.#folder(posix.dirname(path))) === undefined) return false;
    return (await this.#target(path))?.isFile() ?? false;
  }

  #refuseMisnamed(reason: string | undefined): void {
    if (reason !== undefined) throw this.#unavailable(reason);
  }

  // undefined for a path with no folder at it.
  #folder(path: string): Promise<ListedFolder | undefined> {
    return this.#folders
      .getOrInsertComputed(path, () => Future.run(() => this.#folderAt(path)))
      .wait();
  }

  async #folderAt(path: string): Promise<ListedFolder | undefined> {
    const above =
      path === '.' ? undefined : await this.#folder(posix.dirname(path));
    if (path !== '.' && above === undefined) return undefined;
    const attached = await this.#attached(path);
    const target = await this.#target(path);
    return target?.isDirectory()
      ? { stat: target, above, attached }
      : undefined;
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

  // What the entry at the path on the disk, which is in folder, is. A link is what
  // it leads to. A folder is one that the glob may go into. A link that leads to
  // nothing, or an entry that the system refuses, counts as one, so that it is an
  // error once the glob reaches it. A link back to a folder that holds it stays a
  // link, and a bind mount of one is `other`.
  async #classify(
    entry: Dirent<Buffer>,
    path: Buffer,
    folder: ListedFolder,
  ): Promise<'folder' | 'file' | 'symlink' | 'other'> {
    if (!entry.isDirectory() && !entry.isSymbolicLink())
      return entry.isFile() ? 'file' : 'other';
    let target: BigIntStats;
    try {
      target = await stat(path, { bigint: true });
    } catch (error) {
      if (isMissingOrDenied(error)) return 'folder';
      throw error;
    }
    if (target.isFile()) return 'file';
    if (!target.isDirectory()) return 'other';
    if (!isAbove(target, folder)) return 'folder';
    return entry.isSymbolicLink() ? 'symlink' : 'other';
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

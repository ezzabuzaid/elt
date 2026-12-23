import { isUtf8 } from 'node:buffer';
import type { BigIntStats, Dirent } from 'node:fs';
import { access, constants, lstat, readdir } from 'node:fs/promises';
import { dirname, join, resolve } from 'node:path';

import { isErrno } from '@zukhruf/fs';

import { DirectoryUnavailableError } from './directory-unavailable-error.ts';
import type { FileSelection } from './file-selection.ts';
import {
  type FileRecord,
  type ListedFile,
  fileRecords,
} from './files-stream.ts';
import type { FolderState } from './folder-state.ts';
import type { Folder } from './folder.ts';

// The most files whose stat is read before their records go on, so the time
// from the stat of a file to its read stays short.
const statsAtOnce = 64;

// The most folders in one question about availability. macOS answers each one
// with a process, and the paths of so many folders fit in its arguments.
const foldersAtOnce = 256;

// Tells which files and folders have their content somewhere else, without a
// download of it.
export interface Availability {
  // The absolute paths of the entries directly in folders whose content is
  // not on this machine.
  away(
    folders: readonly string[],
    signal: AbortSignal | undefined,
  ): Promise<ReadonlySet<string>>;
}

type Entry = Pick<ListedFile, 'path' | 'availableLocally'>;

// One pass over the files of a folder that the options take. It holds the
// names of one folder at a time, and the placeholders of one batch of folders.
export class Listing {
  readonly #folder: Folder;
  readonly #selection: FileSelection;
  readonly #availability: Availability;
  readonly #now: FolderState;
  readonly #last: FolderState | null;
  readonly #signal: AbortSignal | undefined;
  readonly #unreadFolders = new Set<string>();
  readonly #unreadNames: string[] = [];
  readonly #awayFolders = new Set<string>();
  readonly #refusedFiles = new Set<string>();
  readonly #readsFiles: boolean;

  constructor(
    folder: Folder,
    selection: FileSelection,
    availability: Availability,
    // The folder at the path when the pass started, and the one that the last
    // STATE saved.
    states: { readonly now: FolderState; readonly last: FolderState | null },
    // Whether the copy also reads the files, not only their rows.
    readsFiles: boolean,
    signal: AbortSignal | undefined,
  ) {
    this.#folder = folder;
    this.#selection = selection;
    this.#availability = availability;
    this.#now = states.now;
    this.#last = states.last;
    this.#readsFiles = readsFiles;
    this.#signal = signal;
  }

  // The unread entries, by their path in the folder.
  get unread(): readonly string[] {
    return [
      ...this.#unreadFolders,
      ...this.#unreadNames,
      ...this.#refusedFiles,
    ];
  }

  // The path on this machine of a listed file, or null for one that this
  // process may not read.
  original(path: string): string | null {
    return this.#refusedFiles.has(path) ? null : join(this.#folder.path, path);
  }

  // Whether the listing tells that a file it does not have is gone: it read
  // the folder that held the file.
  covers(path: string): boolean {
    for (let above = dirname(path); above !== '.'; above = dirname(above))
      if (this.#unreadFolders.has(above) || this.#awayFolders.has(above))
        return false;
    return true;
  }

  async *records(): AsyncGenerator<FileRecord> {
    let empty = true;
    const waiting = [''];
    while (waiting.length > 0) {
      const batch = waiting.splice(-foldersAtOnce);
      // The question comes before the listing of a folder, because macOS
      // downloads a folder that is away when a process lists it.
      const away = await this.#availability.away(
        batch.map((folder) => resolve(this.#folder.path, folder)),
        this.#signal,
      );
      for (const folder of batch) {
        const { files, folders } = await this.#entries(folder, away);
        for (let start = 0; start < files.length; start += statsAtOnce) {
          this.#signal?.throwIfAborted();
          const listed = await Promise.all(
            files
              .slice(start, start + statsAtOnce)
              .map((entry) => this.#file(folder, entry)),
          );
          for (const record of fileRecords(
            this.#folder.path,
            listed.filter((file) => file !== undefined),
          )) {
            empty = false;
            yield record;
          }
          if (this.#unreadFolders.has(folder)) break;
        }
        if (this.#unreadFolders.has(folder)) continue;
        // One push with every path overflows the stack for a very wide folder.
        for (const path of folders) waiting.push(path);
      }
    }
    await this.#assertSameFolder(empty);
  }

  // A disk that is not mounted leaves an empty folder in its place, and one
  // that goes away during the pass takes the folders below it with it. Both
  // look as if the user deleted the files, so the listing fails before the
  // diff judges the files that it does not have.
  async #assertSameFolder(empty: boolean): Promise<void> {
    if ((await this.#folder.inode()) !== this.#now.inode)
      throw new DirectoryUnavailableError(
        this.#folder.path,
        'another folder took its place during the pass',
      );
    if (empty && this.#last !== null && this.#last.inode !== this.#now.inode)
      throw new DirectoryUnavailableError(
        this.#folder.path,
        'an empty folder took the place of the one that the last pass read',
      );
  }

  // The paths of the files and the folders in folder that the options take:
  // none for a folder that went away after its parent was listed.
  async #entries(
    folder: string,
    away: ReadonlySet<string>,
  ): Promise<{
    readonly files: readonly Entry[];
    readonly folders: readonly string[];
  }> {
    this.#signal?.throwIfAborted();
    const files: Entry[] = [];
    const folders: string[] = [];
    for (const entry of await this.#names(folder)) {
      // The name of an unread entry is not exact, but the options can still
      // leave it out.
      const path = below(folder, entry.name.toString());
      const taken = entry.isDirectory()
        ? this.#selection.entersFolder(path)
        : entry.isFile() && this.#selection.takesFile(path);
      if (!taken) continue;
      const availableLocally = !away.has(join(this.#folder.path, path));
      if (!isUtf8(entry.name))
        this.#unreadNames.push(below(folder, escaped(entry.name)));
      else if (entry.isFile()) files.push({ path, availableLocally });
      else if (availableLocally) folders.push(path);
      else this.#awayFolders.add(path);
    }
    return { files, folders };
  }

  async #names(folder: string): Promise<Dirent<Buffer>[]> {
    try {
      return await readdir(join(this.#folder.path, folder), {
        withFileTypes: true,
        encoding: 'buffer',
      });
    } catch (error) {
      if (folder === '' || !isErrno(error, 'ENOENT'))
        this.#refused(folder, error);
      return [];
    }
  }

  // undefined for a file that went away after its folder was listed, or that
  // the system refused.
  async #file(
    folder: string,
    { path, availableLocally }: Entry,
  ): Promise<ListedFile | undefined> {
    let stat: BigIntStats;
    try {
      stat = await lstat(join(this.#folder.path, path), { bigint: true });
    } catch (error) {
      if (!isErrno(error, 'ENOENT')) this.#refused(folder, error);
      return undefined;
    }
    if (!stat.isFile()) return undefined;
    if (this.#readsFiles && availableLocally) await this.#checkAccess(path);
    return { path, stat, availableLocally };
  }

  // Asks and does not open the file: each pass names every refused file, so
  // it asks for each file, and an open of an iCloud file can download it.
  async #checkAccess(path: string): Promise<void> {
    try {
      await access(join(this.#folder.path, path), constants.R_OK);
    } catch (error) {
      if (isErrno(error, 'EACCES') || isErrno(error, 'EPERM'))
        this.#refusedFiles.add(path);
      else if (!isErrno(error, 'ENOENT')) throw error;
    }
  }

  // A folder whose names or files the system refuses is unread. The folder of
  // the source then fails as a whole.
  #refused(folder: string, error: unknown): void {
    if (!(Error.isError(error) && 'syscall' in error)) throw error;
    if (folder === '') throw this.#folder.unavailable(error);
    this.#unreadFolders.add(folder);
  }
}

// The path in the source's folder of name, which is in folder.
function below(folder: string, name: string): string {
  return folder === '' ? name : `${folder}/${name}`;
}

// A name that is not UTF-8, with each byte that is not printable ASCII as
// \xNN, so two names never read as one.
function escaped(name: Buffer): string {
  return name
    .toString('latin1')
    .replaceAll(
      /[^ -~]/g,
      (byte) =>
        String.raw`\x${byte.charCodeAt(0).toString(16).padStart(2, '0')}`,
    );
}

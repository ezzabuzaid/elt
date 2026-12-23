import { isUtf8 } from 'node:buffer';
import type { BigIntStats, Dirent } from 'node:fs';
import { access, constants, lstat, readdir } from 'node:fs/promises';
import { dirname, join, resolve } from 'node:path';

import { isErrno } from '@zukhruf/fs';

import { DirectoryUnavailableError } from './directory-unavailable-error.ts';
import { Disks } from './disks.ts';
import type { FileSelection } from './file-selection.ts';
import {
  type FileRecord,
  type ListedFile,
  fileRecords,
  hasDateTimes,
} from './files-stream.ts';
import { folderIdentity } from './folder-identity.ts';
import type { FolderState } from './folder-state.ts';
import type { Folder } from './folder.ts';
import { upward } from './upward.ts';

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

// A folder to list, with the device of the folder that holds it.
type WaitingFolder = { readonly path: string; readonly above: bigint };

// One pass over the files of a folder that the options take. It holds the
// names of one folder at a time, and the placeholders of one batch of folders.
export class Listing {
  readonly #folder: Folder;
  readonly #selection: FileSelection;
  readonly #availability: Availability;
  readonly #root: BigIntStats;
  readonly #last: FolderState | null;
  readonly #signal: AbortSignal | undefined;
  readonly #disks: Disks;
  readonly #unreadFolders = new Set<string>();
  readonly #unreadNames: string[] = [];
  readonly #awayFolders = new Set<string>();
  readonly #unreadFiles = new Set<string>();
  readonly #readsFiles: boolean;

  constructor(
    folder: Folder,
    selection: FileSelection,
    availability: Availability,
    // The folder at the path when the pass started.
    root: BigIntStats,
    // What the last STATE saved.
    last: FolderState | null,
    // Whether the copy also reads the files, not only their rows.
    readsFiles: boolean,
    signal: AbortSignal | undefined,
  ) {
    this.#folder = folder;
    this.#selection = selection;
    this.#availability = availability;
    this.#root = root;
    this.#last = last;
    this.#disks = new Disks(folder, selection, last?.disks ?? []);
    this.#readsFiles = readsFiles;
    this.#signal = signal;
  }

  // The unread entries, by their path in the folder.
  get unread(): readonly string[] {
    return [
      ...this.#unreadFolders,
      ...this.#disks.unread,
      ...this.#unreadNames,
      ...this.#unreadFiles,
    ];
  }

  // What a STATE saves of the folder at this moment. A STATE before the end
  // commits files that were found in the folder, so it names the folder too.
  // A folder that only holds disks, such as /run/media/<user>, can be made
  // again at each boot, so its identity counts from its first own file.
  get state(): FolderState {
    return {
      identity: this.#disks.folderHasFile
        ? folderIdentity(this.#root)
        : (this.#last?.identity ?? null),
      disks: this.#disks.state,
    };
  }

  // Whether the listing tells that a file it does not have is gone: it read
  // the folder that held the file. The disks come first, because a disk has to
  // know each row that it hides, also one that is in another unread entry.
  covers(path: string): boolean {
    return (
      !this.#disks.hides(path) &&
      !this.#unreadFiles.has(path) &&
      !this.#isUnread(dirname(path))
    );
  }

  // Whether the folder of path was not read, or is in one that was not.
  #isUnread(path: string): boolean {
    return upward(path).some(
      (folder) =>
        this.#unreadFolders.has(folder) || this.#awayFolders.has(folder),
    );
  }

  async *records(): AsyncGenerator<FileRecord> {
    const waiting: WaitingFolder[] = [{ path: '', above: this.#root.dev }];
    while (waiting.length > 0) {
      const batch = waiting.splice(-foldersAtOnce);
      // The question comes before the listing of a folder, because macOS
      // downloads a folder that is away when a process lists it.
      const away = await this.#availability.away(
        batch.map(({ path }) => resolve(this.#folder.path, path)),
        this.#signal,
      );
      for (const { path: folder, above } of batch) {
        const device = await this.#device(folder, above);
        if (device === null) continue;
        const { files, folders } = await this.#entries(folder, away);
        for (let start = 0; start < files.length; start += statsAtOnce) {
          this.#signal?.throwIfAborted();
          const listed = await Promise.all(
            files
              .slice(start, start + statsAtOnce)
              .map((entry) => this.#file(folder, entry)),
          );
          const records = fileRecords(
            this.#folder.path,
            listed.filter((file) => file !== undefined),
          );
          if (records.length > 0) this.#disks.holdFiles(folder);
          yield* records;
          if (this.#unreadFolders.has(folder)) break;
        }
        if (this.#unreadFolders.has(folder)) continue;
        // One push with every path overflows the stack for a very wide folder.
        for (const path of folders) waiting.push({ path, above: device });
      }
    }
    await this.#assertSameFolder();
    await this.#disks.settle((path) => this.#isUnread(path));
  }

  // The device of folder. It is not the one of the folder above when a disk
  // is mounted there. null for a folder that went away after its parent was
  // listed, or that the system refused.
  async #device(folder: string, above: bigint): Promise<bigint | null> {
    if (folder === '') return this.#root.dev;
    let stat: BigIntStats;
    try {
      stat = await lstat(join(this.#folder.path, folder), { bigint: true });
    } catch (error) {
      if (!isErrno(error, 'ENOENT')) this.#refused(folder, error);
      return null;
    }
    if (!stat.isDirectory()) return null;
    if (stat.dev !== above) this.#disks.addFound(folder, folderIdentity(stat));
    return stat.dev;
  }

  // A disk that is not mounted leaves an empty folder in its place, and one
  // that goes away during the pass takes the folders below it with it. Both
  // look as if the user deleted the files, so the listing fails before the
  // diff judges the files that it does not have. A file on a disk below does
  // not tell that the folder itself is the same.
  async #assertSameFolder(): Promise<void> {
    const identity = folderIdentity(this.#root);
    const saved = this.#last?.identity ?? null;
    if (folderIdentity(await this.#folder.stat()) !== identity)
      throw new DirectoryUnavailableError(
        this.#folder.path,
        'another folder took its place during the pass',
      );
    if (!this.#disks.folderHasFile && saved !== null && saved !== identity)
      throw new DirectoryUnavailableError(
        this.#folder.path,
        'another folder took the place of the one that the last pass read, and the pass could load no file of its own from it',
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
      if (
        folder === '' ||
        !isErrno(error, 'ENOENT') ||
        (await this.#isShown(folder))
      )
        this.#refused(folder, error);
      return [];
    }
  }

  // Whether the system still shows a folder that it could not list. autofs of
  // Linux answers ENOENT for a mount whose server is down.
  async #isShown(folder: string): Promise<boolean> {
    try {
      await lstat(join(this.#folder.path, folder));
      return true;
    } catch (error) {
      return !isErrno(error, 'ENOENT');
    }
  }

  // undefined for a file that went away after its folder was listed, that the
  // system does not answer for, that it refuses to a copy that reads files, or
  // whose times a row cannot hold.
  async #file(
    folder: string,
    { path, availableLocally }: Entry,
  ): Promise<ListedFile | undefined> {
    const original = join(this.#folder.path, path);
    let stat: BigIntStats;
    let readable: boolean;
    try {
      stat = await lstat(original, { bigint: true });
      if (!stat.isFile()) return undefined;
      readable = !this.#readsFiles || (await isReadable(original));
    } catch (error) {
      if (!isErrno(error, 'ENOENT')) this.#refused(folder, error);
      return undefined;
    }
    if (!readable || !hasDateTimes(stat)) {
      this.#unreadFiles.add(path);
      return undefined;
    }
    return { path, stat, availableLocally };
  }

  // A folder whose names or files the system refuses is unread. The folder of
  // the source then fails as a whole.
  #refused(folder: string, error: unknown): void {
    if (!(Error.isError(error) && 'syscall' in error)) throw error;
    if (folder === '') throw this.#folder.unavailable(error);
    this.#unreadFolders.add(folder);
  }
}

// Asks and does not open the file: a pass asks for each file, and an open of an
// iCloud file can download it.
async function isReadable(path: string): Promise<boolean> {
  try {
    await access(path, constants.R_OK);
    return true;
  } catch (error) {
    if (isErrno(error, 'EACCES') || isErrno(error, 'EPERM')) return false;
    throw error;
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

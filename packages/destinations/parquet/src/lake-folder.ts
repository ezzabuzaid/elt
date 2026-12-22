import { mkdirSync, readdirSync, renameSync, rmSync, statSync } from 'node:fs';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

import { isErrno, syncDirectory } from '@zukhruf/fs';

import { type DraftFile, DraftsFolder } from './drafts-folder.ts';
import { stateFolder } from './parquet-table.ts';
import { PassesFolder } from './passes-folder.ts';
import { fileNumber, overwrittenFile } from './table-files.ts';

// A scheme has two letters or more, so the drive of a Windows path is none.
const scheme = /^[a-z][a-z\d+.-]+:/i;

function localPath(url: string | URL): string {
  const text = String(url);
  if (text === '') throw new TypeError('Parquet requires the url of a folder');
  const prefix = scheme.exec(text)?.[0];
  if (prefix === undefined) return resolve(text);
  if (/^file:/i.test(text)) return fileURLToPath(text);
  throw new TypeError(
    `Parquet writes to a local folder, a path or a file: URL, not to ${prefix}`,
  );
}

// A Parquet file of a table, by the names of its folder and of itself.
export type TableFile = { readonly folder: string; readonly file: string };

// The folder that one destination writes: a folder for each table, and the
// folder of the state.
export class LakeFolder {
  readonly #path: string;
  // The drafts of every load. They are on the file system of the tables, so a
  // rename moves one into a table, and no Parquet glob matches one.
  readonly loads: DraftsFolder;
  // The passes that ParquetSyncHistory records, while they run.
  readonly passes: PassesFolder;

  constructor(url: string | URL) {
    const path = localPath(url);
    // The first pipeline that uses the folder makes it, so only a look finds a
    // file here when the destination is declared.
    if (statSync(path, { throwIfNoEntry: false })?.isDirectory() === false)
      throw new TypeError(`Parquet requires a folder, and ${path} is a file`);
    this.#path = path;
    this.loads = new DraftsFolder(join(path, stateFolder, 'drafts'));
    this.passes = new PassesFolder(join(path, stateFolder, 'passes'));
  }

  get state(): string {
    return join(this.#path, stateFolder, 'state.sqlite');
  }

  // The Parquet files of the table in the folder of a name.
  files(folder: string): readonly string[] {
    try {
      return readdirSync(join(this.#path, folder), { withFileTypes: true })
        .filter(
          (entry) =>
            entry.isFile() &&
            (entry.name === overwrittenFile ||
              fileNumber(entry.name) !== undefined),
        )
        .map(({ name }) => name);
    } catch (error) {
      if (isErrno(error, 'ENOENT')) return [];
      throw error;
    }
  }

  // Renames a finished draft into its table, in one step (ADR 0001). A draft
  // that is gone was renamed before: nothing else takes one that a table
  // waits for.
  place({ folder, file, ...draft }: TableFile & DraftFile): void {
    if (!this.loads.holds(draft)) return;
    mkdirSync(join(this.#path, folder), { recursive: true });
    renameSync(this.loads.draft(draft), join(this.#path, folder, file));
  }

  remove({ folder, file }: TableFile): void {
    rmSync(join(this.#path, folder, file), { force: true });
  }

  // Puts the names of the files of a table on the disk. A table folder that a
  // person removed has none.
  async sync(folder: string): Promise<void> {
    try {
      await syncDirectory(join(this.#path, folder));
    } catch (error) {
      if (!isErrno(error, 'ENOENT')) throw error;
    }
    await syncDirectory(this.#path);
  }
}

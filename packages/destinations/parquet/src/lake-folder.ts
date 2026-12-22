import { randomUUID } from 'node:crypto';
import { mkdirSync, renameSync, rmSync, statSync } from 'node:fs';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

import { syncDirectory } from '@zukhruf/fs';

import { stateFolder } from './parquet-table.ts';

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

// The folder that one destination writes: a folder for each table, and the
// folder of the state.
export class LakeFolder {
  readonly #path: string;

  constructor(url: string | URL) {
    const path = localPath(url);
    // The folder is made at the first load, so only a look finds a file here
    // when the destination is declared.
    if (statSync(path, { throwIfNoEntry: false })?.isDirectory() === false)
      throw new TypeError(`Parquet requires a folder, and ${path} is a file`);
    this.#path = path;
  }

  // Makes the folders that a load writes into.
  create(): void {
    mkdirSync(this.#drafts, { recursive: true });
  }

  get state(): string {
    return join(this.#path, stateFolder, 'state.sqlite');
  }

  get #drafts(): string {
    return join(this.#path, stateFolder, 'drafts');
  }

  // A path for a new draft. No Parquet glob matches it, and it is on the file
  // system of the tables, so a rename moves it into one.
  draft(): string {
    return join(this.#drafts, `${randomUUID()}.tmp`);
  }

  // Whether an overwritten table is in the folder of a name.
  holds(folder: string): boolean {
    return (
      statSync(this.#overwritten(folder), { throwIfNoEntry: false }) !==
      undefined
    );
  }

  // Replaces a table with a finished draft in one step (ADR 0001).
  replace(folder: string, draft: string): void {
    mkdirSync(join(this.#path, folder), { recursive: true });
    renameSync(draft, this.#overwritten(folder));
  }

  // Puts the name of a replaced table on the disk.
  async sync(folder: string): Promise<void> {
    await syncDirectory(join(this.#path, folder));
    await syncDirectory(this.#path);
  }

  empty(folder: string): void {
    rmSync(this.#overwritten(folder), { force: true });
  }

  #overwritten(folder: string): string {
    return join(this.#path, folder, 'data.parquet');
  }
}

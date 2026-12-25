import { basename, join } from 'node:path';

import { type Check, Gauge } from '@zukhruf/async';

import { ChromiumBookmarks } from '@eltjs/sdk-chromium-bookmarks';
import type { ChromiumProfileFolders } from '@eltjs/sdk-chromium-browser';
import { chromiumHistoryVersion } from '@eltjs/sdk-chromium-history';
import {
  type ImportScope,
  selected,
} from '@eltjs/source-apple-macos/import-scope';

import { storeFiles } from './chromium-scan.ts';

// The History and Bookmarks files of each profile that the import selects, as
// one check sees them: each check reads the profile folders once for all the
// gauges of the source, and a check that finds no change lists none of them.
export class ProfileFiles extends Gauge<readonly string[]> {
  readonly #folders: ChromiumProfileFolders;
  readonly #scope: ImportScope;

  constructor(folders: ChromiumProfileFolders, scope: ImportScope) {
    super();
    this.#folders = folders;
    this.#scope = scope;
  }

  // The path of file in each selected profile that holds it, as of check.
  async paths(file: string, check: Check): Promise<string[]> {
    return (await this.value(check)).filter((path) => basename(path) === file);
  }

  protected async read(): Promise<readonly string[]> {
    return this.#folders
      .read()
      .filter(({ folder }) => selected(this.#scope.collectionIds, folder))
      .flatMap(({ path, files }) => files.map((file) => join(path, file)));
  }
}

// The path of one store file of each selected profile with its version, which
// is undefined while the file is unavailable. Each file has a version of its
// own, so a change to one is seen also while another is unavailable.
type FileVersions<V extends string | number> = readonly (readonly [
  path: string,
  version: V | undefined,
])[];

// The History of each selected profile and its version: a commit to one, and
// a profile that gains or loses one, change it.
export class HistoryGauge
  extends Gauge<FileVersions<number>>
  implements Disposable
{
  readonly #files: ProfileFiles;
  readonly #versions = new DisposableStack();
  readonly #histories = new Map<
    string,
    ReturnType<typeof chromiumHistoryVersion>
  >();

  constructor(files: ProfileFiles) {
    super();
    this.#files = files;
  }

  protected async read(check: Check): Promise<FileVersions<number>> {
    const paths = await this.#files.paths(storeFiles.history, check);
    return Promise.all(
      paths.map(async (path) => [path, await this.#version(path).value(check)]),
    );
  }

  [Symbol.dispose](): void {
    this.#versions.dispose();
  }

  #version(path: string): ReturnType<typeof chromiumHistoryVersion> {
    let version = this.#histories.get(path);
    if (version === undefined) {
      version = this.#versions.use(chromiumHistoryVersion(path));
      this.#histories.set(path, version);
    }
    return version;
  }
}

// The Bookmarks of each selected profile and its file stamp: a rewrite of
// one, and a profile that gains or loses one, change it.
export class BookmarksGauge extends Gauge<FileVersions<string>> {
  readonly #files: ProfileFiles;

  constructor(files: ProfileFiles) {
    super();
    this.#files = files;
  }

  protected async read(check: Check): Promise<FileVersions<string>> {
    const paths = await this.#files.paths(storeFiles.bookmarks, check);
    return Promise.all(
      paths.map(async (path) => [
        path,
        await ChromiumBookmarks.version(() => [path]).value(check),
      ]),
    );
  }
}

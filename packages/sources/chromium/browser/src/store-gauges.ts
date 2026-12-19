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

// The History of each selected profile and its version: a commit to one, and
// a profile that gains or loses one, change it.
export class HistoryGauge extends Gauge<string> implements Disposable {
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

  protected async read(check: Check): Promise<string> {
    return (await this.#files.paths(storeFiles.history, check))
      .map((path) => `${path}:${this.#version(path).current}`)
      .join();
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

// The file stamps of the Bookmarks of each selected profile: a rewrite of
// one, and a profile that gains or loses one, change them.
export class BookmarksGauge extends Gauge<string> {
  readonly #files: ProfileFiles;

  constructor(files: ProfileFiles) {
    super();
    this.#files = files;
  }

  protected async read(check: Check): Promise<string> {
    const paths = await this.#files.paths(storeFiles.bookmarks, check);
    return ChromiumBookmarks.version(() => paths).value(check);
  }
}

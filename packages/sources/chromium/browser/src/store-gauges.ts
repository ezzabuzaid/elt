import { basename, join } from 'node:path';

import { type Check, Gauge, TargetGauge } from '@zukhruf/async';

import { ChromiumBookmarks } from '@eltjs/sdk-chromium-bookmarks';
import type {
  ChromiumBrowser,
  ChromiumProfileFolders,
} from '@eltjs/sdk-chromium-browser';
import {
  StoreUnavailableError,
  chromiumHistoryVersion,
} from '@eltjs/sdk-chromium-history';
import {
  type ImportScope,
  selected,
} from '@eltjs/source-apple-macos/import-scope';

import { storeFiles } from './chromium-scan.ts';

// The History and Bookmarks files of each profile that the import selects, as
// one check sees them: each check reads the profile folders once for all the
// gauges of the source, and a check that finds no change lists none of them.
// The browser is unavailable while it left no store, and while this process
// may not list or enter its data folder. Its first run and a grant of access
// are thus a change for each stream, also for one whose file the browser does
// not write (elt ADR 0020).
export class ProfileFiles extends TargetGauge<readonly string[]> {
  readonly #browser: ChromiumBrowser;
  readonly #home: string;
  readonly #scope: ImportScope;
  readonly #folders: ChromiumProfileFolders;

  constructor(browser: ChromiumBrowser, home: string, scope: ImportScope) {
    super();
    this.#browser = browser;
    this.#home = home;
    this.#scope = scope;
    this.#folders = browser.profileFolders(home, Object.values(storeFiles));
  }

  // The path of file in each selected profile that holds it, as of check;
  // undefined while the browser is unavailable.
  async paths(file: string, check: Check): Promise<string[] | undefined> {
    const paths = await this.value(check);
    return paths?.filter((path) => basename(path) === file);
  }

  protected async readTarget(): Promise<readonly string[]> {
    const folders = this.#folders.read();
    // With no profile, only Local State can show that the browser ran.
    // Without it, lastWrite fails here as it fails the read of the streams.
    if (folders.length === 0) this.#browser.lastWrite(this.#home);
    return folders
      .filter(({ folder }) => selected(this.#scope.collectionIds, folder))
      .flatMap(({ path, files }) => files.map((file) => join(path, file)));
  }

  protected unavailable(error: unknown): boolean {
    return error instanceof StoreUnavailableError;
  }
}

// The path of one store file of each selected profile with its version, which
// is undefined while the file is unavailable. Each file has a version of its
// own, so a change to one is seen also while another is unavailable. The whole
// is undefined while the browser is unavailable.
type FileVersions<V extends string | number> =
  readonly (readonly [path: string, version: V | undefined])[] | undefined;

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
    if (paths === undefined) return undefined;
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
    if (paths === undefined) return undefined;
    return Promise.all(
      paths.map(async (path) => [
        path,
        await ChromiumBookmarks.version(() => [path]).value(check),
      ]),
    );
  }
}

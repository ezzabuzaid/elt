import { type Dirent, readdirSync, statSync } from 'node:fs';
import { join } from 'node:path';

import { type Check, Gauge } from '@zukhruf/async';

import type {
  AppDatabaseVersion,
  AppFilesVersion,
} from '@eltjs/sdk-macos-app-database';

import { appDatabase } from './app-database.ts';
import { type SafariLocation, storeFiles } from './safari-location.ts';

// Every History.db: the default profile's, and each other profile's, so a
// profile created while watching is picked up. Listed synchronously, for the
// reason AppFilesVersion gives.
function historyFiles(location: SafariLocation): string[] {
  const profiles = join(location.container, 'Profiles');
  let found: Dirent[];
  try {
    found = readdirSync(profiles, { withFileTypes: true });
  } catch (error) {
    if (!(Error.isError(error) && 'code' in error && error.code === 'ENOENT'))
      throw error;
    found = [];
  }
  const others = found
    .filter((entry) => entry.isDirectory())
    .map((entry) => join(profiles, entry.name, 'History.db'))
    .filter((path) => statSync(path, { throwIfNoEntry: false }) !== undefined);
  return [storeFiles(location).history, ...others];
}

// What changes when one Safari store does. Databases report commits through
// data_version, since Safari commits through WALs it keeps open and FSEvents
// reports a write only when the file closes; Safari rewrites each property
// list whole, so a changed file stamp marks a new one.
export type SafariVersion =
  AppDatabaseVersion | SafariHistoryVersion | AppFilesVersion;

// The data_version of every History.db, so a profile created while watching
// is a change of history.
export class SafariHistoryVersion extends Gauge<string> implements Disposable {
  readonly #location: SafariLocation;
  readonly #databases = new Map<string, AppDatabaseVersion>();

  constructor(location: SafariLocation) {
    super();
    this.#location = location;
  }

  protected async read(check: Check): Promise<string> {
    const paths = historyFiles(this.#location);
    for (const [path, version] of this.#databases)
      if (!paths.includes(path)) {
        version[Symbol.dispose]();
        this.#databases.delete(path);
      }
    // The reads start together, before this read first waits: a watch that
    // stops meanwhile disposes every version they opened.
    const versions = await Promise.all(
      paths.map((path) => this.#version(path).value(check)),
    );
    return versions.join(',');
  }

  [Symbol.dispose](): void {
    for (const version of this.#databases.values()) version[Symbol.dispose]();
    this.#databases.clear();
  }

  #version(path: string): AppDatabaseVersion {
    let version = this.#databases.get(path);
    if (version === undefined) {
      version = appDatabase.version(path);
      this.#databases.set(path, version);
    }
    return version;
  }
}

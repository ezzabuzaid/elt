import { readdirSync, statSync } from 'node:fs';
import { join } from 'node:path';

import { type Check, Gauge } from '@zukhruf/async';
import { MissingError, UnavailableError } from '@zukhruf/sqlite-data-version';

import {
  type AppDatabaseVersion,
  type AppFilesVersion,
  StoreUnavailableError,
} from '@eltjs/sdk-macos-app-database';

import { appDatabase, safariStore } from './app-database.ts';
import { type SafariLocation, storeFiles } from './safari-location.ts';

// The History.db of each profile but the default one. Listed synchronously,
// for the reason AppFilesVersion gives. A profile folder that this process may
// not enter can hold one, so its file is listed, and the read of that file
// says that it is denied. A Profiles folder that this process may not list
// fails the listing.
export function otherHistoryFiles(location: SafariLocation): string[] {
  const profiles = join(location.container, 'Profiles');
  return foldersIn(profiles)
    .map((folder) => join(profiles, folder, 'History.db'))
    .filter(canBeThere);
}

// Safari makes the Profiles folder with the first profile the user adds.
function foldersIn(profiles: string): string[] {
  try {
    return readdirSync(profiles, { withFileTypes: true })
      .filter((entry) => entry.isDirectory())
      .map(({ name }) => name);
  } catch (cause) {
    const unavailable = UnavailableError.from(profiles, cause);
    if (unavailable === undefined) throw cause;
    if (unavailable instanceof MissingError) return [];
    throw new StoreUnavailableError(safariStore, profiles, unavailable);
  }
}

function canBeThere(path: string): boolean {
  try {
    return statSync(path, { throwIfNoEntry: false }) !== undefined;
  } catch (cause) {
    if (UnavailableError.from(path, cause) === undefined) throw cause;
    return true;
  }
}

// What changes when one Safari store does. Databases report commits through
// data_version, since Safari commits through WALs it keeps open and FSEvents
// reports a write only when the file closes; Safari rewrites each property
// list whole, so a changed file stamp marks a new one.
export type SafariVersion =
  AppDatabaseVersion | SafariHistoryVersion | AppFilesVersion;

// The data_version of the default profile's History.db and of each other
// profile's, each undefined while its file is unavailable. The others are
// undefined as one while this process may not list the Profiles folder.
type HistoryVersions = readonly [
  history: number | undefined,
  others: readonly (number | undefined)[] | undefined,
];

// The data_version of every History.db, so a profile created while watching
// is a change of history. While the Profiles folder is denied, a commit to
// the default profile is still a change, and so is a grant of access (elt
// ADR 0020).
export class SafariHistoryVersion
  extends Gauge<HistoryVersions>
  implements Disposable
{
  readonly #location: SafariLocation;
  readonly #databases = new Map<string, AppDatabaseVersion>();

  constructor(location: SafariLocation) {
    super();
    this.#location = location;
  }

  protected async read(check: Check): Promise<HistoryVersions> {
    const others = this.#otherHistories();
    const paths = [storeFiles(this.#location).history, ...(others ?? [])];
    for (const [path, version] of this.#databases)
      if (!paths.includes(path)) {
        version[Symbol.dispose]();
        this.#databases.delete(path);
      }
    // The reads start together, before this read first waits: a watch that
    // stops meanwhile disposes every version they opened.
    const [history, ...versions] = await Promise.all(
      paths.map((path) => this.#version(path).value(check)),
    );
    return [history, others === undefined ? undefined : versions];
  }

  [Symbol.dispose](): void {
    for (const version of this.#databases.values()) version[Symbol.dispose]();
    this.#databases.clear();
  }

  // Undefined while this process may not list the Profiles folder.
  #otherHistories(): string[] | undefined {
    try {
      return otherHistoryFiles(this.#location);
    } catch (error) {
      if (error instanceof StoreUnavailableError) return undefined;
      throw error;
    }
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

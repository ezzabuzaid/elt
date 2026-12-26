import { DataVersion, lastWrite } from '@zukhruf/sqlite-data-version';
import {
  Snapshot,
  type SnapshotColumns,
  UnavailableError,
} from '@zukhruf/sqlite-snapshot';

import { AppDatabaseVersion } from './app-database-version.ts';
import type { Store } from './store.ts';
import { StoreUnavailableError, readOrUnavailable } from './unavailable.ts';

// One app's SQLite stores, read through the zukhruf packages. A store the
// process cannot open fails with StoreUnavailableError, whose message names
// the store and tells the user what to grant; a store without a column the
// reader reads fails with the package's MissingColumnsError, since no grant
// fixes an out-of-date reader.
export class AppDatabase {
  readonly #store: Store;

  constructor(store: Store) {
    this.#store = store;
  }

  snapshot(path: string, columns?: SnapshotColumns): Snapshot {
    try {
      const snapshot = new Snapshot(path);
      if (columns) snapshot.requireColumns(columns);
      return snapshot;
    } catch (error) {
      if (error instanceof UnavailableError)
        throw new StoreUnavailableError(this.#store, path, error);
      throw error;
    }
  }

  // A store whose app holds SQLite's exclusive locking mode, as Chromium
  // holds its History, lets no reader in: the snapshot reads a checked copy
  // at the app's last commit.
  async snapshotOfExclusiveOwner(
    path: string,
    columns?: SnapshotColumns,
  ): Promise<Snapshot> {
    try {
      const snapshot = await Snapshot.ofExclusiveOwner(path);
      if (columns) snapshot.requireColumns(columns);
      return snapshot;
    } catch (error) {
      if (error instanceof UnavailableError)
        throw new StoreUnavailableError(this.#store, path, error);
      throw error;
    }
  }

  version(path: string): AppDatabaseVersion {
    return new AppDatabaseVersion(() => new DataVersion(path));
  }

  versionOfExclusiveOwner(path: string): AppDatabaseVersion {
    return new AppDatabaseVersion(() => DataVersion.ofExclusiveOwner(path));
  }

  lastWrite(path: string): Date {
    return readOrUnavailable(path, this.#store, () => lastWrite(path));
  }

  // When the app last wrote any of its files: those known by name, and those
  // that listed finds, such as one in each profile folder. A file that is not
  // there tells nothing. A denied file, or a denied listing, which fails with
  // StoreUnavailableError, fails what reads it, and fails this answer only
  // when no file gives a time. With no file there, the first known one is the
  // store that is missing.
  latestWrite(
    known: readonly [string, ...string[]],
    listed: () => readonly string[] = () => [],
  ): Date {
    const refusals: StoreUnavailableError[] = [];
    // What read gives, or nothing when the store is not there or denied.
    const told = <T>(read: () => T): T[] => {
      try {
        return [read()];
      } catch (error) {
        if (!(error instanceof StoreUnavailableError)) throw error;
        if (!error.missing) refusals.push(error);
        return [];
      }
    };
    const writes = [...known, ...told(listed).flat()].flatMap((path) =>
      told(() => this.lastWrite(path).getTime()),
    );
    if (writes.length > 0) return new Date(Math.max(...writes));
    const [refusal] = refusals;
    if (refusal !== undefined) throw refusal;
    // The look at the first file says what is missing.
    return this.lastWrite(known[0]);
  }
}

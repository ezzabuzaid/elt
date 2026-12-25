import { type Dirent, readdirSync } from 'node:fs';
import { join } from 'node:path';

import { type Check, Gauge } from '@zukhruf/async';
import { UnavailableError } from '@zukhruf/sqlite-data-version';

import {
  type AppDatabaseVersion,
  StoreUnavailableError,
} from '@eltjs/sdk-macos-app-database';

import { AddressBookStore, storeFile } from './address-book-store.ts';
import { appDatabase, contactsStore } from './app-database.ts';

// The Contacts folder in the home folder `home`.
export const addressBookDirectory = (home: string): string =>
  join(home, 'Library/Application Support/AddressBook');

// Contacts keeps one Core Data store per account under Sources/<id>, and the
// On My Mac store at the root. A store that cannot be listed or opened throws,
// as unavailable when it is missing or denied, else as itself: an account
// read as empty would delete its contacts from every target.
function storeDirectories(
  directory: string,
): { readonly source: string | null; readonly directory: string }[] {
  const sources = join(directory, 'Sources');
  let entries: Dirent[];
  try {
    entries = readdirSync(sources, { withFileTypes: true });
  } catch (cause) {
    const unavailable = UnavailableError.from(sources, cause);
    if (unavailable === undefined) throw cause;
    throw new StoreUnavailableError(contactsStore, sources, unavailable);
  }
  return [
    { source: null, directory },
    ...entries
      .filter((entry) => entry.isDirectory())
      .map((entry) => entry.name)
      .sort()
      .map((source) => ({ source, directory: join(sources, source) })),
  ];
}

// Every account's store. Stores commit separately, so two accounts are not
// pinned to the same instant. Hold it only while reading: an open read stops
// contactsd checkpointing the WAL.
export class AddressBook implements AsyncDisposable {
  readonly stores: readonly AddressBookStore[];

  private constructor(stores: readonly AddressBookStore[]) {
    this.stores = stores;
  }

  static async open(directory: string): Promise<AddressBook> {
    const stores: AddressBookStore[] = [];
    try {
      for (const found of storeDirectories(directory)) {
        stores.push(AddressBookStore.open(found.source, found.directory));
      }
      return new AddressBook(stores);
    } catch (cause) {
      for (const store of stores) store[Symbol.dispose]();
      throw cause;
    }
  }

  async [Symbol.asyncDispose](): Promise<void> {
    for (const store of this.stores) store[Symbol.dispose]();
  }
}

// contactsd commits through WALs it keeps open; each store's probe changes
// with each commit to it, and an added or removed account changes the store
// set. A change watcher reads it as a gauge.
export class AddressBookVersion extends Gauge<string> implements Disposable {
  readonly #stores = new Map<string, AppDatabaseVersion>();
  readonly directory: string;

  constructor(directory: string) {
    super();
    this.directory = directory;
  }

  protected async read(check: Check): Promise<string> {
    const paths = storeDirectories(this.directory).map(({ directory }) =>
      join(directory, storeFile),
    );
    for (const [path, version] of this.#stores)
      if (!paths.includes(path)) {
        version[Symbol.dispose]();
        this.#stores.delete(path);
      }
    // The reads start together, before this read first waits: a watch that
    // stops meanwhile disposes every version they opened.
    const versions = await Promise.all(
      paths.map(async (path) => {
        let version = this.#stores.get(path);
        if (version === undefined) {
          version = appDatabase.version(path);
          this.#stores.set(path, version);
        }
        return [path, await version.value(check)];
      }),
    );
    return JSON.stringify(versions);
  }

  [Symbol.dispose](): void {
    for (const version of this.#stores.values()) version[Symbol.dispose]();
    this.#stores.clear();
  }
}

// Contacts' own Core Data stores, read without Contacts.app or the Contacts
// framework.
export class ContactsStore {
  readonly #directory: string;

  constructor(directory: string) {
    this.#directory = directory;
  }

  open(): Promise<AddressBook> {
    return AddressBook.open(this.#directory);
  }

  version(): AddressBookVersion {
    return new AddressBookVersion(this.#directory);
  }
}

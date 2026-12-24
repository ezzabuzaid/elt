import { readdirSync, statSync } from 'node:fs';
import { join } from 'node:path';

import { FileStamps } from '@zukhruf/fs';
import { MissingError, UnavailableError } from '@zukhruf/sqlite-data-version';

import {
  type IndexedDBDatabase,
  IndexedDBFormatError,
  readIndexedDB,
} from '@eltjs/codec-chromium-indexeddb';
import {
  AppFilesVersion,
  StoreUnavailableError,
} from '@eltjs/sdk-macos-app-database';

import { teamsStore } from './app-database.ts';
import { TeamsFormatError } from './errors.ts';
import { Fields } from './fields.ts';
import { readTeamsClient } from './teams-client-reader.ts';
import type { TeamsAccount, TeamsClient } from './teams-client.ts';

// New Teams runs its web client in Edge WebView2 inside its App Store
// container; work and school accounts share the WebView profile tfw, whose
// web client keeps its caches in the IndexedDB of teams.microsoft.com.
const profile =
  'Library/Containers/com.microsoft.teams2/Data/Library/Application Support/Microsoft/MSTeams/EBWebView/WV2Profile_tfw';
const indexedDB = 'IndexedDB/https_teams.microsoft.com_0.indexeddb.leveldb';
// Each manager of the web client keeps its own database per account and
// language, Teams:<manager>:react-web-client:<ids>:<locale>, where <ids> is
// mostly <tenant>:<user>, for some managers <tenant>:8:orgid:<user>, and for
// a few <user>:<tenant>. The conversation manager's names the account.
const databaseName = /^Teams:([^:]+):react-web-client:(.+):([^:]+)$/;
// The tokens of <tenant>:8:orgid:<user> that name no id.
const orgIdTokens = new Set(['8', 'orgid']);
// LevelDB compacts its files into new ones and deletes the old while Teams
// runs; a read that loses that race reads again.
const attempts = 3;

// The WebView profile of Teams in the given home folder.
export function teamsDirectory(home: string): string {
  return join(home, profile);
}

export class TeamsStore {
  readonly #directory: string;

  constructor(directory: string) {
    this.#directory = directory;
  }

  // Every account signed in to the app, as its web client last saved it. A
  // store decodes as it is read, and opens its blob files then, so a file
  // LevelDB or Chromium removes meanwhile is missing at either step.
  async clients(): Promise<TeamsClient[]> {
    for (let attempt = 1; ; attempt++) {
      try {
        const databases = await readIndexedDB(join(this.#directory, indexedDB));
        return await Promise.all(
          (await accounts(databases)).map(({ account, managers }) =>
            readTeamsClient(account, managers),
          ),
        );
      } catch (error) {
        if (error instanceof IndexedDBFormatError)
          throw new TeamsFormatError('IndexedDB', error.message, error);
        if (
          errorCode(error) === 'ENOENT' &&
          attempt < attempts &&
          this.#exists()
        )
          continue;
        throw this.#unavailable(error);
      }
    }
  }

  // The change signal: it changes whenever the web client writes its caches.
  version(): AppFilesVersion {
    return new AppFilesVersion(() => this.#files());
  }

  // When the web client last wrote its caches. It writes them only while
  // the app runs, so a closed app's store stays as of then.
  lastWrite(): Date {
    const written = this.#saved().modifiedAt;
    // The web client has not made its database yet.
    if (written === undefined)
      throw new StoreUnavailableError(
        teamsStore,
        this.#directory,
        new MissingError(join(this.#directory, indexedDB), undefined),
      );
    return written;
  }

  #saved(): FileStamps {
    try {
      return FileStamps.readSync(this.#files());
    } catch (error) {
      throw this.#unavailable(error);
    }
  }

  // A StoreUnavailableError for a store that is not there, or that macOS
  // keeps from a process without Full Disk Access; any other error as it is.
  #unavailable(error: unknown): unknown {
    const unavailable = UnavailableError.from(this.#directory, error);
    return unavailable === undefined
      ? error
      : new StoreUnavailableError(teamsStore, this.#directory, unavailable);
  }

  // The files of the web client's database. A file LevelDB removed after the
  // folder was listed is missing. CURRENT never is: LevelDB replaces it by a
  // rename, never removes it.
  #files(): string[] {
    const directory = join(this.#directory, indexedDB);
    return readdirSync(directory)
      .sort()
      .map((name) => join(directory, name));
  }

  #exists(): boolean {
    try {
      return statSync(join(this.#directory, indexedDB)).isDirectory();
    } catch {
      return false;
    }
  }
}

type Account = {
  readonly account: TeamsAccount;
  readonly managers: ReadonlyMap<string, IndexedDBDatabase>;
};

// When Teams' language changes, its web client starts a new set of databases
// for each account and leaves the old set behind, so an account reads the set
// it synced last.
async function accounts(
  databases: readonly IndexedDBDatabase[],
): Promise<Account[]> {
  const named = databases.flatMap((database) => {
    const parts = databaseName.exec(database.name);
    if (parts === null) return [];
    const [, manager = '', ids = '', locale = ''] = parts;
    return [
      {
        database,
        manager,
        locale,
        ids: ids.split(':').filter((id) => !orgIdTokens.has(id)),
      },
    ];
  });
  const live = new Map<string, Account>();
  for (const { database, manager, locale, ids } of named) {
    if (manager !== 'conversation-manager') continue;
    const [tenantId, userId] = ids;
    if (tenantId === undefined || userId === undefined)
      throw new TeamsFormatError(database.name, 'it names no tenant and user');
    const managers = new Map(
      named
        .filter(
          (other) =>
            other.locale === locale &&
            other.ids.length === 2 &&
            other.ids.includes(tenantId) &&
            other.ids.includes(userId),
        )
        .map(({ manager, database }) => [manager, database]),
    );
    const other = live.get(`${tenantId}:${userId}`);
    if (
      other !== undefined &&
      (await lastSynced(other.managers)) >= (await lastSynced(managers))
    )
      continue;
    live.set(`${tenantId}:${userId}`, {
      account: {
        userId,
        tenantId,
        mri: `8:orgid:${userId}`,
        tenantDomains: await tenantDomains(managers.get('tenant-manager')),
      },
      managers,
    });
  }
  return [...live.values()];
}

// When the client last synced any conversation of this set.
async function lastSynced(
  managers: ReadonlyMap<string, IndexedDBDatabase>,
): Promise<number> {
  const database = managers.get('syncstate-manager');
  const states = database?.objectStores.find(
    ({ name }) => name === 'syncstates',
  );
  if (database === undefined || states === undefined)
    return Number.NEGATIVE_INFINITY;
  return Math.max(
    Number.NEGATIVE_INFINITY,
    ...(await states.records()).map(
      ({ key, value }) =>
        new Fields(
          value,
          `${database.name}/syncstates`,
          JSON.stringify(key),
        ).number('lastSyncTime') ?? Number.NEGATIVE_INFINITY,
    ),
  );
}

async function tenantDomains(
  database: IndexedDBDatabase | undefined,
): Promise<string[]> {
  const store = database?.objectStores.find(({ name }) => name === 'tenant');
  const record = (await store?.records())?.find(({ key }) => key === 'domains');
  return database === undefined || record === undefined
    ? []
    : new Fields(record.value, `${database.name}/tenant`, 'domains').strings(
        'value',
      );
}

function errorCode(error: unknown): unknown {
  return Error.isError(error) && 'code' in error ? error.code : undefined;
}

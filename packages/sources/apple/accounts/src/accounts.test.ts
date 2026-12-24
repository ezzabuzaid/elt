import assert from 'node:assert/strict';
import { execFileSync, spawnSync } from 'node:child_process';
import { chmod } from 'node:fs/promises';
import { homedir } from 'node:os';
import { join } from 'node:path';
import type { DatabaseSync } from 'node:sqlite';
import { test } from 'node:test';
import { pathToFileURL } from 'node:url';

import { createClock } from '@sinonjs/fake-timers';
import { SemaphoreSlim } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { RollbackJournal, open } from '@zukhruf/sqlite-open';
import { waitFor } from '@zukhruf/testing/async';

import { Connection, Copy, Pipeline, PipelineError } from '@eltjs/elt';
import {
  SQLiteDestination,
  SQLiteSyncHistory,
  warehouse,
} from '@eltjs/elt-sqlite';
import {
  StoreUnavailableError,
  accountsStorePath,
} from '@eltjs/sdk-apple-accounts';

import { AppleAccountsSource } from './apple-accounts-source.ts';

// The destination, with the warehouse declaration applied to its file, as a
// host applies it before the first load.
function withWarehouse(destination: SQLiteDestination): SQLiteDestination {
  using database = open(destination.path);
  warehouse.apply(database, { rows: 'keep' });
  return destination;
}

type Archivable =
  | string
  | number
  | boolean
  | readonly Archivable[]
  | { readonly [key: string]: Archivable };

// A synthetic Accounts4.sqlite with every table macOS 27's Accounts framework
// writes, as its schema declares them, and values stored as real
// NSKeyedArchiver archives.
class ScratchAccountsStore implements Disposable {
  readonly #database: DatabaseSync;

  constructor(path: string) {
    this.#database = open(path, { journal: new RollbackJournal() });
    this.#database.exec(`
      CREATE TABLE ZACCESSOPTIONSKEY ( Z_PK INTEGER PRIMARY KEY, Z_ENT INTEGER, Z_OPT INTEGER, ZNAME VARCHAR , ZENUMVALUE INTEGER);
      CREATE TABLE Z_1OWNINGACCOUNTTYPES ( Z_1ACCESSKEYS INTEGER, Z_4OWNINGACCOUNTTYPES INTEGER, PRIMARY KEY (Z_1ACCESSKEYS, Z_4OWNINGACCOUNTTYPES) );
      CREATE TABLE ZACCOUNT ( Z_PK INTEGER PRIMARY KEY, Z_ENT INTEGER, Z_OPT INTEGER, ZACTIVE INTEGER, ZAUTHENTICATED INTEGER, ZSUPPORTSAUTHENTICATION INTEGER, ZVISIBLE INTEGER, ZWARMINGUP INTEGER, ZACCOUNTTYPE INTEGER, ZPARENTACCOUNT INTEGER, ZDATE TIMESTAMP, ZLASTCREDENTIALRENEWALREJECTIONDATE TIMESTAMP, ZACCOUNTDESCRIPTION VARCHAR, ZAUTHENTICATIONTYPE VARCHAR, ZCREDENTIALTYPE VARCHAR, ZIDENTIFIER VARCHAR, ZMODIFICATIONID VARCHAR, ZOWNINGBUNDLEID VARCHAR, ZUSERNAME VARCHAR, ZDATACLASSPROPERTIES BLOB );
      CREATE TABLE Z_2ENABLEDDATACLASSES ( Z_2ENABLEDACCOUNTS INTEGER, Z_7ENABLEDDATACLASSES INTEGER, PRIMARY KEY (Z_2ENABLEDACCOUNTS, Z_7ENABLEDDATACLASSES) );
      CREATE TABLE Z_2PROVISIONEDDATACLASSES ( Z_2PROVISIONEDACCOUNTS INTEGER, Z_7PROVISIONEDDATACLASSES INTEGER, PRIMARY KEY (Z_2PROVISIONEDACCOUNTS, Z_7PROVISIONEDDATACLASSES) );
      CREATE TABLE ZACCOUNTPROPERTY ( Z_PK INTEGER PRIMARY KEY, Z_ENT INTEGER, Z_OPT INTEGER, ZOWNER INTEGER, ZKEY VARCHAR, ZVALUE BLOB );
      CREATE TABLE ZACCOUNTTYPE ( Z_PK INTEGER PRIMARY KEY, Z_ENT INTEGER, Z_OPT INTEGER, ZOBSOLETE INTEGER, ZSUPPORTSAUTHENTICATION INTEGER, ZSUPPORTSMULTIPLEACCOUNTS INTEGER, ZVISIBILITY INTEGER, ZACCOUNTTYPEDESCRIPTION VARCHAR, ZCREDENTIALPROTECTIONPOLICY VARCHAR, ZCREDENTIALTYPE VARCHAR, ZIDENTIFIER VARCHAR, ZOWNINGBUNDLEID VARCHAR );
      CREATE TABLE Z_4SUPPORTEDDATACLASSES ( Z_4SUPPORTEDTYPES INTEGER, Z_7SUPPORTEDDATACLASSES INTEGER, PRIMARY KEY (Z_4SUPPORTEDTYPES, Z_7SUPPORTEDDATACLASSES) );
      CREATE TABLE Z_4SYNCABLEDATACLASSES ( Z_4SYNCABLETYPES INTEGER, Z_7SYNCABLEDATACLASSES INTEGER, PRIMARY KEY (Z_4SYNCABLETYPES, Z_7SYNCABLEDATACLASSES) );
      CREATE TABLE ZAUTHORIZATION ( Z_PK INTEGER PRIMARY KEY, Z_ENT INTEGER, Z_OPT INTEGER, ZACCOUNTTYPE INTEGER, ZBUNDLEID VARCHAR, ZGRANTEDPERMISSIONS VARCHAR, ZOPTIONS BLOB );
      CREATE TABLE ZCREDENTIALITEM ( Z_PK INTEGER PRIMARY KEY, Z_ENT INTEGER, Z_OPT INTEGER, ZPERSISTENT INTEGER, ZEXPIRATIONDATE TIMESTAMP, ZACCOUNTIDENTIFIER VARCHAR, ZSERVICENAME VARCHAR );
      CREATE TABLE ZDATACLASS ( Z_PK INTEGER PRIMARY KEY, Z_ENT INTEGER, Z_OPT INTEGER, ZNAME BLOB , ZENUMVALUE INTEGER);
    `);
  }

  dataclass(name: string, enumValue: number): void {
    this.#database
      .prepare('INSERT INTO ZDATACLASS (ZNAME, ZENUMVALUE) VALUES (?, ?)')
      .run(this.#archive(name), enumValue);
  }

  accountType(type: {
    readonly identifier: string;
    readonly description: string;
    readonly supported?: readonly string[];
    readonly syncable?: readonly string[];
  }): void {
    const pk = Number(
      this.#database
        .prepare(
          `INSERT INTO ZACCOUNTTYPE (ZIDENTIFIER, ZACCOUNTTYPEDESCRIPTION,
             ZSUPPORTSAUTHENTICATION, ZSUPPORTSMULTIPLEACCOUNTS, ZOBSOLETE,
             ZVISIBILITY)
           VALUES (?, ?, 1, 1, 0, 1)`,
        )
        .run(type.identifier, type.description).lastInsertRowid,
    );
    for (const name of type.supported ?? [])
      this.#database
        .prepare('INSERT INTO Z_4SUPPORTEDDATACLASSES VALUES (?, ?)')
        .run(pk, this.#dataclassKey(name));
    for (const name of type.syncable ?? [])
      this.#database
        .prepare('INSERT INTO Z_4SYNCABLEDATACLASSES VALUES (?, ?)')
        .run(pk, this.#dataclassKey(name));
  }

  account(account: {
    readonly pk: number;
    readonly identifier: string;
    readonly type: string;
    readonly parent?: number;
    readonly description?: string;
    readonly username?: string;
    // Core Data seconds since 2001-01-01.
    readonly date?: number;
    readonly enabled?: readonly string[];
    readonly provisioned?: readonly string[];
    readonly properties?: { readonly [key: string]: Archivable };
    readonly dataclassProperties?: { readonly [key: string]: Archivable };
  }): void {
    this.#database
      .prepare(
        `INSERT INTO ZACCOUNT (Z_PK, ZACTIVE, ZAUTHENTICATED,
           ZSUPPORTSAUTHENTICATION, ZVISIBLE, ZWARMINGUP, ZACCOUNTTYPE,
           ZPARENTACCOUNT, ZDATE, ZACCOUNTDESCRIPTION, ZAUTHENTICATIONTYPE,
           ZIDENTIFIER, ZMODIFICATIONID, ZOWNINGBUNDLEID, ZUSERNAME,
           ZDATACLASSPROPERTIES)
         VALUES (?, 1, 1, 1, 1, NULL, ?, ?, ?, ?, 'parent', ?, ?,
           'com.apple.systempreferences', ?, ?)`,
      )
      .run(
        account.pk,
        this.#typeKey(account.type),
        account.parent ?? null,
        account.date ?? null,
        account.description ?? null,
        account.identifier,
        `MOD-${account.pk}`,
        account.username ?? null,
        account.dataclassProperties === undefined
          ? null
          : this.#archive(account.dataclassProperties),
      );
    for (const [key, value] of Object.entries(account.properties ?? {}))
      this.#database
        .prepare(
          'INSERT INTO ZACCOUNTPROPERTY (ZOWNER, ZKEY, ZVALUE) VALUES (?, ?, ?)',
        )
        .run(account.pk, key, this.#archive(value));
    for (const name of account.enabled ?? [])
      this.#database
        .prepare('INSERT INTO Z_2ENABLEDDATACLASSES VALUES (?, ?)')
        .run(account.pk, this.#dataclassKey(name));
    for (const name of account.provisioned ?? [])
      this.#database
        .prepare('INSERT INTO Z_2PROVISIONEDDATACLASSES VALUES (?, ?)')
        .run(account.pk, this.#dataclassKey(name));
  }

  accessOptionKey(name: string, enumValue: number, types: readonly string[]) {
    const pk = Number(
      this.#database
        .prepare(
          'INSERT INTO ZACCESSOPTIONSKEY (ZNAME, ZENUMVALUE) VALUES (?, ?)',
        )
        .run(name, enumValue).lastInsertRowid,
    );
    for (const type of types)
      this.#database
        .prepare('INSERT INTO Z_1OWNINGACCOUNTTYPES VALUES (?, ?)')
        .run(pk, this.#typeKey(type));
  }

  authorization(
    type: string,
    bundleId: string,
    permissions: string,
    options: { readonly [key: string]: Archivable },
  ): void {
    this.#database
      .prepare(
        `INSERT INTO ZAUTHORIZATION (ZACCOUNTTYPE, ZBUNDLEID,
           ZGRANTEDPERMISSIONS, ZOPTIONS) VALUES (?, ?, ?, ?)`,
      )
      .run(this.#typeKey(type), bundleId, permissions, this.#archive(options));
  }

  credentialItem(account: string, service: string, expires: number): void {
    this.#database
      .prepare(
        `INSERT INTO ZCREDENTIALITEM (ZACCOUNTIDENTIFIER, ZSERVICENAME,
           ZEXPIRATIONDATE, ZPERSISTENT) VALUES (?, ?, ?, 1)`,
      )
      .run(account, service, expires);
  }

  [Symbol.dispose](): void {
    this.#database.close();
  }

  #typeKey(identifier: string): number {
    const found = this.#database
      .prepare('SELECT Z_PK FROM ZACCOUNTTYPE WHERE ZIDENTIFIER = ?')
      .get(identifier)?.Z_PK;
    assert.notStrictEqual(
      found,
      undefined,
      `${identifier} is not a fixture type`,
    );
    return Number(found);
  }

  #dataclassKey(name: string): number {
    const archived = this.#archive(name);
    for (const { Z_PK, ZNAME } of this.#database
      .prepare('SELECT Z_PK, ZNAME FROM ZDATACLASS')
      .all())
      if (Buffer.from(Object(ZNAME)).equals(archived)) return Number(Z_PK);
    assert.fail(`${name} is not a fixture data class`);
  }

  // Writes value as an NSKeyedArchiver XML plist and lets plutil turn it into
  // the binary archive the Accounts framework stores.
  #archive(value: Archivable): Buffer {
    const objects: string[] = ['<string>$null</string>'];
    const classes = new Map<string, number>();
    const uid = (index: number) =>
      `<dict><key>CF$UID</key><integer>${index}</integer></dict>`;
    const escape = (text: string) =>
      text.replaceAll('&', '&amp;').replaceAll('<', '&lt;');
    const classOf = (name: string) => {
      const known = classes.get(name);
      if (known !== undefined) return known;
      objects.push(
        `<dict><key>$classname</key><string>${name}</string><key>$classes</key><array><string>${name}</string><string>NSObject</string></array></dict>`,
      );
      classes.set(name, objects.length - 1);
      return objects.length - 1;
    };
    const add = (item: Archivable): number => {
      const index = objects.push('') - 1;
      if (typeof item === 'string')
        objects[index] = `<string>${escape(item)}</string>`;
      else if (typeof item === 'boolean')
        objects[index] = item ? '<true/>' : '<false/>';
      else if (typeof item === 'number')
        objects[index] = Number.isInteger(item)
          ? `<integer>${item}</integer>`
          : `<real>${item}</real>`;
      else if (Array.isArray(item)) {
        const members = item.map(add);
        objects[index] =
          `<dict><key>NS.objects</key><array>${members.map(uid).join('')}</array><key>$class</key>${uid(classOf('NSArray'))}</dict>`;
      } else {
        const entries = Object.entries(item);
        const keys = entries.map(([key]) => add(key));
        const values = entries.map(([, member]) => add(member));
        objects[index] =
          `<dict><key>NS.keys</key><array>${keys.map(uid).join('')}</array><key>NS.objects</key><array>${values.map(uid).join('')}</array><key>$class</key>${uid(classOf('NSDictionary'))}</dict>`;
      }
      return index;
    };
    const root = add(value);
    return execFileSync(
      '/usr/bin/plutil',
      ['-convert', 'binary1', '-o', '-', '-'],
      {
        input: `<?xml version="1.0" encoding="UTF-8"?>
<plist version="1.0"><dict><key>$archiver</key><string>NSKeyedArchiver</string>
<key>$version</key><integer>100000</integer>
<key>$top</key><dict><key>root</key>${uid(root)}</dict>
<key>$objects</key><array>${objects.join('')}</array></dict></plist>`,
      },
    );
  }
}

const mail = 'com.apple.Dataclass.Mail';
const calendars = 'com.apple.Dataclass.Calendars';
const contacts = 'com.apple.Dataclass.Contacts';
// Core Data seconds since 2001-01-01, and the instant they name.
const added = 800000000.5;
const addedAt = new Date((978307200 + added) * 1000).toISOString();

// An iCloud account with its IMAP and SMTP children, the identity service
// and iTunes Store accounts that keep authentication material, and the
// Accounts framework's catalog of types, data classes and access keys.
function accountsFixture(path: string): void {
  using store = new ScratchAccountsStore(path);
  store.dataclass(mail, 1);
  store.dataclass(calendars, 2);
  store.dataclass(contacts, 3);
  store.accountType({
    identifier: 'com.apple.account.AppleAccount',
    description: 'iCloud',
    supported: [mail, calendars, contacts],
    syncable: [mail, calendars],
  });
  store.accountType({
    identifier: 'com.apple.account.IMAP',
    description: 'IMAP',
    supported: [mail],
  });
  store.accountType({
    identifier: 'com.apple.account.SMTP',
    description: 'SMTP',
  });
  store.accountType({
    identifier: 'com.apple.account.IdentityServices',
    description: 'Identity Services',
  });
  store.accountType({
    identifier: 'com.apple.account.iTunesStore',
    description: 'iTunes Store',
  });
  store.accountType({
    identifier: 'com.apple.account.Facebook',
    description: 'Facebook',
  });
  store.account({
    pk: 1,
    identifier: 'ICLOUD',
    type: 'com.apple.account.AppleAccount',
    description: 'iCloud',
    username: 'ann@example.com',
    date: added,
    enabled: [mail, calendars],
    provisioned: [mail, calendars, contacts],
    properties: {
      ACPropertyFullName: 'Ann Example',
      appleIDAliases: ['ann@example.com'],
      nextLivenessNonce: 'NONCE',
    },
    dataclassProperties: {
      [mail]: { EmailAddress: 'ann@icloud.example', smtpPort: 587 },
    },
  });
  store.account({
    pk: 2,
    identifier: 'IMAP',
    type: 'com.apple.account.IMAP',
    parent: 1,
    properties: { PortNumber: 993, SSLIsDirect: true },
  });
  store.account({
    pk: 3,
    identifier: 'SMTP',
    type: 'com.apple.account.SMTP',
    parent: 1,
    properties: { IdentityEmailAddress: 'ann@icloud.example' },
  });
  store.account({
    pk: 4,
    identifier: 'IDS',
    type: 'com.apple.account.IdentityServices',
    properties: {
      'account-info': {
        SelfHandle: 'mailto:ann@example.com',
        AppleID: 'ann@example.com',
        AuthID: 'AUTH-ID',
      },
    },
  });
  store.account({
    pk: 5,
    identifier: 'ITUNES',
    type: 'com.apple.account.iTunesStore',
    properties: {
      storefrontID: '143441',
      lastAuthenticationServerResponse: {
        iv: 'IV',
        data: 'CIPHERTEXT',
        tag: 'TAG',
      },
      GKPlayerInternal: 'OPAQUE',
    },
  });
  store.accessOptionKey('ACFacebookAppIdKey', 1, [
    'com.apple.account.Facebook',
  ]);
  store.authorization('com.apple.account.Facebook', 'com.example.app', 'read', {
    ACFacebookAppIdKey: '123',
  });
  store.credentialItem('ICLOUD', 'com.apple.account.AppleAccount.token', added);
}

function rows(path: string, sql: string) {
  using db = open(path, { readOnly: true });
  return db
    .prepare(sql)
    .all()
    .map((row) => ({ ...row }));
}

async function pipeline(
  source: AppleAccountsSource,
  directory: string,
  signal: AbortSignal,
) {
  const destination = withWarehouse(
    new SQLiteDestination({
      path: join(directory, 'out.sqlite'),
    }),
  );
  const { streams } = await source.discover({ signal });
  const history = new SQLiteSyncHistory();
  return new Pipeline({
    clock: globalThis,
    history,
    connections: [
      new Connection({
        name: 'test',
        source,
        destination,
        steps: streams.map(
          (stream) =>
            new Copy(stream, destination.table(stream.name), {
              id: stream.name,
              syncMode: 'incremental',
              destinationSyncMode: 'append_dedup',
            }),
        ),
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
}

// Each kind of failure a run's copies reported, once.
function failureTypes(error: {
  readonly results: readonly {
    readonly failures: readonly { readonly failureType: string }[];
  }[];
}): string[] {
  return [
    ...new Set(
      error.results.flatMap(({ failures }) =>
        failures.map(({ failureType }) => failureType),
      ),
    ),
  ];
}

test('every Accounts stream loads the store, without authentication material, and a second run writes nothing', async (t) => {
  await using dir = await new TemporaryFiles().directory('elt-accounts-');
  const path = join(dir.path, 'Accounts4.sqlite');
  accountsFixture(path);
  const source = new AppleAccountsSource({ path });
  const run = await pipeline(source, dir.path, t.signal);
  const out = join(dir.path, 'out.sqlite');

  const first = await run.run();

  assert.equal(first.length, 8);
  assert.ok(first.every((result) => result.count > 0));
  assert.deepEqual(
    rows(
      out,
      `SELECT id, identifier, typeId, type, parentId, description, name,
              username, fullName, emailAddresses, active, authenticated,
              createdAt, owningBundleId, dataclassProperties
       FROM accounts WHERE id IN (1, 2) ORDER BY id`,
    ),
    [
      {
        id: 1,
        identifier: 'ICLOUD',
        typeId: 1,
        type: 'com.apple.account.AppleAccount',
        parentId: null,
        description: 'iCloud',
        name: 'iCloud',
        username: 'ann@example.com',
        fullName: 'Ann Example',
        emailAddresses: JSON.stringify([
          'ann@example.com',
          'ann@icloud.example',
        ]),
        active: 1,
        authenticated: 1,
        createdAt: addedAt,
        owningBundleId: 'com.apple.systempreferences',
        dataclassProperties: JSON.stringify({
          [mail]: { EmailAddress: 'ann@icloud.example', smtpPort: 587 },
        }),
      },
      {
        id: 2,
        identifier: 'IMAP',
        typeId: 2,
        type: 'com.apple.account.IMAP',
        parentId: 1,
        description: null,
        name: 'iCloud',
        username: null,
        fullName: 'Ann Example',
        emailAddresses: JSON.stringify([
          'ann@example.com',
          'ann@icloud.example',
        ]),
        active: 1,
        authenticated: 1,
        createdAt: null,
        owningBundleId: 'com.apple.systempreferences',
        dataclassProperties: '{}',
      },
    ],
  );
  assert.deepEqual(
    rows(
      out,
      'SELECT id, accountId, key, value FROM accountProperties ORDER BY id',
    ),
    [
      {
        id: 1,
        accountId: 1,
        key: 'ACPropertyFullName',
        value: '"Ann Example"',
      },
      {
        id: 2,
        accountId: 1,
        key: 'appleIDAliases',
        value: '["ann@example.com"]',
      },
      { id: 4, accountId: 2, key: 'PortNumber', value: '993' },
      { id: 5, accountId: 2, key: 'SSLIsDirect', value: 'true' },
      {
        id: 6,
        accountId: 3,
        key: 'IdentityEmailAddress',
        value: '"ann@icloud.example"',
      },
      {
        id: 7,
        accountId: 4,
        key: 'account-info',
        value: JSON.stringify({
          SelfHandle: 'mailto:ann@example.com',
          AppleID: 'ann@example.com',
        }),
      },
      { id: 8, accountId: 5, key: 'storefrontID', value: '"143441"' },
    ],
  );
  assert.deepEqual(
    rows(
      out,
      'SELECT accountId, dataclassId, dataclass, enabled, provisioned FROM accountDataclasses ORDER BY accountId, dataclassId',
    ),
    [
      {
        accountId: 1,
        dataclassId: 1,
        dataclass: mail,
        enabled: 1,
        provisioned: 1,
      },
      {
        accountId: 1,
        dataclassId: 2,
        dataclass: calendars,
        enabled: 1,
        provisioned: 1,
      },
      {
        accountId: 1,
        dataclassId: 3,
        dataclass: contacts,
        enabled: 0,
        provisioned: 1,
      },
    ],
  );
  assert.deepEqual(
    rows(
      out,
      `SELECT id, identifier, description, supportedDataclassIds,
              syncableDataclassIds
       FROM accountTypes WHERE identifier = 'com.apple.account.AppleAccount'`,
    ),
    [
      {
        id: 1,
        identifier: 'com.apple.account.AppleAccount',
        description: 'iCloud',
        supportedDataclassIds: '[1,2,3]',
        syncableDataclassIds: '[1,2]',
      },
    ],
  );
  assert.equal(rows(out, 'SELECT * FROM accountTypes').length, 6);
  assert.deepEqual(
    rows(out, 'SELECT id, name, enumValue FROM dataclasses ORDER BY id'),
    [
      { id: 1, name: mail, enumValue: 1 },
      { id: 2, name: calendars, enumValue: 2 },
      { id: 3, name: contacts, enumValue: 3 },
    ],
  );
  assert.deepEqual(
    rows(
      out,
      'SELECT id, name, enumValue, accountTypeIds FROM accessOptionKeys',
    ),
    [
      {
        id: 1,
        name: 'ACFacebookAppIdKey',
        enumValue: 1,
        accountTypeIds: '[6]',
      },
    ],
  );
  assert.deepEqual(
    rows(
      out,
      'SELECT id, accountTypeId, accountType, bundleId, grantedPermissions, options FROM authorizations',
    ),
    [
      {
        id: 1,
        accountTypeId: 6,
        accountType: 'com.apple.account.Facebook',
        bundleId: 'com.example.app',
        grantedPermissions: 'read',
        options: JSON.stringify({ ACFacebookAppIdKey: '123' }),
      },
    ],
  );
  assert.deepEqual(
    rows(
      out,
      'SELECT id, accountIdentifier, serviceName, expiresAt, persistent FROM credentialItems',
    ),
    [
      {
        id: 1,
        accountIdentifier: 'ICLOUD',
        serviceName: 'com.apple.account.AppleAccount.token',
        expiresAt: addedAt,
        persistent: 1,
      },
    ],
  );

  const second = await run.run();

  assert.ok(second.every((result) => result.count === 0));
});

test('two data classes with one name both load, each with its own id and its own links', async (t) => {
  await using dir = await new TemporaryFiles().directory('elt-accounts-');
  const path = join(dir.path, 'Accounts4.sqlite');
  {
    using store = new ScratchAccountsStore(path);
    store.dataclass(mail, 1);
    store.dataclass(mail, 4);
    store.accountType({
      identifier: 'com.apple.account.IMAP',
      description: 'IMAP',
      supported: [mail],
    });
    store.account({
      pk: 1,
      identifier: 'IMAP',
      type: 'com.apple.account.IMAP',
      enabled: [mail],
    });
  }
  {
    // ZDATACLASS.ZNAME is a BLOB with no constraint: the second row links
    // the account and the type to the second data class.
    using store = open(path, { journal: new RollbackJournal() });
    store.exec(`
      INSERT INTO Z_2PROVISIONEDDATACLASSES VALUES (1, 2);
      INSERT INTO Z_4SUPPORTEDDATACLASSES VALUES (1, 2);
    `);
  }
  const out = join(dir.path, 'out.sqlite');

  await (
    await pipeline(new AppleAccountsSource({ path }), dir.path, t.signal)
  ).run();

  assert.deepEqual(
    rows(out, 'SELECT id, name, enumValue FROM dataclasses ORDER BY id'),
    [
      { id: 1, name: mail, enumValue: 1 },
      { id: 2, name: mail, enumValue: 4 },
    ],
  );
  assert.deepEqual(
    rows(
      out,
      'SELECT accountId, dataclassId, dataclass, enabled, provisioned FROM accountDataclasses ORDER BY dataclassId',
    ),
    [
      {
        accountId: 1,
        dataclassId: 1,
        dataclass: mail,
        enabled: 1,
        provisioned: 0,
      },
      {
        accountId: 1,
        dataclassId: 2,
        dataclass: mail,
        enabled: 0,
        provisioned: 1,
      },
    ],
  );
  assert.deepEqual(
    rows(out, 'SELECT id, supportedDataclassIds FROM accountTypes'),
    [{ id: 1, supportedDataclassIds: '[1,2]' }],
  );
});

test('two accounts with one identifier both load, each with its own id, properties and data classes', async (t) => {
  await using dir = await new TemporaryFiles().directory('elt-accounts-');
  const path = join(dir.path, 'Accounts4.sqlite');
  {
    // ZACCOUNT.ZIDENTIFIER has no UNIQUE constraint.
    using store = new ScratchAccountsStore(path);
    store.dataclass(mail, 1);
    store.accountType({
      identifier: 'com.apple.account.IMAP',
      description: 'IMAP',
    });
    for (const [pk, description, port] of [
      [1, 'Work', 993],
      [2, 'Home', 143],
    ] as const)
      store.account({
        pk,
        identifier: 'IMAP',
        type: 'com.apple.account.IMAP',
        description,
        enabled: [mail],
        properties: { PortNumber: port },
      });
  }
  const out = join(dir.path, 'out.sqlite');

  await (
    await pipeline(new AppleAccountsSource({ path }), dir.path, t.signal)
  ).run();

  assert.deepEqual(
    rows(out, 'SELECT id, identifier, typeId, name FROM accounts ORDER BY id'),
    [
      { id: 1, identifier: 'IMAP', typeId: 1, name: 'Work' },
      { id: 2, identifier: 'IMAP', typeId: 1, name: 'Home' },
    ],
  );
  assert.deepEqual(
    rows(
      out,
      'SELECT id, accountId, key, value FROM accountProperties ORDER BY id',
    ),
    [
      { id: 1, accountId: 1, key: 'PortNumber', value: '993' },
      { id: 2, accountId: 2, key: 'PortNumber', value: '143' },
    ],
  );
  assert.deepEqual(
    rows(
      out,
      'SELECT accountId, dataclassId FROM accountDataclasses ORDER BY accountId',
    ),
    [
      { accountId: 1, dataclassId: 1 },
      { accountId: 2, dataclassId: 1 },
    ],
  );
});

test('an account changed in the store updates its rows, and a removed one deletes them', async (t) => {
  await using dir = await new TemporaryFiles().directory('elt-accounts-');
  const path = join(dir.path, 'Accounts4.sqlite');
  accountsFixture(path);
  const run = await pipeline(
    new AppleAccountsSource({ path }),
    dir.path,
    t.signal,
  );
  const out = join(dir.path, 'out.sqlite');
  await run.run();
  {
    using store = open(path, { journal: new RollbackJournal() });
    store.exec(`
      UPDATE ZACCOUNT SET ZACCOUNTDESCRIPTION = 'Personal' WHERE ZIDENTIFIER = 'ICLOUD';
      DELETE FROM ZACCOUNTPROPERTY WHERE ZOWNER = 3;
      DELETE FROM ZACCOUNT WHERE ZIDENTIFIER = 'SMTP';
    `);
  }

  await run.run();

  assert.deepEqual(
    rows(out, 'SELECT id, identifier, name FROM accounts ORDER BY id'),
    [
      { id: 1, identifier: 'ICLOUD', name: 'Personal' },
      { id: 2, identifier: 'IMAP', name: 'Personal' },
      { id: 4, identifier: 'IDS', name: null },
      { id: 5, identifier: 'ITUNES', name: null },
    ],
  );
  assert.deepEqual(
    rows(out, 'SELECT key FROM accountProperties WHERE accountId = 3'),
    [],
  );
});

test(
  'an unreadable Accounts store fails every stream, naming Full Disk Access',
  {
    // chmod denies nothing on Windows, and nothing to root.
    skip: process.platform === 'win32' || process.getuid?.() === 0,
  },
  async (t) => {
    await using dir = await new TemporaryFiles().directory('elt-accounts-');
    const path = join(dir.path, 'Accounts4.sqlite');
    accountsFixture(path);
    const source = new AppleAccountsSource({ path });
    // chmod stands in for macOS withholding Full Disk Access: SQLite reports
    // CANTOPEN (14) for chmod and for a privacy denial alike.
    await chmod(path, 0o000);

    try {
      await assert.rejects(
        (await pipeline(source, dir.path, t.signal)).run(),
        (error) => {
          assert.ok(error instanceof PipelineError);
          assert.ok(error.errors.length > 0);
          assert.deepEqual(
            error.errors.filter(
              (cause: unknown) =>
                !(cause instanceof StoreUnavailableError) ||
                !/Full Disk Access/.test(cause.message),
            ),
            [],
          );
          assert.deepEqual(failureTypes(error), ['config']);
          return true;
        },
      );
    } finally {
      await chmod(path, 0o644);
    }
  },
);

test('an Accounts store that is not there fails every stream, saying so and not naming Full Disk Access', async (t) => {
  await using dir = await new TemporaryFiles().directory('elt-accounts-');
  const path = join(dir.path, 'missing', 'Accounts4.sqlite');
  const source = new AppleAccountsSource({ path });

  await assert.rejects(
    (await pipeline(source, dir.path, t.signal)).run(),
    (error) => {
      assert.ok(error instanceof PipelineError);
      assert.ok(error.errors.length > 0);
      assert.deepEqual(
        error.errors.filter(
          (cause: unknown) =>
            !(cause instanceof StoreUnavailableError) ||
            !cause.message.endsWith(`${path} is not there.`) ||
            cause.message.includes('Full Disk Access'),
        ),
        [],
      );
      assert.deepEqual(failureTypes(error), ['config']);
      return true;
    },
  );
});

test('a table in a layout this reader does not know fails only the stream that reads it, by name, and the others load', async (t) => {
  await using dir = await new TemporaryFiles().directory('elt-accounts-');
  const path = join(dir.path, 'Accounts4.sqlite');
  accountsFixture(path);
  {
    using store = open(path, { journal: new RollbackJournal() });
    store.exec('ALTER TABLE ZAUTHORIZATION DROP COLUMN ZOPTIONS');
  }
  const out = join(dir.path, 'out.sqlite');

  await assert.rejects(
    (
      await pipeline(new AppleAccountsSource({ path }), dir.path, t.signal)
    ).run(),
    (error) => {
      assert.ok(error instanceof PipelineError);
      assert.equal(error.errors.length, 1);
      const cause: unknown = error.errors[0];
      assert.ok(Error.isError(cause));
      assert.equal(cause.name, 'MissingColumnsError');
      assert.match(cause.message, /ZAUTHORIZATION\.ZOPTIONS/);
      return true;
    },
  );

  const others = [
    'accounts',
    'accountProperties',
    'accountDataclasses',
    'accountTypes',
    'dataclasses',
    'accessOptionKeys',
    'credentialItems',
  ];
  assert.deepEqual(
    others.filter(
      (stream) =>
        Number(rows(out, `SELECT count(*) AS n FROM ${stream}`)[0]?.n) > 0,
    ),
    others,
  );
});

test('watching the Accounts store reports each commit to it', async (t) => {
  await using dir = await new TemporaryFiles().directory('elt-accounts-');
  const path = join(dir.path, 'Accounts4.sqlite');
  accountsFixture(path);
  const source = new AppleAccountsSource({ path });
  const destination = withWarehouse(
    new SQLiteDestination({
      path: join(dir.path, 'out.sqlite'),
    }),
  );
  const abort = new AbortController();
  const watch = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name: 'test',
        source,
        destination,
        steps: [source.accounts, source.accountProperties].map(
          (stream) => new Copy(stream, destination.table(stream.name)),
        ),
      }),
    ],
    admission: new SemaphoreSlim(1),
  }).watch({
    signal: AbortSignal.any([abort.signal, t.signal]),
  });
  const woken = async () => {
    const pass = await watch.next();
    assert.ok(!pass.done, 'the watch ended before its pass');
    assert.equal(pass.value.kind, 'pass');
    return pass.value.outcomes.map(({ copy }) => copy.from.name);
  };
  assert.deepEqual(await woken(), ['accounts', 'accountProperties']);

  {
    using store = open(path, { journal: new RollbackJournal() });
    store.exec(
      "UPDATE ZACCOUNT SET ZACCOUNTDESCRIPTION = 'Personal' WHERE ZIDENTIFIER = 'ICLOUD'",
    );
  }

  assert.deepEqual(await woken(), ['accounts', 'accountProperties']);
  abort.abort();
  assert.equal((await watch.next()).done, true);
});

test('this Mac’s Accounts store loads every stream, one row per stored record, without authentication material', async (t) => {
  if (process.platform !== 'darwin') {
    t.skip('Accounts requires macOS');
    return;
  }
  await using dir = await new TemporaryFiles().directory('elt-accounts-live-');
  const source = new AppleAccountsSource({
    path: accountsStorePath(homedir()),
  });
  const out = join(dir.path, 'out.sqlite');

  try {
    await (await pipeline(source, dir.path, t.signal)).run();
  } catch (error) {
    if (
      error instanceof PipelineError &&
      error.errors.every((cause) => cause instanceof StoreUnavailableError)
    ) {
      t.skip('no access to the Accounts store');
      return;
    }
    throw error;
  }

  // Counted, never printed: these are the user's own accounts.
  const stored = (sql: string) =>
    Number(rows(accountsStorePath(homedir()), sql)[0]?.n);
  const loaded = (table: string) =>
    Number(rows(out, `SELECT count(*) AS n FROM ${table}`)[0]?.n);
  assert.equal(
    loaded('accounts'),
    stored('SELECT count(*) AS n FROM ZACCOUNT'),
  );
  assert.equal(
    loaded('accountTypes'),
    stored('SELECT count(*) AS n FROM ZACCOUNTTYPE'),
  );
  assert.equal(
    loaded('dataclasses'),
    stored('SELECT count(*) AS n FROM ZDATACLASS'),
  );
  assert.equal(
    loaded('accessOptionKeys'),
    stored('SELECT count(*) AS n FROM ZACCESSOPTIONSKEY'),
  );
  assert.equal(
    loaded('authorizations'),
    stored('SELECT count(*) AS n FROM ZAUTHORIZATION'),
  );
  assert.equal(
    loaded('credentialItems'),
    stored('SELECT count(*) AS n FROM ZCREDENTIALITEM'),
  );
  assert.equal(
    loaded('accountProperties'),
    stored(
      "SELECT count(*) AS n FROM ZACCOUNTPROPERTY WHERE ZKEY NOT IN ('lastAuthenticationServerResponse', 'nextLivenessNonce', 'GKPlayerInternal')",
    ),
  );
  // The join tables' names are this macOS version's (Z_2…).
  assert.equal(
    loaded('accountDataclasses'),
    stored(
      'SELECT count(*) AS n FROM (SELECT Z_2ENABLEDACCOUNTS, Z_7ENABLEDDATACLASSES FROM Z_2ENABLEDDATACLASSES UNION SELECT Z_2PROVISIONEDACCOUNTS, Z_7PROVISIONEDDATACLASSES FROM Z_2PROVISIONEDDATACLASSES)',
    ),
  );
  assert.equal(
    rows(
      out,
      "SELECT count(*) AS n FROM accountProperties WHERE key IN ('lastAuthenticationServerResponse', 'nextLivenessNonce', 'GKPlayerInternal') OR value LIKE '%\"AuthID\"%'",
    )[0]?.n,
    0,
  );
});

test('an Accounts watch keeps every stream current while the Accounts store holds still', async (t) => {
  await using dir = await new TemporaryFiles().directory(
    'elt-accounts-current-',
  );
  const store = join(dir.path, 'Accounts4.sqlite');
  accountsFixture(store);
  const source = new AppleAccountsSource({ path: store });
  const data = join(dir.path, 'out.sqlite');
  const destination = withWarehouse(new SQLiteDestination({ path: data }));
  const history = new SQLiteSyncHistory();
  const { streams } = await source.discover({ signal: t.signal });
  const clock = createClock();
  const controller = new AbortController();
  const watching = new Pipeline({
    clock,
    history,
    connections: [
      new Connection({
        name: 'test',
        source,
        destination,
        steps: streams.map(
          (stream) => new Copy(stream, destination.table(stream.name)),
        ),
      }),
    ],
    admission: new SemaphoreSlim(1),
  }).watch({
    // A check that never comes ends the watch, so the assertion fails.
    signal: AbortSignal.any([controller.signal, t.signal]),
  });
  try {
    await watching.next();
    using out = open(data, { readOnly: true });
    const status = out.prepare(
      'SELECT stream, status, last_successful_sync_at, current_as_of FROM stream_status',
    );
    const [pass] = out
      .prepare('SELECT started_at, completed_at FROM sync_attempts')
      .all();
    // A pass that a check starts would come here.
    const after = watching.next();
    // Nothing changes, so only the watch's next check can move current_as_of.
    // The check is due once the watch waits for its next poll.
    await waitFor(() => assert.ok(clock.countTimers() > 0), {
      signal: t.signal,
      interval: 1,
    });
    await clock.tickAsync(1000);
    await waitFor(
      () => {
        const rows = status.all();
        assert.ok(
          !rows.some(
            ({ current_as_of }) =>
              String(current_as_of) <= String(pass?.started_at),
          ),
          `not current: ${JSON.stringify(rows)}`,
        );
      },
      { signal: t.signal, interval: 100 },
    );

    assert.equal(
      out.prepare('SELECT count(*) AS n FROM sync_attempts').get()?.n,
      1,
    );
    assert.deepEqual(
      status
        .all()
        .filter(
          (row) =>
            row.status !== 'succeeded' ||
            row.last_successful_sync_at !== pass?.completed_at,
        ),
      [],
    );
    controller.abort();
    assert.deepEqual(await after, { done: true, value: undefined });
  } finally {
    controller.abort();
    await watching.return(undefined);
  }
});

test('an Accounts pass over a large store holds one authorization at a time, so it loads in a small heap', async () => {
  await using dir = await new TemporaryFiles().directory('elt-accounts-');
  const path = join(dir.path, 'Accounts4.sqlite');
  accountsFixture(path);
  {
    // Every other authorization copies the fixture's options archive under
    // its own app, so the store is large without an archive written for each.
    // A real Mac holds a few at most; the count stands for any table that
    // grows past memory.
    using store = open(path, { journal: new RollbackJournal() });
    store.exec(`
      WITH RECURSIVE n(i) AS (SELECT 2 UNION ALL SELECT i + 1 FROM n WHERE i < 60000)
      INSERT INTO ZAUTHORIZATION (ZACCOUNTTYPE, ZBUNDLEID, ZGRANTEDPERMISSIONS, ZOPTIONS)
        SELECT authorization.ZACCOUNTTYPE, 'com.example.app-' || i,
               'read ' || hex(randomblob(600)), authorization.ZOPTIONS
        FROM n, ZAUTHORIZATION AS authorization;
    `);
  }
  // The import as a host runs it, in a process whose heap is far smaller
  // than the store: a pass that holds every authorization, or every record
  // it keeps, at once runs out of it. Each authorization carries a 1.2 KB
  // permission string so the whole set is heavy. Measured old-generation
  // needs: one authorization at a time, about 30 MB; validating the whole
  // set at once in AppleAccountsStream.read, about 108 MB; the SDK reading
  // every authorization into memory before the pass, about 128 MB. The
  // 70 MB cap sits well clear of both sides. The process loads the built
  // source from this package's folder, where its dependencies resolve.
  const pass = `
    const { SemaphoreSlim } = await import('@zukhruf/async');
    const { Connection, Copy, Pipeline } = await import('@eltjs/elt');
    const { SQLiteDestination, SQLiteSyncHistory, warehouse } = await import('@eltjs/elt-sqlite');
    const { open } = await import('@zukhruf/sqlite-open');
    const { AppleAccountsSource } = await import(process.env.SOURCE);
    const source = new AppleAccountsSource({ path: process.env.STORE });
    const destination = new SQLiteDestination({ path: process.env.OUT + '/out.sqlite' });
    { using database = open(destination.path); warehouse.apply(database, { rows: 'keep' }); }
    const { streams } = await source.discover({ signal: AbortSignal.timeout(60_000) });
    const history = new SQLiteSyncHistory();
    await new Pipeline({ admission: new SemaphoreSlim(1), clock: globalThis,
      history,
      connections: [
        new Connection({
          name: 'accounts',
          source,
          destination,
          steps: streams.map((stream) => new Copy(stream, destination.table(stream.name), {
            id: stream.name,
            syncMode: 'incremental',
            destinationSyncMode: 'append_dedup',
          })),
        }),
      ],
    }).run();
  `;

  const run = spawnSync(
    process.execPath,
    ['--max-old-space-size=70', '--input-type=module', '-e', pass],
    {
      // The package's own folder, where its dependencies resolve.
      cwd: join(import.meta.dirname, '..'),
      env: {
        ...process.env,
        SOURCE: pathToFileURL(
          join(import.meta.dirname, 'apple-accounts-source.ts'),
        ).href,
        STORE: path,
        OUT: dir.path,
      },
      encoding: 'utf8',
      timeout: 120_000,
    },
  );

  // V8 names a heap limit it reached in the first lines it writes.
  assert.equal(
    run.status,
    0,
    `${run.signal ?? ''} ${run.error?.message ?? ''}\n${run.stderr.slice(0, 1000)}`,
  );
  assert.deepEqual(
    rows(
      join(dir.path, 'out.sqlite'),
      'SELECT count(*) AS n FROM authorizations',
    ),
    [{ n: 60_000 }],
  );
});

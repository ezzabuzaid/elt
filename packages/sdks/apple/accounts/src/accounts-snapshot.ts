import {
  MissingColumnsError,
  type Snapshot,
  type SnapshotColumns,
} from '@zukhruf/sqlite-snapshot';

import { referenceDateSeconds } from '@eltjs/codec-apple-reference-date';
import {
  type PlistValue,
  decodeArchive,
  isDictionary,
} from '@eltjs/codec-plist';

import { Account, type AccountDataclass } from './account.ts';
import { appDatabase } from './app-database.ts';
import { AccountsSchemaError } from './errors.ts';

// A kind of account, such as com.apple.account.IMAP, and the data classes it
// can offer, each by its Z_PK.
export type AccountType = {
  readonly id: number;
  readonly identifier: string;
  readonly description: string | null;
  readonly credentialType: string | null;
  readonly credentialProtectionPolicy: string | null;
  readonly owningBundleId: string | null;
  readonly obsolete: boolean | null;
  readonly supportsAuthentication: boolean | null;
  readonly supportsMultipleAccounts: boolean | null;
  readonly visibility: number | null;
  readonly supportedDataclassIds: readonly number[];
  readonly syncableDataclassIds: readonly number[];
};

// A kind of data an account syncs, such as com.apple.Dataclass.Mail, and the
// Accounts framework's number for it. The store does not keep the name
// unique.
export type Dataclass = {
  readonly id: number;
  readonly name: string;
  readonly enumValue: number | null;
};

// An option key an app passes to request access to a kind of account, such
// as ACFacebookAppIdKey, and the account types it applies to, each by its
// Z_PK.
export type AccessOptionKey = {
  readonly id: number;
  readonly name: string;
  readonly enumValue: number | null;
  readonly accountTypeIds: readonly number[];
};

// One keyed value of an account, decoded from its keyed archive, without
// authentication material.
export type AccountProperty = {
  readonly id: number;
  readonly accountId: number;
  readonly key: string;
  readonly value: PlistValue;
};

// An app's granted access to one kind of account.
export type Authorization = {
  readonly id: number;
  readonly accountTypeId: number;
  readonly accountType: string;
  readonly bundleId: string;
  readonly grantedPermissions: string | null;
  readonly options: PlistValue;
};

// When a stored credential for an account and service expires. The
// credential itself lives in the keychain, not here. The account is named by
// its identifier, as stored, not by a link to its row.
export type CredentialItem = {
  readonly id: number;
  readonly accountIdentifier: string;
  readonly serviceName: string;
  readonly expiresAt: Date | null;
  readonly persistent: boolean | null;
};

const accountColumns = {
  ZACCOUNT: [
    'Z_PK',
    'ZIDENTIFIER',
    'ZACCOUNTTYPE',
    'ZPARENTACCOUNT',
    'ZACCOUNTDESCRIPTION',
    'ZUSERNAME',
    'ZACTIVE',
    'ZAUTHENTICATED',
    'ZSUPPORTSAUTHENTICATION',
    'ZVISIBLE',
    'ZWARMINGUP',
    'ZDATE',
    'ZLASTCREDENTIALRENEWALREJECTIONDATE',
    'ZAUTHENTICATIONTYPE',
    'ZCREDENTIALTYPE',
    'ZMODIFICATIONID',
    'ZOWNINGBUNDLEID',
    'ZDATACLASSPROPERTIES',
  ],
  ZACCOUNTTYPE: ['Z_PK', 'ZIDENTIFIER'],
  ZACCOUNTPROPERTY: ['ZOWNER', 'ZKEY', 'ZVALUE'],
  ZDATACLASS: ['Z_PK', 'ZNAME'],
} satisfies SnapshotColumns;
const accountTypeColumns = {
  ZACCOUNTTYPE: [
    'Z_PK',
    'ZIDENTIFIER',
    'ZACCOUNTTYPEDESCRIPTION',
    'ZCREDENTIALTYPE',
    'ZCREDENTIALPROTECTIONPOLICY',
    'ZOWNINGBUNDLEID',
    'ZOBSOLETE',
    'ZSUPPORTSAUTHENTICATION',
    'ZSUPPORTSMULTIPLEACCOUNTS',
    'ZVISIBILITY',
  ],
} satisfies SnapshotColumns;
const accountPropertyColumns = {
  ZACCOUNTPROPERTY: ['Z_PK', 'ZOWNER', 'ZKEY', 'ZVALUE'],
} satisfies SnapshotColumns;
const dataclassColumns = {
  ZDATACLASS: ['Z_PK', 'ZNAME', 'ZENUMVALUE'],
} satisfies SnapshotColumns;
const accessOptionKeyColumns = {
  ZACCESSOPTIONSKEY: ['Z_PK', 'ZNAME', 'ZENUMVALUE'],
} satisfies SnapshotColumns;
const authorizationColumns = {
  ZAUTHORIZATION: [
    'Z_PK',
    'ZACCOUNTTYPE',
    'ZBUNDLEID',
    'ZGRANTEDPERMISSIONS',
    'ZOPTIONS',
  ],
  ZACCOUNTTYPE: ['Z_PK', 'ZIDENTIFIER'],
} satisfies SnapshotColumns;
const credentialItemColumns = {
  ZCREDENTIALITEM: [
    'Z_PK',
    'ZACCOUNTIDENTIFIER',
    'ZSERVICENAME',
    'ZEXPIRATIONDATE',
    'ZPERSISTENT',
  ],
} satisfies SnapshotColumns;

// Core Data dates are seconds since 2001-01-01. SQLite converts them, so the
// millisecond rounds as SQLite rounds it.
const instant = (column: string) =>
  `strftime('%Y-%m-%dT%H:%M:%fZ', ${column} + ${referenceDateSeconds}, 'unixepoch')`;

// Properties that hold authentication material rather than settings: the
// iTunes Store's encrypted last sign-in response, the Apple ID's next
// liveness nonce and Game Center's opaque player record, whole, and the
// identity service's AuthID inside account-info.
const authenticationProperties = new Set([
  'lastAuthenticationServerResponse',
  'nextLivenessNonce',
  'GKPlayerInternal',
]);
const authenticationKeys: Readonly<Record<string, readonly string[]>> = {
  'account-info': ['AuthID'],
};

// The store as of one moment: everything read through it agrees. Each kind of
// record is read on request and checks only the tables it reads. Hold it only
// while reading: an open read stops accountsd checkpointing its WAL. Records
// are read as the caller iterates them, so no read holds a whole table;
// accounts are the exception, read whole because each links to its parent.
export class AccountsSnapshot implements Disposable {
  readonly #database: Snapshot;

  constructor(path: string) {
    this.#database = appDatabase.snapshot(path);
  }

  accounts(): Account[] {
    this.#require(accountColumns);
    const names = this.#dataclassNames();
    const enabled = this.#links('ENABLEDDATACLASSES', 'ENABLEDACCOUNTS');
    const provisioned = this.#links(
      'PROVISIONEDDATACLASSES',
      'PROVISIONEDACCOUNTS',
    );
    const properties = this.#accountProperties();
    const rows = this.#database
      .all(
        `SELECT account.Z_PK AS pk, account.ZIDENTIFIER AS identifier,
                account.ZACCOUNTTYPE AS typeId, type.ZIDENTIFIER AS type,
                account.ZPARENTACCOUNT AS parent,
                account.ZACCOUNTDESCRIPTION AS description,
                account.ZUSERNAME AS username, account.ZACTIVE AS active,
                account.ZAUTHENTICATED AS authenticated,
                account.ZSUPPORTSAUTHENTICATION AS supportsAuthentication,
                account.ZVISIBLE AS visible, account.ZWARMINGUP AS warmingUp,
                ${instant('account.ZDATE')} AS createdAt,
                ${instant('account.ZLASTCREDENTIALRENEWALREJECTIONDATE')}
                  AS lastCredentialRenewalRejectedAt,
                account.ZAUTHENTICATIONTYPE AS authenticationType,
                account.ZCREDENTIALTYPE AS credentialType,
                account.ZMODIFICATIONID AS modificationId,
                account.ZOWNINGBUNDLEID AS owningBundleId,
                account.ZDATACLASSPROPERTIES AS dataclassProperties
         FROM ZACCOUNT AS account
         JOIN ZACCOUNTTYPE AS type ON type.Z_PK = account.ZACCOUNTTYPE
         ORDER BY account.Z_PK`,
      )
      .map((row) => ({
        pk: Number(row.pk),
        identifier: required(row.identifier, 'An account has no identifier'),
        typeId: Number(row.typeId),
        type: required(row.type, 'An account has no type'),
        parent: row.parent === null ? null : Number(row.parent),
        row,
      }));
    const byKey = new Map(rows.map((row) => [row.pk, row]));
    const accounts = new Map<number, Account>();
    // A parent can sort after its child, so each account is built after its
    // parent, once.
    const account = (entry: (typeof rows)[number]): Account => {
      const built = accounts.get(entry.pk);
      if (built !== undefined) return built;
      const { row } = entry;
      const parent =
        entry.parent === null ? undefined : byKey.get(entry.parent);
      const dataclassProperties = decoded(row.dataclassProperties);
      const created = new Account({
        id: entry.pk,
        identifier: entry.identifier,
        typeId: entry.typeId,
        type: entry.type,
        parent: parent === undefined ? null : account(parent),
        description: string(row.description),
        username: string(row.username),
        active: row.active === 1,
        authenticated: flag(row.authenticated),
        supportsAuthentication: flag(row.supportsAuthentication),
        visible: flag(row.visible),
        warmingUp: flag(row.warmingUp),
        createdAt: date(row.createdAt),
        lastCredentialRenewalRejectedAt: date(
          row.lastCredentialRenewalRejectedAt,
        ),
        authenticationType: string(row.authenticationType),
        credentialType: string(row.credentialType),
        modificationId: string(row.modificationId),
        owningBundleId: string(row.owningBundleId),
        dataclasses: accountDataclasses(
          enabled.get(entry.pk) ?? [],
          provisioned.get(entry.pk) ?? [],
          names,
        ),
        properties: properties.get(entry.pk) ?? {},
        dataclassProperties: isDictionary(dataclassProperties)
          ? dataclassProperties
          : {},
      });
      accounts.set(entry.pk, created);
      return created;
    };
    return rows.map(account);
  }

  accountTypes(): IteratorObject<AccountType, undefined> {
    this.#require(accountTypeColumns);
    const supported = this.#links('SUPPORTEDDATACLASSES', 'SUPPORTEDTYPES');
    const syncable = this.#links('SYNCABLEDATACLASSES', 'SYNCABLETYPES');
    return this.#database
      .iterate(
        `SELECT Z_PK AS pk, ZIDENTIFIER AS identifier,
                ZACCOUNTTYPEDESCRIPTION AS description,
                ZCREDENTIALTYPE AS credentialType,
                ZCREDENTIALPROTECTIONPOLICY AS credentialProtectionPolicy,
                ZOWNINGBUNDLEID AS owningBundleId, ZOBSOLETE AS obsolete,
                ZSUPPORTSAUTHENTICATION AS supportsAuthentication,
                ZSUPPORTSMULTIPLEACCOUNTS AS supportsMultipleAccounts,
                ZVISIBILITY AS visibility
         FROM ZACCOUNTTYPE ORDER BY Z_PK`,
      )
      .map((row) => ({
        id: Number(row.pk),
        identifier: required(
          row.identifier,
          'An account type has no identifier',
        ),
        description: string(row.description),
        credentialType: string(row.credentialType),
        credentialProtectionPolicy: string(row.credentialProtectionPolicy),
        owningBundleId: string(row.owningBundleId),
        obsolete: flag(row.obsolete),
        supportsAuthentication: flag(row.supportsAuthentication),
        supportsMultipleAccounts: flag(row.supportsMultipleAccounts),
        visibility: integer(row.visibility),
        supportedDataclassIds: supported.get(Number(row.pk)) ?? [],
        syncableDataclassIds: syncable.get(Number(row.pk)) ?? [],
      }));
  }

  dataclasses(): IteratorObject<Dataclass, undefined> {
    this.#require(dataclassColumns);
    return this.#database
      .iterate(
        'SELECT Z_PK AS pk, ZNAME AS name, ZENUMVALUE AS enumValue FROM ZDATACLASS ORDER BY Z_PK',
      )
      .map((row) => ({
        id: Number(row.pk),
        name: required(decoded(row.name), 'A data class has no name'),
        enumValue: integer(row.enumValue),
      }));
  }

  accessOptionKeys(): IteratorObject<AccessOptionKey, undefined> {
    this.#require(accessOptionKeyColumns);
    const owners = this.#links('OWNINGACCOUNTTYPES', 'ACCESSKEYS');
    return this.#database
      .iterate(
        'SELECT Z_PK AS pk, ZNAME AS name, ZENUMVALUE AS enumValue FROM ZACCESSOPTIONSKEY ORDER BY Z_PK',
      )
      .map((row) => ({
        id: Number(row.pk),
        name: required(row.name, 'An access option key has no name'),
        enumValue: integer(row.enumValue),
        accountTypeIds: owners.get(Number(row.pk)) ?? [],
      }));
  }

  // One property row at a time; authentication material is left out.
  accountProperties(): IteratorObject<AccountProperty, undefined> {
    this.#require(accountPropertyColumns);
    return this.#database
      .iterate(
        'SELECT Z_PK AS pk, ZOWNER AS owner, ZKEY AS key, ZVALUE AS value FROM ZACCOUNTPROPERTY ORDER BY Z_PK',
      )
      .flatMap((row) => {
        const key = required(row.key, 'An account property has no key');
        if (authenticationProperties.has(key)) return [];
        return [
          {
            id: Number(row.pk),
            accountId: Number(row.owner),
            key,
            value: withoutAuthenticationKeys(key, decoded(row.value)),
          },
        ];
      });
  }

  authorizations(): IteratorObject<Authorization, undefined> {
    this.#require(authorizationColumns);
    return this.#database
      .iterate(
        `SELECT authorization.Z_PK AS pk,
                authorization.ZACCOUNTTYPE AS accountTypeId,
                type.ZIDENTIFIER AS accountType,
                authorization.ZBUNDLEID AS bundleId,
                authorization.ZGRANTEDPERMISSIONS AS grantedPermissions,
                authorization.ZOPTIONS AS options
         FROM ZAUTHORIZATION AS authorization
         LEFT JOIN ZACCOUNTTYPE AS type
           ON type.Z_PK = authorization.ZACCOUNTTYPE
         ORDER BY authorization.Z_PK`,
      )
      .map((row) => ({
        id: Number(row.pk),
        accountTypeId: Number(row.accountTypeId),
        accountType: required(
          row.accountType,
          'An authorization has no account type',
        ),
        bundleId: required(row.bundleId, 'An authorization has no bundle'),
        grantedPermissions: string(row.grantedPermissions),
        options: decoded(row.options),
      }));
  }

  credentialItems(): IteratorObject<CredentialItem, undefined> {
    this.#require(credentialItemColumns);
    return this.#database
      .iterate(
        `SELECT Z_PK AS pk, ZACCOUNTIDENTIFIER AS accountIdentifier,
                ZSERVICENAME AS serviceName,
                ${instant('ZEXPIRATIONDATE')} AS expiresAt,
                ZPERSISTENT AS persistent
         FROM ZCREDENTIALITEM ORDER BY Z_PK`,
      )
      .map((row) => ({
        id: Number(row.pk),
        accountIdentifier: required(
          row.accountIdentifier,
          'A credential item has no account',
        ),
        serviceName: required(
          row.serviceName,
          'A credential item has no service',
        ),
        expiresAt: date(row.expiresAt),
        persistent: flag(row.persistent),
      }));
  }

  [Symbol.dispose](): void {
    this.#database[Symbol.dispose]();
  }

  // Mail reads only accounts, so a table it does not read fails only the
  // reads of that table, and the snapshot stays open for the rest.
  #require(columns: SnapshotColumns): void {
    const missing = this.#database.missingColumns(columns);
    if (missing.length > 0)
      throw new MissingColumnsError(this.#database.path, missing);
  }

  #dataclassNames(): Map<number, string> {
    return new Map(
      this.#database
        .all('SELECT Z_PK AS pk, ZNAME AS name FROM ZDATACLASS')
        .map(({ pk, name }) => [
          Number(pk),
          required(decoded(name), 'A data class has no name'),
        ]),
    );
  }

  #accountProperties(): Map<number, Record<string, PlistValue>> {
    const byAccount = new Map<number, Record<string, PlistValue>>();
    for (const { owner, key, value } of this.#database.all(
      'SELECT ZOWNER AS owner, ZKEY AS key, ZVALUE AS value FROM ZACCOUNTPROPERTY',
    )) {
      const account = Number(owner);
      const properties = byAccount.get(account) ?? {};
      properties[String(key)] = decoded(value);
      byAccount.set(account, properties);
    }
    return byAccount;
  }

  // A many-to-many relationship, keyed by its from side. Core Data names the
  // join table and its columns after entity numbers that change between
  // macOS versions (Z_2ENABLEDDATACLASSES today), so the table is found by
  // its name's end, its from column by its own, and the other column is the
  // table's remaining one.
  #links(relationship: string, from: string): Map<number, number[]> {
    const table = this.#database.all(
      "SELECT name FROM sqlite_master WHERE type = 'table' AND name GLOB ?",
      `Z_*${relationship}`,
    )[0]?.name;
    if (typeof table !== 'string')
      throw new AccountsSchemaError(this.#database.path, [
        `Z_*${relationship}`,
      ]);
    const columns = this.#database
      .all('SELECT name FROM pragma_table_info(?)', table)
      .map(({ name }) => String(name));
    const source = columns.find((name) => name.endsWith(from));
    const target = columns.find((name) => name !== source);
    if (source === undefined || target === undefined || columns.length !== 2)
      throw new AccountsSchemaError(this.#database.path, [
        `${table}.Z_*${from}`,
      ]);
    const links = new Map<number, number[]>();
    for (const row of this.#database.all(
      `SELECT "${source}" AS source, "${target}" AS target FROM "${table}"`,
    )) {
      const key = Number(row.source);
      links.set(key, [...(links.get(key) ?? []), Number(row.target)]);
    }
    return links;
  }
}

// The two join tables of an account, joined on the data class row: a data
// class in either table is one link, with both flags.
function accountDataclasses(
  enabled: readonly number[],
  provisioned: readonly number[],
  names: ReadonlyMap<number, string>,
): AccountDataclass[] {
  return [
    ...provisioned,
    ...enabled.filter((id) => !provisioned.includes(id)),
  ].map((dataclassId) => ({
    dataclassId,
    name: names.get(dataclassId) ?? null,
    enabled: enabled.includes(dataclassId),
    provisioned: provisioned.includes(dataclassId),
  }));
}

function withoutAuthenticationKeys(key: string, value: PlistValue): PlistValue {
  const secret = authenticationKeys[key];
  return secret === undefined || !isDictionary(value)
    ? value
    : Object.fromEntries(
        Object.entries(value).filter(([inner]) => !secret.includes(inner)),
      );
}

function decoded(value: unknown): PlistValue {
  return value instanceof Uint8Array ? decodeArchive(value) : null;
}

function required(value: unknown, missing: string): string {
  if (typeof value !== 'string') throw new TypeError(missing);
  return value;
}

function string(value: unknown): string | null {
  return typeof value === 'string' ? value : null;
}

function integer(value: unknown): number | null {
  return value === null ? null : Number(value);
}

function flag(value: unknown): boolean | null {
  return value === null ? null : Number(value) === 1;
}

function date(value: unknown): Date | null {
  return typeof value === 'string' ? new Date(value) : null;
}

import assert from 'node:assert/strict';
import { execFileSync, spawnSync } from 'node:child_process';
import { hash } from 'node:crypto';
import { mkdirSync, readFileSync, symlinkSync, writeFileSync } from 'node:fs';
import { chmod, readFile } from 'node:fs/promises';
import { basename, dirname, join } from 'node:path';
import type { SQLInputValue } from 'node:sqlite';
import { test } from 'node:test';
import { pathToFileURL } from 'node:url';

import { createClock } from '@sinonjs/fake-timers';
import { SemaphoreSlim } from '@zukhruf/async';
import {
  CheckpointStore,
  ConsumerGroup,
  type Format,
} from '@zukhruf/checkpoint';
import { SqliteDatabase } from '@zukhruf/database/sqlite';
import { TemporaryFiles } from '@zukhruf/fs';
import { open } from '@zukhruf/sqlite-open';
import { Client, Contacts } from '@zukhruf/tcc';
import { waitFor } from '@zukhruf/testing/async';

import {
  Connection,
  Copy,
  CopyConfiguration,
  LocalFiles,
  Pipeline,
  PipelineError,
  type ReadMessage,
  type ResumedPartition,
  type Source,
  type SourceReadOptions,
} from '@eltjs/elt';
import {
  SQLiteColumns,
  SQLiteDestination,
  SQLiteSyncHistory,
  warehouse,
} from '@eltjs/elt-sqlite';
import type { ImportScope } from '@eltjs/source-apple-macos/import-scope';

import { AppleContactsSource } from './apple-contacts-source.ts';

// The destination, with the warehouse declaration applied to its file, as a
// host applies it before the first load.
function withWarehouse(destination: SQLiteDestination): SQLiteDestination {
  using database = open(destination.path);
  warehouse.apply(database, { rows: 'keep' });
  return destination;
}

// The remedy that the denied Contacts store gives, from @zukhruf/tcc, for the
// client that macOS charges this test process to.
const contacts = new Contacts().remedy(Client.responsibleFor(process.pid));

// Reads catalog from no checkpoint: each extract of each stream starts from
// no state, with the map states of a claim that no run commits.
async function* readFromStart(
  source: Source,
  catalog: readonly CopyConfiguration[],
  options: SourceReadOptions,
): AsyncGenerator<ReadMessage> {
  const group = new ConsumerGroup(
    'test',
    new CheckpointStore(new SqliteDatabase(open(':memory:'))),
  );
  const none: Format<null> = {
    version: 1,
    encode: () => null,
    decode: () => null,
  };
  const resumed = new Map(
    await Promise.all(
      catalog.map(
        async (configuration): Promise<[string, ResumedPartition[]]> => [
          configuration.stream.name,
          await Promise.all(
            (configuration.stream.partitionKey === undefined
              ? [{ scope: '0', partition: null }]
              : source.partitionsOf(configuration)
            ).map(async ({ scope, partition }) => ({
              scope,
              partition,
              state: null,
              states: await group.claim(
                { stream: configuration.stream.name, partition: scope },
                none,
              ),
            })),
          ),
        ],
      ),
    ),
  );
  yield* source.read(catalog, resumed, options);
}

const snake = (name: string) =>
  name.replaceAll(/[A-Z]/g, (letter) => `_${letter.toLowerCase()}`);

// One Apple source loaded as the hosts load it: every stream incrementally
// into the documented reader view <snake_stream> of one SQLite file, with
// files kept beside it.
async function appleImport(
  source: Source,
  directory: string,
  signal: AbortSignal,
) {
  mkdirSync(directory, { recursive: true });
  const path = join(directory, 'data.sqlite');
  const destination = withWarehouse(new SQLiteDestination({ path }));
  const files = new LocalFiles({ directory: join(directory, 'files') });
  const { streams } = await source.discover({ signal });
  const connection = new Connection({
    name: 'apple',
    source,
    destination,
    steps: streams.map(
      (stream) =>
        new Copy(
          stream,
          destination.table(
            snake(stream.name),
            stream.supportsFileTransfer
              ? (columns) => [
                  ...SQLiteColumns.fromSchema(stream.jsonSchema),
                  columns.text('attachmentRef').from(stream.file.store(files)),
                ]
              : undefined,
          ),
          {
            id: stream.name,
            syncMode: 'incremental',
            destinationSyncMode: 'append_dedup',
          },
        ),
    ),
  });
  const history = new SQLiteSyncHistory();
  return {
    load: () =>
      new Pipeline({
        clock: globalThis,
        history,
        connections: [connection],
        admission: new SemaphoreSlim(1),
      }).run(),
    read: (sql: string) => {
      using database = open(path, { readOnly: true });
      return database.prepare(sql).all();
    },
  };
}

// Reads the source's first stream, which opens its address books.
const readFirst = async (source: AppleContactsSource, signal: AbortSignal) => {
  const [stream] = (await source.discover({ signal })).streams;
  if (stream === undefined) throw new TypeError('Contacts has no streams');
  return Array.fromAsync(
    readFromStart(
      source,
      [
        new CopyConfiguration(stream, {
          syncMode: 'full_refresh',
          destinationSyncMode: 'overwrite',
        }),
      ],
      { clock: globalThis },
    ),
  );
};

// AddressBook-v22.abcddb's tables as macOS 26.6.2 creates them (schema only,
// no data), in WAL mode like the real stores.
const addressBookSchema = `CREATE TABLE Z_METADATA (Z_VERSION INTEGER PRIMARY KEY, Z_UUID VARCHAR(255), Z_PLIST BLOB);
CREATE TABLE Z_PRIMARYKEY (Z_ENT INTEGER PRIMARY KEY, Z_NAME VARCHAR, Z_SUPER INTEGER, Z_MAX INTEGER);
CREATE TABLE ZABCDRECORD (Z_PK INTEGER PRIMARY KEY, Z_ENT INTEGER, Z_OPT INTEGER, ZCREATIONDATEYEAR INTEGER, ZDISPLAYFLAGS INTEGER, ZIOSLEGACYIDENTIFIER INTEGER, ZMODIFICATIONDATEYEAR INTEGER, ZSYNCSTATUS INTEGER, ZCONTAINER INTEGER, ZEXTERNALGROUPBEHAVIOR INTEGER, ZBIRTHDAYYEAR INTEGER, ZPREFERREDFORLINKNAME INTEGER, ZPREFERREDFORLINKPHOTO INTEGER, ZPRIVACYFLAGS INTEGER, ZCONTACTINDEX INTEGER, ZCONTAINER1 INTEGER, ZCONTAINERWHERECONTACTISME INTEGER, ZLUNARBIRTHDAYCOMPONENTS INTEGER, ZNOTE INTEGER, ZASSISTANTSYNCANCHOR INTEGER, ZSHARECOUNT INTEGER, ZSYNCCOUNT INTEGER, ZVERSION INTEGER, ZCONTAINER2 INTEGER, ZGUARDIANFLAGS INTEGER, ZISALL INTEGER, ZTYPE INTEGER, ZINFO INTEGER, ZME INTEGER, Z22_ME INTEGER, ZPROVIDERMETADATA INTEGER, ZCREATIONDATE TIMESTAMP, ZCREATIONDATEYEARLESS FLOAT, ZMODIFICATIONDATE TIMESTAMP, ZMODIFICATIONDATEYEARLESS FLOAT, ZBIRTHDAY TIMESTAMP, ZBIRTHDAYYEARLESS FLOAT, ZIMAGESYNCFAILEDTIME TIMESTAMP, ZWALLPAPERSYNCFAILEDTIME TIMESTAMP, ZLASTSYNCDATE TIMESTAMP, ZEXTERNALCOLLECTIONPATH VARCHAR, ZEXTERNALFILENAME VARCHAR, ZEXTERNALHASH VARCHAR, ZEXTERNALIMAGEURI VARCHAR, ZEXTERNALMODIFICATIONTAG VARCHAR, ZEXTERNALURI VARCHAR, ZEXTERNALUUID VARCHAR, ZUNIQUEID VARCHAR, ZNAME VARCHAR, ZNAMENORMALIZED VARCHAR, ZTMPREMOTELOCATION VARCHAR, ZCROPRECT VARCHAR, ZCROPRECTID VARCHAR, ZDEPARTMENT VARCHAR, ZDOWNTIMEWHITELIST VARCHAR, ZFIRSTNAME VARCHAR, ZIDENTITYUNIQUEID VARCHAR, ZIMAGEREFERENCE VARCHAR, ZIMAGETYPE VARCHAR, ZJOBTITLE VARCHAR, ZLASTNAME VARCHAR, ZLINKID VARCHAR, ZMAIDENNAME VARCHAR, ZMIDDLENAME VARCHAR, ZNICKNAME VARCHAR, ZORGANIZATION VARCHAR, ZPHONEMEDATA VARCHAR, ZPHONETICFIRSTNAME VARCHAR, ZPHONETICLASTNAME VARCHAR, ZPHONETICMIDDLENAME VARCHAR, ZPHONETICORGANIZATION VARCHAR, ZPREFERREDAPPLEPERSONAIDENTIFIER VARCHAR, ZPREFERREDLIKENESSSOURCE VARCHAR, ZSORTINGFIRSTNAME VARCHAR, ZSORTINGLASTNAME VARCHAR, ZSUFFIX VARCHAR, ZTITLE VARCHAR, ZTMPHOMEPAGE VARCHAR, ZWALLPAPERURI VARCHAR, ZASSISTANTVALIDITY VARCHAR, ZCREATEDVERSION VARCHAR, ZLASTDOTMACACCOUNT VARCHAR, ZLASTSAVEDVERSION VARCHAR, ZSYNCANCHOR VARCHAR, ZEXTERNALIDENTIFIER VARCHAR, ZNAME1 VARCHAR, ZPROVIDERIDENTIFIER VARCHAR, ZREMOTELOCATION VARCHAR, ZSERIALNUMBER VARCHAR, ZEXTERNALREPRESENTATION BLOB, ZMODIFIEDUNIQUEIDSDATA BLOB, ZSEARCHELEMENTDATA BLOB, ZAVATARRECIPEDATA BLOB, ZCROPRECTHASH BLOB, ZIMAGEDATA BLOB, ZIMAGEHASH BLOB, ZMEMOJIMETADATA BLOB, ZSENSITIVECONTENTCONFIGURATION BLOB, ZTHUMBNAILIMAGEDATA BLOB, ZWALLPAPER BLOB );
CREATE TABLE Z_22PARENTGROUPS (Z_22CONTACTS INTEGER, Z_19PARENTGROUPS1 INTEGER, PRIMARY KEY (Z_22CONTACTS, Z_19PARENTGROUPS1) );
CREATE TABLE Z_18PARENTGROUPS (Z_18CHILDGROUPS INTEGER, Z_19PARENTGROUPS INTEGER, PRIMARY KEY (Z_18CHILDGROUPS, Z_19PARENTGROUPS) );
CREATE TABLE ZABCDNOTE (Z_PK INTEGER PRIMARY KEY, Z_ENT INTEGER, Z_OPT INTEGER, ZCONTACT INTEGER, Z22_CONTACT INTEGER, ZTEXT VARCHAR, ZRICHTEXTDATA BLOB );
CREATE TABLE ZABCDDATECOMPONENTS (Z_PK INTEGER PRIMARY KEY, Z_ENT INTEGER, Z_OPT INTEGER, ZDAY INTEGER, ZERA INTEGER, ZIOSLEGACYIDENTIFIER INTEGER, ZISLEAPMONTH INTEGER, ZMONTH INTEGER, ZYEAR INTEGER, ZCONTACT INTEGER, Z22_CONTACT INTEGER, ZCALENDARIDENTIFIER VARCHAR, ZUNIQUEID VARCHAR );
CREATE TABLE ZABCDPHONENUMBER (Z_PK INTEGER PRIMARY KEY, Z_ENT INTEGER, Z_OPT INTEGER, ZIOSLEGACYIDENTIFIER INTEGER, ZISPRIMARY INTEGER, ZISPRIVATE INTEGER, ZORDERINGINDEX INTEGER, ZOWNER INTEGER, Z22_OWNER INTEGER, ZAREACODE VARCHAR, ZCOUNTRYCODE VARCHAR, ZEXTENSION VARCHAR, ZFULLNUMBER VARCHAR, ZLABEL VARCHAR, ZLASTFOURDIGITS VARCHAR, ZLOCALNUMBER VARCHAR, ZUNIQUEID VARCHAR );
CREATE TABLE ZABCDEMAILADDRESS (Z_PK INTEGER PRIMARY KEY, Z_ENT INTEGER, Z_OPT INTEGER, ZIOSLEGACYIDENTIFIER INTEGER, ZISPRIMARY INTEGER, ZISPRIVATE INTEGER, ZORDERINGINDEX INTEGER, ZOWNER INTEGER, Z22_OWNER INTEGER, ZADDRESS VARCHAR, ZADDRESSNORMALIZED VARCHAR, ZLABEL VARCHAR, ZUNIQUEID VARCHAR );
CREATE TABLE ZABCDPOSTALADDRESS (Z_PK INTEGER PRIMARY KEY, Z_ENT INTEGER, Z_OPT INTEGER, ZIOSLEGACYIDENTIFIER INTEGER, ZISPRIMARY INTEGER, ZISPRIVATE INTEGER, ZORDERINGINDEX INTEGER, ZOWNER INTEGER, Z22_OWNER INTEGER, ZCITY VARCHAR, ZCOUNTRYCODE VARCHAR, ZCOUNTRYNAME VARCHAR, ZLABEL VARCHAR, ZREGION VARCHAR, ZSAMA VARCHAR, ZSTATE VARCHAR, ZSTREET VARCHAR, ZSUBLOCALITY VARCHAR, ZUNIQUEID VARCHAR, ZZIPCODE VARCHAR, ZCUSTOMVALUESDICTIONARY BLOB );
CREATE TABLE ZABCDURLADDRESS (Z_PK INTEGER PRIMARY KEY, Z_ENT INTEGER, Z_OPT INTEGER, ZIOSLEGACYIDENTIFIER INTEGER, ZISPRIMARY INTEGER, ZISPRIVATE INTEGER, ZORDERINGINDEX INTEGER, ZOWNER INTEGER, Z22_OWNER INTEGER, ZLABEL VARCHAR, ZUNIQUEID VARCHAR, ZURL VARCHAR );
CREATE TABLE ZABCDSOCIALPROFILE (Z_PK INTEGER PRIMARY KEY, Z_ENT INTEGER, Z_OPT INTEGER, ZIOSLEGACYIDENTIFIER INTEGER, ZISPRIMARY INTEGER, ZISPRIVATE INTEGER, ZORDERINGINDEX INTEGER, ZOWNER INTEGER, Z22_OWNER INTEGER, ZBUNDLEIDENTIFIERSSTRING VARCHAR, ZDISPLAYNAME VARCHAR, ZLABEL VARCHAR, ZSERVICENAME VARCHAR, ZTEAMIDENTIFIER VARCHAR, ZUNIQUEID VARCHAR, ZURLSTRING VARCHAR, ZUSERIDENTIFIER VARCHAR, ZUSERNAME VARCHAR, ZCUSTOMVALUESDATA BLOB );
CREATE TABLE ZABCDMESSAGINGADDRESS (Z_PK INTEGER PRIMARY KEY, Z_ENT INTEGER, Z_OPT INTEGER, ZIOSLEGACYIDENTIFIER INTEGER, ZISPRIMARY INTEGER, ZISPRIVATE INTEGER, ZORDERINGINDEX INTEGER, ZOWNER INTEGER, Z22_OWNER INTEGER, ZSERVICE INTEGER, ZADDRESS VARCHAR, ZBUNDLEIDENTIFIERSSTRING VARCHAR, ZLABEL VARCHAR, ZTEAMIDENTIFIER VARCHAR, ZUNIQUEID VARCHAR, ZUSERIDENTIFIER VARCHAR );
CREATE TABLE ZABCDSERVICE (Z_PK INTEGER PRIMARY KEY, Z_ENT INTEGER, Z_OPT INTEGER, ZSERVICENAME VARCHAR );
CREATE TABLE ZABCDRELATEDNAME (Z_PK INTEGER PRIMARY KEY, Z_ENT INTEGER, Z_OPT INTEGER, ZIOSLEGACYIDENTIFIER INTEGER, ZISPRIMARY INTEGER, ZISPRIVATE INTEGER, ZORDERINGINDEX INTEGER, ZOWNER INTEGER, Z22_OWNER INTEGER, ZLABEL VARCHAR, ZNAME VARCHAR, ZUNIQUEID VARCHAR );
CREATE TABLE ZABCDCONTACTDATE (Z_PK INTEGER PRIMARY KEY, Z_ENT INTEGER, Z_OPT INTEGER, ZDATEYEAR INTEGER, ZIOSLEGACYIDENTIFIER INTEGER, ZISPRIMARY INTEGER, ZISPRIVATE INTEGER, ZORDERINGINDEX INTEGER, ZOWNER INTEGER, Z22_OWNER INTEGER, ZDATE TIMESTAMP, ZDATEYEARLESS FLOAT, ZLABEL VARCHAR, ZUNIQUEID VARCHAR );
CREATE TABLE ZABCDCALENDARURI (Z_PK INTEGER PRIMARY KEY, Z_ENT INTEGER, Z_OPT INTEGER, ZIOSLEGACYIDENTIFIER INTEGER, ZISPRIMARY INTEGER, ZISPRIVATE INTEGER, ZORDERINGINDEX INTEGER, ZOWNER INTEGER, Z22_OWNER INTEGER, ZLABEL VARCHAR, ZUNIQUEID VARCHAR, ZURL VARCHAR );
CREATE TABLE ZABCDADDRESSINGGRAMMAR (Z_PK INTEGER PRIMARY KEY, Z_ENT INTEGER, Z_OPT INTEGER, ZIOSLEGACYIDENTIFIER INTEGER, ZISPRIMARY INTEGER, ZISPRIVATE INTEGER, ZORDERINGINDEX INTEGER, ZOWNER INTEGER, Z22_OWNER INTEGER, ZADDRESSINGGRAMMAR VARCHAR, ZLABEL VARCHAR, ZUNIQUEID VARCHAR );
CREATE TABLE ZABCDLIKENESS (Z_PK INTEGER PRIMARY KEY, Z_ENT INTEGER, Z_OPT INTEGER, ZIOSLEGACYIDENTIFIER INTEGER, ZISPRIMARY INTEGER, ZISPRIVATE INTEGER, ZKIND INTEGER, ZORDERINGINDEX INTEGER, ZOWNER INTEGER, Z22_OWNER INTEGER, ZLABEL VARCHAR, ZUNIQUEID VARCHAR, ZVERSION VARCHAR, ZDATA BLOB );
CREATE TABLE ZABCDALERTTONE (Z_PK INTEGER PRIMARY KEY, Z_ENT INTEGER, Z_OPT INTEGER, ZIOSLEGACYIDENTIFIER INTEGER, ZOWNER INTEGER, Z22_OWNER INTEGER, ZTONEDATA VARCHAR, ZTYPE VARCHAR, ZUNIQUEID VARCHAR );
CREATE TABLE ZABCDCUSTOMPROPERTY (Z_PK INTEGER PRIMARY KEY, Z_ENT INTEGER, Z_OPT INTEGER, ZVALUETYPE INTEGER, ZPROPERTYNAME VARCHAR, ZRECORDTYPE VARCHAR );
CREATE TABLE ZABCDCUSTOMPROPERTYVALUE (Z_PK INTEGER PRIMARY KEY, Z_ENT INTEGER, Z_OPT INTEGER, ZDATEVALUEYEAR INTEGER, ZIOSLEGACYIDENTIFIER INTEGER, ZISPRIMARY INTEGER, ZISPRIVATE INTEGER, ZORDERINGINDEX INTEGER, ZCUSTOMPROPERTY INTEGER, ZOWNER INTEGER, Z17_OWNER INTEGER, ZDATEVALUE TIMESTAMP, ZDATEVALUEYEARLESS FLOAT, ZNUMBERVALUE FLOAT, ZLABEL VARCHAR, ZSTRINGVALUE VARCHAR, ZUNIQUEID VARCHAR, ZDATAVALUE BLOB );
CREATE TABLE ZABCDREMOTELOCATION (Z_PK INTEGER PRIMARY KEY, Z_ENT INTEGER, Z_OPT INTEGER, ZISPRIMARY INTEGER, ZISPRIVATE INTEGER, ZORDERINGINDEX INTEGER, ZOWNER INTEGER, Z17_OWNER INTEGER, ZLABEL VARCHAR, ZUNIQUEID VARCHAR, ZURL VARCHAR );
CREATE TABLE ZABCDUNKNOWNPROPERTY (Z_PK INTEGER PRIMARY KEY, Z_ENT INTEGER, Z_OPT INTEGER, ZOWNER INTEGER, Z17_OWNER INTEGER, ZPROPERTYNAME VARCHAR, ZORIGINALLINE BLOB );
CREATE TABLE ZABCDDISTRIBUTIONLISTCONFIG (Z_PK INTEGER PRIMARY KEY, Z_ENT INTEGER, Z_OPT INTEGER, ZADDRESS INTEGER, ZCONTACT INTEGER, Z22_CONTACT INTEGER, ZEMAIL INTEGER, ZGROUP INTEGER, Z19_GROUP INTEGER, ZPHONE INTEGER, ZPROPERTYNAME VARCHAR );`;

// Z_PRIMARYKEY's entities as the ABAddressBook-24A2 model numbers them.
const entities: readonly (readonly [number, string, number])[] = [
  [1, 'ABCDAddressingGrammar', 0],
  [2, 'ABCDAlertTone', 0],
  [3, 'ABCDCalendarURI', 0],
  [4, 'ABCDContactDate', 0],
  [5, 'ABCDContactIndex', 0],
  [6, 'ABCDCustomProperty', 0],
  [7, 'ABCDCustomPropertyValue', 0],
  [8, 'ABCDDateComponents', 0],
  [9, 'ABCDDeletedRecordLog', 0],
  [10, 'ABCDDistributionListConfig', 0],
  [11, 'ABCDEmailAddress', 0],
  [12, 'ABCDLikeness', 0],
  [13, 'ABCDMessagingAddress', 0],
  [14, 'ABCDNote', 0],
  [15, 'ABCDPhoneNumber', 0],
  [16, 'ABCDPostalAddress', 0],
  [17, 'ABCDRecord', 0],
  [18, 'ABCDAbstractGroup', 17],
  [19, 'ABCDGroup', 18],
  [20, 'ABCDSubscribedGroup', 19],
  [21, 'ABCDSmartGroup', 18],
  [22, 'ABCDContact', 17],
  [23, 'ABCDSubscribedContact', 22],
  [24, 'ABCDInfo', 17],
  [25, 'CNCDContainer', 17],
  [26, 'ABCDRelatedName', 0],
  [27, 'ABCDRemoteLocation', 0],
  [28, 'ABCDService', 0],
  [29, 'ABCDSocialProfile', 0],
  [30, 'ABCDUnknownProperty', 0],
  [31, 'ABCDURLAddress', 0],
  [32, 'CNCDChangeHistoryClient', 0],
  [33, 'CNCDProviderMetadata', 0],
  [34, 'CNCDUnifiedContactInfo', 0],
];

const appleSeconds = (iso: string) =>
  (Date.parse(iso) - Date.UTC(2001, 0, 1)) / 1000;
// Contacts writes birthdays and dates at noon UTC, in 1604 without a year.
const noon = (date: string) => appleSeconds(`${date}T12:00:00.000Z`);

// A 4x4 PNG; Mail integration tests also cover smaller tracking pixels.
const png = Buffer.from(
  'iVBORw0KGgoAAAANSUhEUgAAAAQAAAAECAYAAACp8Z5+AAAAAXNSR0IArs4c6QAAAERlWElmTU0AKgAAAAgAAYdpAAQAAAABAAAAGgAAAAAAA6ABAAMAAAABAAEAAKACAAQAAAABAAAABKADAAQAAAABAAAABAAAAADFbP4CAAAAFklEQVQIHWP8z8BQz4AEmJDYYCZhAQBj0QGGfotxxgAAAABJRU5ErkJggg==',
  'base64',
);
// Core Data's two forms of data that allows external storage.
const inline = (bytes: Uint8Array) => Buffer.concat([Buffer.from([1]), bytes]);
const external = (id: string) =>
  Buffer.concat([Buffer.from([2]), Buffer.from(id, 'ascii'), Buffer.from([0])]);

const binaryPlist = (xml: string) =>
  execFileSync('/usr/bin/plutil', ['-convert', 'binary1', '-o', '-', '-'], {
    input: `<?xml version="1.0" encoding="UTF-8"?><plist version="1.0">${xml}</plist>`,
  });

// The global preferences of a Mac whose region is the United States.
function preferencesFixture(directory: string): string {
  const path = join(directory, 'GlobalPreferences.plist');
  writeFileSync(
    path,
    binaryPlist('<dict><key>AppleLocale</key><string>en_US</string></dict>'),
  );
  return path;
}

type Rows = Record<string, readonly Record<string, SQLInputValue>[]>;

function createStore(
  directory: string,
  rows: Rows,
  files: Record<string, Uint8Array> = {},
): void {
  const externalData = join(
    directory,
    '.AddressBook-v22_SUPPORT/_EXTERNAL_DATA',
  );
  mkdirSync(externalData, { recursive: true });
  for (const [id, bytes] of Object.entries(files))
    writeFileSync(join(externalData, id), bytes);
  using database = open(join(directory, 'AddressBook-v22.abcddb'));
  database.exec(addressBookSchema);
  // Core Data's store identifier, a UUID in a real store.
  database
    .prepare('INSERT INTO Z_METADATA (Z_VERSION, Z_UUID) VALUES (1, ?)')
    .run(`STORE-${basename(directory)}`);
  const entity = database.prepare(
    'INSERT INTO Z_PRIMARYKEY (Z_ENT, Z_NAME, Z_SUPER, Z_MAX) VALUES (?, ?, ?, 0)',
  );
  for (const [number, name, parent] of entities)
    entity.run(number, name, parent);
  for (const [table, list] of Object.entries(rows))
    for (const row of list) {
      const columns = Object.keys(row);
      database
        .prepare(
          `INSERT INTO ${table} (${columns.join(', ')}) VALUES (${columns.map(() => '?').join(', ')})`,
        )
        .run(...Object.values(row));
    }
}

const contact = 22;
const subscribedContact = 23;
const group = 19;
const subscribedGroup = 20;
const smartGroup = 21;
const info = 24;
const container = 25;

// The On My Mac store and two account stores, as Contacts lays them out.
function addressBookFixture(directory: string): string {
  createStore(
    directory,
    {
      ZABCDRECORD: [
        {
          Z_PK: 1,
          Z_ENT: container,
          ZUNIQUEID: 'LOCAL:ABContainer',
          ZISALL: 1,
          ZTYPE: 0,
          ZREMOTELOCATION: 'local',
          ZME: 2,
          ZCREATIONDATE: appleSeconds('2025-01-02T03:04:05.006Z'),
        },
        {
          Z_PK: 2,
          Z_ENT: contact,
          ZUNIQUEID: 'ME:ABPerson',
          ZCONTAINER1: 1,
          ZCONTAINERWHERECONTACTISME: 1,
          ZFIRSTNAME: 'Ada',
          ZLASTNAME: 'Local',
          ZBIRTHDAY: noon('1604-07-09'),
          ZBIRTHDAYYEAR: 1604,
          ZIMAGEDATA: external('EXTERNAL-ME'),
          ZPREFERREDFORLINKNAME: 1,
          ZPREFERREDFORLINKPHOTO: 0,
          ZMODIFICATIONDATE: appleSeconds('2025-01-03T00:00:00.000Z'),
        },
        { Z_PK: 3, Z_ENT: info, ZUNIQUEID: 'INFO:ABInfo', ZSYNCANCHOR: 'a' },
      ],
      ZABCDNOTE: [{ Z_PK: 1, ZCONTACT: 2, ZTEXT: 'first line\nsecond ✓' }],
    },
    { 'EXTERNAL-ME': png },
  );
  const sources = join(directory, 'Sources');
  createStore(join(sources, 'ACCOUNT-A'), {
    ZABCDRECORD: [
      { Z_PK: 1, Z_ENT: container, ZUNIQUEID: 'A:ABContainer', ZTYPE: 0 },
      {
        Z_PK: 2,
        Z_ENT: group,
        ZUNIQUEID: 'FRIENDS:ABGroup',
        ZCONTAINER: 1,
        ZNAME: 'Friends',
        ZNAMENORMALIZED: 'friends',
        ZEXTERNALGROUPBEHAVIOR: 0,
      },
      {
        Z_PK: 3,
        Z_ENT: smartGroup,
        ZUNIQUEID: 'SMART:ABGroup',
        ZCONTAINER: 1,
        ZNAME: 'Recent',
        ZSEARCHELEMENTDATA: binaryPlist(
          '<dict><key>property</key><string>modificationDate</string></dict>',
        ),
      },
      {
        Z_PK: 4,
        Z_ENT: contact,
        ZUNIQUEID: 'GRACE:ABPerson',
        ZCONTAINER1: 1,
        ZFIRSTNAME: 'Grace',
        ZLASTNAME: 'Hopper',
        ZSORTINGFIRSTNAME: 'grace hopper',
        ZORGANIZATION: 'Navy',
        ZBIRTHDAY: noon('1906-12-09'),
        ZBIRTHDAYYEAR: 1906,
        ZTHUMBNAILIMAGEDATA: inline(png),
        ZIMAGEHASH: Buffer.from([1, 2, 3]),
        ZPREFERREDFORLINKNAME: 0,
        ZPREFERREDFORLINKPHOTO: 1,
        ZLUNARBIRTHDAYCOMPONENTS: 1,
      },
      {
        Z_PK: 5,
        Z_ENT: contact,
        ZUNIQUEID: 'ALAN:ABPerson',
        ZCONTAINER1: 1,
        ZFIRSTNAME: 'Alan',
      },
    ],
    Z_22PARENTGROUPS: [
      { Z_22CONTACTS: 4, Z_19PARENTGROUPS1: 2 },
      { Z_22CONTACTS: 5, Z_19PARENTGROUPS1: 2 },
    ],
    Z_18PARENTGROUPS: [{ Z_18CHILDGROUPS: 3, Z_19PARENTGROUPS: 2 }],
    ZABCDPHONENUMBER: [
      {
        Z_PK: 1,
        ZOWNER: 4,
        ZUNIQUEID: 'PHONE-1',
        ZFULLNUMBER: '+1 555 0100',
        ZLASTFOURDIGITS: '0100',
        ZLABEL: '_$!<Mobile>!$_',
        ZISPRIMARY: 1,
        ZORDERINGINDEX: 0,
        ZIOSLEGACYIDENTIFIER: 5,
      },
      {
        Z_PK: 2,
        ZOWNER: 5,
        ZUNIQUEID: 'PHONE-2',
        ZFULLNUMBER: '555-0101',
        ZLABEL: 'Lab',
        ZORDERINGINDEX: 0,
      },
    ],
    ZABCDEMAILADDRESS: [
      {
        Z_PK: 1,
        ZOWNER: 4,
        ZUNIQUEID: 'EMAIL-1',
        ZADDRESS: 'grace@example.com',
        ZLABEL: '_$!<Work>!$_',
      },
    ],
    ZABCDPOSTALADDRESS: [
      {
        Z_PK: 1,
        ZOWNER: 4,
        ZUNIQUEID: 'ADDRESS-1',
        ZSTREET: '1 Main St\nApt 2',
        ZCITY: 'Arlington',
        ZCOUNTRYCODE: 'us',
        ZCUSTOMVALUESDICTIONARY: binaryPlist(
          '<dict><key>floor</key><string>3</string></dict>',
        ),
      },
    ],
    ZABCDURLADDRESS: [
      {
        ZOWNER: 4,
        ZUNIQUEID: 'URL-1',
        ZURL: 'https://example.com',
        ZLABEL: '_$!<HomePage>!$_',
      },
    ],
    ZABCDSOCIALPROFILE: [
      {
        ZOWNER: 4,
        ZUNIQUEID: 'SOCIAL-1',
        ZSERVICENAME: 'Twitter',
        ZUSERNAME: 'grace',
        ZURLSTRING: 'http://twitter.com/grace',
        ZLABEL: '',
      },
    ],
    ZABCDSERVICE: [{ Z_PK: 1, ZSERVICENAME: 'SkypeInstant' }],
    ZABCDMESSAGINGADDRESS: [
      {
        ZOWNER: 4,
        ZUNIQUEID: 'IM-1',
        ZADDRESS: 'grace.h',
        ZSERVICE: 1,
        ZLABEL: '_$!<Home>!$_',
      },
    ],
    ZABCDRELATEDNAME: [
      {
        ZOWNER: 4,
        ZUNIQUEID: 'RELATED-1',
        ZNAME: 'Vincent',
        ZLABEL: '_$!<Spouse>!$_',
      },
    ],
    ZABCDCONTACTDATE: [
      {
        ZOWNER: 4,
        ZUNIQUEID: 'DATE-1',
        ZDATE: noon('1930-06-15'),
        ZDATEYEAR: 1930,
        ZLABEL: '_$!<Anniversary>!$_',
      },
      {
        ZOWNER: 4,
        ZUNIQUEID: 'DATE-2',
        ZDATE: noon('1604-12-25'),
        ZDATEYEAR: 1604,
        ZLABEL: 'holiday',
      },
    ],
    ZABCDDATECOMPONENTS: [
      {
        Z_PK: 1,
        ZCONTACT: 4,
        ZUNIQUEID: 'LUNAR-1',
        ZCALENDARIDENTIFIER: 'chinese',
        ZERA: 78,
        ZYEAR: 40,
        ZMONTH: 5,
        ZDAY: 20,
        ZISLEAPMONTH: 0,
        ZIOSLEGACYIDENTIFIER: 1,
      },
    ],
    ZABCDCALENDARURI: [
      {
        ZOWNER: 4,
        ZUNIQUEID: 'CALENDAR-1',
        ZURL: 'https://calendar.example.com/grace',
      },
    ],
    ZABCDADDRESSINGGRAMMAR: [
      { ZOWNER: 4, ZUNIQUEID: 'GRAMMAR-1', ZADDRESSINGGRAMMAR: 'AAAA' },
    ],
    ZABCDLIKENESS: [
      {
        ZOWNER: 4,
        ZUNIQUEID: 'LIKENESS-1',
        ZKIND: 1,
        ZVERSION: '1',
        ZDATA: Buffer.from('likeness'),
      },
    ],
    ZABCDALERTTONE: [
      { ZOWNER: 4, ZUNIQUEID: 'TONE-1', ZTYPE: 'ringtone', ZTONEDATA: 'Chime' },
    ],
    ZABCDCUSTOMPROPERTY: [
      {
        Z_PK: 1,
        ZPROPERTYNAME: 'X-FAVORITE',
        ZRECORDTYPE: 'ABPerson',
        ZVALUETYPE: 1,
      },
    ],
    ZABCDCUSTOMPROPERTYVALUE: [
      {
        ZOWNER: 4,
        ZCUSTOMPROPERTY: 1,
        ZUNIQUEID: 'CUSTOM-1',
        ZSTRINGVALUE: 'tea',
      },
    ],
    ZABCDREMOTELOCATION: [
      {
        ZOWNER: 1,
        ZUNIQUEID: 'REMOTE-1',
        ZURL: 'https://contacts.example.com/',
      },
    ],
    ZABCDUNKNOWNPROPERTY: [
      {
        ZOWNER: 4,
        ZPROPERTYNAME: 'X-ODD',
        ZORIGINALLINE: Buffer.from('X-ODD:1'),
      },
      {
        ZOWNER: 4,
        ZPROPERTYNAME: 'X-ODD',
        ZORIGINALLINE: Buffer.from('X-ODD:2'),
      },
    ],
    ZABCDDISTRIBUTIONLISTCONFIG: [
      { ZGROUP: 2, ZCONTACT: 4, ZPROPERTYNAME: 'Email', ZEMAIL: 1 },
    ],
  });
  createStore(
    join(sources, 'ACCOUNT-B'),
    {
      ZABCDRECORD: [
        { Z_PK: 1, Z_ENT: container, ZUNIQUEID: 'B:ABContainer', ZTYPE: 0 },
        {
          Z_PK: 2,
          Z_ENT: contact,
          ZUNIQUEID: 'BOB:ABPerson',
          ZCONTAINER1: 1,
          ZFIRSTNAME: 'Bob',
          ZTHUMBNAILIMAGEDATA: external('EXTERNAL-BOB'),
        },
      ],
    },
    { 'EXTERNAL-BOB': Buffer.from('not really a jpeg') },
  );
  return directory;
}

function rows(path: string, sql: string): Record<string, unknown>[] {
  using database = open(path, { readOnly: true });
  return database
    .prepare(sql)
    .all()
    .map((row) => ({ ...row }));
}

// The bytes of a stored file that copies keeps beside the SQLite file at
// path.
function fileBytes(path: string, ref: unknown): Buffer {
  return readFileSync(join(dirname(path), 'files', String(ref)));
}

const sha256 = (bytes: Uint8Array) => hash('sha256', bytes);

function copies(
  source: AppleContactsSource,
  destination: SQLiteDestination,
  signal: AbortSignal,
) {
  return source.discover({ signal }).then(({ streams }) =>
    streams.map(
      (stream) =>
        new Copy(
          stream,
          stream.supportsFileTransfer
            ? destination.table(stream.name, (columns) => [
                ...SQLiteColumns.fromSchema(stream.jsonSchema),
                columns.text('ref').from(
                  stream.file.store(
                    new LocalFiles({
                      directory: join(dirname(destination.path), 'files'),
                    }),
                  ),
                ),
              ])
            : destination.table(stream.name),
          {
            id: stream.name,
            syncMode: 'incremental',
            destinationSyncMode: 'append_dedup',
          },
        ),
    ),
  );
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

test('Contacts scope keeps only one container and its related records and images', async (t) => {
  await using scratch = await new TemporaryFiles().directory('contacts-scope-');
  const source = new AppleContactsSource({
    directory: addressBookFixture(join(scratch.path, 'AddressBook')),
    preferences: preferencesFixture(scratch.path),
    scope: { collectionIds: ['LOCAL:ABContainer'] },
  });
  const destination = withWarehouse(
    new SQLiteDestination({
      path: join(scratch.path, 'out.sqlite'),
    }),
  );
  await new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name: 'scope',
        source,
        destination,
        steps: await copies(source, destination, t.signal),
      }),
    ],
    admission: new SemaphoreSlim(1),
  }).run();
  assert.deepEqual(
    rows(destination.path, 'SELECT store, id, uniqueId FROM contacts'),
    [{ store: 'STORE-AddressBook', id: 2, uniqueId: 'ME:ABPerson' }],
  );
  assert.deepEqual(rows(destination.path, 'SELECT uniqueId FROM containers'), [
    { uniqueId: 'LOCAL:ABContainer' },
  ]);
  assert.deepEqual(
    rows(destination.path, 'SELECT DISTINCT store, contactId FROM images'),
    [{ store: 'STORE-AddressBook', contactId: 2 }],
  );
  // Related records follow their store: Ada's note stays, and account A's
  // group and its memberships stay out.
  assert.deepEqual(
    rows(destination.path, 'SELECT store, contactId FROM notes'),
    [{ store: 'STORE-AddressBook', contactId: 2 }],
  );
  assert.deepEqual(rows(destination.path, 'SELECT id FROM groups'), []);
  assert.deepEqual(rows(destination.path, 'SELECT * FROM groupMembers'), []);
  const saved = JSON.stringify(
    rows(
      join(scratch.path, 'out.sqlite'),
      // The keys of the snapshots that the checkpoints keep.
      `SELECT key FROM zukhruf_checkpoint_states WHERE state = 'snapshot'`,
    ),
  );
  assert.ok(saved.includes('STORE-AddressBook'));
  assert.ok(!saved.includes('STORE-ACCOUNT-A'));
  assert.ok(!saved.includes('STORE-ACCOUNT-B'));
});

test('a Contacts container scope keeps every stream to what belongs to that container', async (t) => {
  await using scratch = await new TemporaryFiles().directory('contacts-scope-');
  const source = new AppleContactsSource({
    directory: addressBookFixture(join(scratch.path, 'AddressBook')),
    preferences: preferencesFixture(scratch.path),
    scope: { collectionIds: ['A:ABContainer'] },
  });
  const destination = withWarehouse(
    new SQLiteDestination({
      path: join(scratch.path, 'out.sqlite'),
    }),
  );

  const results = await new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name: 'scope',
        source,
        destination,
        steps: await copies(source, destination, t.signal),
      }),
    ],
    admission: new SemaphoreSlim(1),
  }).run();

  // Account A holds its container's groups, contacts and their details; the
  // On My Mac note and account B's image stay out.
  assert.deepEqual(
    results.map(({ copy, count }) => [copy.from.name, count]),
    [
      ['containers', 1],
      ['groups', 2],
      ['groupMembers', 2],
      ['groupSubgroups', 1],
      ['contacts', 2],
      ['notes', 0],
      ['alternateBirthdays', 1],
      ['phoneNumbers', 2],
      ['emailAddresses', 1],
      ['postalAddresses', 1],
      ['urlAddresses', 1],
      ['socialProfiles', 1],
      ['messagingAddresses', 1],
      ['relatedNames', 1],
      ['contactDates', 2],
      ['calendarUris', 1],
      ['addressingGrammars', 1],
      ['likenesses', 1],
      ['alertTones', 1],
      ['customPropertyValues', 1],
      ['remoteLocations', 1],
      ['unknownProperties', 2],
      ['distributionListConfigs', 1],
      ['images', 1],
    ],
  );
});

test('Contacts reads subscribed records, every custom value type, archived vCard lines and values whose owner is gone', async (t) => {
  await using scratch = await new TemporaryFiles().directory('contacts-rare-');
  const directory = join(scratch.path, 'AddressBook');
  createStore(directory, {
    ZABCDRECORD: [
      { Z_PK: 1, Z_ENT: container, ZUNIQUEID: 'ROOT:ABContainer' },
      {
        Z_PK: 2,
        Z_ENT: subscribedContact,
        ZUNIQUEID: 'SUBSCRIBED:ABPerson',
        ZCONTAINER1: 1,
        // Text in a column that usually holds bytes passes through.
        ZIMAGEHASH: 'stored as text',
      },
      {
        Z_PK: 3,
        Z_ENT: subscribedGroup,
        ZUNIQUEID: 'SUBSCRIBED:ABGroup',
        ZCONTAINER: 1,
      },
    ],
    ZABCDCUSTOMPROPERTY: [
      { Z_PK: 1, ZPROPERTYNAME: 'X-MEASURE', ZVALUETYPE: 2 },
    ],
    ZABCDCUSTOMPROPERTYVALUE: [
      {
        ZOWNER: 2,
        ZCUSTOMPROPERTY: 1,
        ZUNIQUEID: 'CUSTOM-ALL',
        ZNUMBERVALUE: 2.5,
        ZDATEVALUE: appleSeconds('2024-02-29T12:34:56.789Z'),
        ZDATAVALUE: binaryPlist('<array><integer>1</integer></array>'),
      },
    ],
    ZABCDUNKNOWNPROPERTY: [
      {
        ZOWNER: 2,
        ZPROPERTYNAME: 'X-ARCHIVED',
        ZORIGINALLINE: binaryPlist('<string>X-ARCHIVED:1</string>'),
      },
    ],
    ZABCDPHONENUMBER: [
      { Z_PK: 1, ZOWNER: null, ZUNIQUEID: 'PHONE-NO-OWNER', ZFULLNUMBER: '1' },
      { Z_PK: 2, ZOWNER: 99, ZUNIQUEID: 'PHONE-GONE-OWNER', ZFULLNUMBER: '2' },
    ],
  });
  mkdirSync(join(directory, 'Sources'));
  const load = async (name: string, scope: ImportScope) => {
    const source = new AppleContactsSource({
      directory,
      preferences: preferencesFixture(scratch.path),
      scope,
    });
    const destination = withWarehouse(
      new SQLiteDestination({
        path: join(scratch.path, `${name}.sqlite`),
      }),
    );
    await new Pipeline({
      clock: globalThis,
      history: new SQLiteSyncHistory(),
      connections: [
        new Connection({
          name,
          source,
          destination,
          steps: await copies(source, destination, t.signal),
        }),
      ],
      admission: new SemaphoreSlim(1),
    }).run();
    return destination.path;
  };

  const all = await load('all', {});
  const scoped = await load('scoped', { collectionIds: ['ROOT:ABContainer'] });

  assert.deepEqual(
    rows(all, 'SELECT uniqueId, kind, imageHash FROM contacts'),
    [
      {
        uniqueId: 'SUBSCRIBED:ABPerson',
        kind: 'subscribedContact',
        imageHash: 'stored as text',
      },
    ],
  );
  assert.deepEqual(rows(all, 'SELECT uniqueId, kind FROM groups'), [
    { uniqueId: 'SUBSCRIBED:ABGroup', kind: 'subscribedGroup' },
  ]);
  assert.deepEqual(
    rows(
      all,
      'SELECT uniqueId, recordId, propertyName, valueType, numberValue, dateValue, dataValue FROM customPropertyValues',
    ),
    [
      {
        uniqueId: 'CUSTOM-ALL',
        recordId: 2,
        propertyName: 'X-MEASURE',
        valueType: 2,
        numberValue: 2.5,
        dateValue: '2024-02-29T12:34:56.789Z',
        dataValue: '[1]',
      },
    ],
  );
  // An archived line loads as JSON, like other property lists.
  assert.deepEqual(
    rows(all, 'SELECT recordId, originalLine FROM unknownProperties'),
    [{ recordId: 2, originalLine: '"X-ARCHIVED:1"' }],
  );
  // A value whose owner is unset or gone has no contact, so a container
  // scope cannot place it.
  assert.deepEqual(
    rows(all, 'SELECT uniqueId, contactId FROM phoneNumbers ORDER BY uniqueId'),
    [
      { uniqueId: 'PHONE-GONE-OWNER', contactId: null },
      { uniqueId: 'PHONE-NO-OWNER', contactId: null },
    ],
  );
  assert.deepEqual(rows(scoped, 'SELECT id FROM phoneNumbers'), []);
  assert.deepEqual(rows(scoped, 'SELECT uniqueId FROM contacts'), [
    { uniqueId: 'SUBSCRIBED:ABPerson' },
  ]);
});

test('Contacts loads each unknown vCard line row, two equal lines on one record and the same row number in another store included', async (t) => {
  await using scratch = await new TemporaryFiles().directory('contacts-odd-');
  const directory = join(scratch.path, 'AddressBook');
  const line = {
    ZPROPERTYNAME: 'X-ODD',
    ZORIGINALLINE: Buffer.from('X-ODD:1'),
  };
  createStore(directory, {
    ZABCDRECORD: [
      { Z_PK: 1, Z_ENT: container, ZUNIQUEID: 'LOCAL:ABContainer' },
      {
        Z_PK: 2,
        Z_ENT: contact,
        ZUNIQUEID: 'ADA:ABPerson',
        ZCONTAINER1: 1,
      },
    ],
    ZABCDUNKNOWNPROPERTY: [
      { Z_PK: 1, ZOWNER: 2, ...line },
      { Z_PK: 2, ZOWNER: 2, ...line },
    ],
  });
  createStore(join(directory, 'Sources/ACCOUNT-A'), {
    ZABCDRECORD: [
      { Z_PK: 1, Z_ENT: container, ZUNIQUEID: 'A:ABContainer' },
      {
        Z_PK: 2,
        Z_ENT: contact,
        ZUNIQUEID: 'GRACE:ABPerson',
        ZCONTAINER1: 1,
      },
    ],
    ZABCDUNKNOWNPROPERTY: [{ Z_PK: 1, ZOWNER: 2, ...line }],
  });
  const source = new AppleContactsSource({
    directory,
    preferences: preferencesFixture(scratch.path),
  });
  const destination = withWarehouse(
    new SQLiteDestination({
      path: join(scratch.path, 'out.sqlite'),
    }),
  );
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name: 'odd',
        source,
        destination,
        steps: await copies(source, destination, t.signal),
      }),
    ],
    admission: new SemaphoreSlim(1),
  });

  await pipeline.run();
  const second = await pipeline.run();

  assert.deepEqual(
    rows(
      destination.path,
      'SELECT store, id, recordId, propertyName FROM unknownProperties ORDER BY store, id',
    ),
    [
      { store: 'STORE-ACCOUNT-A', id: 1, recordId: 2, propertyName: 'X-ODD' },
      { store: 'STORE-AddressBook', id: 1, recordId: 2, propertyName: 'X-ODD' },
      { store: 'STORE-AddressBook', id: 2, recordId: 2, propertyName: 'X-ODD' },
    ],
  );
  assert.deepEqual(
    second
      .filter(({ count, deleted }) => count > 0 || deleted > 0)
      .map(({ copy }) => copy.from.name),
    [],
  );
});

test('Contacts loads each distribution-list choice row, two for one group, member and property included', async (t) => {
  await using scratch = await new TemporaryFiles().directory('contacts-list-');
  const directory = join(scratch.path, 'AddressBook');
  createStore(directory, {
    ZABCDRECORD: [
      { Z_PK: 1, Z_ENT: container, ZUNIQUEID: 'LOCAL:ABContainer' },
      { Z_PK: 2, Z_ENT: group, ZUNIQUEID: 'FRIENDS:ABGroup', ZCONTAINER: 1 },
      { Z_PK: 3, Z_ENT: contact, ZUNIQUEID: 'GRACE:ABPerson', ZCONTAINER1: 1 },
    ],
    ZABCDEMAILADDRESS: [
      { Z_PK: 1, ZOWNER: 3, ZUNIQUEID: 'EMAIL-1' },
      { Z_PK: 2, ZOWNER: 3, ZUNIQUEID: 'EMAIL-2' },
    ],
    ZABCDDISTRIBUTIONLISTCONFIG: [
      { Z_PK: 1, ZGROUP: 2, ZCONTACT: 3, ZPROPERTYNAME: 'Email', ZEMAIL: 1 },
      { Z_PK: 2, ZGROUP: 2, ZCONTACT: 3, ZPROPERTYNAME: 'Email', ZEMAIL: 2 },
    ],
  });
  mkdirSync(join(directory, 'Sources'));
  const source = new AppleContactsSource({
    directory,
    preferences: preferencesFixture(scratch.path),
  });
  const destination = withWarehouse(
    new SQLiteDestination({
      path: join(scratch.path, 'out.sqlite'),
    }),
  );
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name: 'list',
        source,
        destination,
        steps: await copies(source, destination, t.signal),
      }),
    ],
    admission: new SemaphoreSlim(1),
  });

  await pipeline.run();
  const second = await pipeline.run();

  assert.deepEqual(
    rows(
      destination.path,
      'SELECT store, id, groupId, contactId, propertyName, emailId FROM distributionListConfigs ORDER BY id',
    ),
    [
      {
        store: 'STORE-AddressBook',
        id: 1,
        groupId: 2,
        contactId: 3,
        propertyName: 'Email',
        emailId: 1,
      },
      {
        store: 'STORE-AddressBook',
        id: 2,
        groupId: 2,
        contactId: 3,
        propertyName: 'Email',
        emailId: 2,
      },
    ],
  );
  assert.deepEqual(
    second
      .filter(({ count, deleted }) => count > 0 || deleted > 0)
      .map(({ copy }) => copy.from.name),
    [],
  );
});

test('Contacts loads each record row, two with one uniqueId in a store and the same uniqueId in another store included', async (t) => {
  await using scratch = await new TemporaryFiles().directory('contacts-twin-');
  const directory = join(scratch.path, 'AddressBook');
  createStore(directory, {
    ZABCDRECORD: [
      { Z_PK: 1, Z_ENT: container, ZUNIQUEID: 'LOCAL:ABContainer' },
      { Z_PK: 2, Z_ENT: contact, ZUNIQUEID: 'TWIN:ABPerson', ZCONTAINER1: 1 },
      { Z_PK: 3, Z_ENT: contact, ZUNIQUEID: 'TWIN:ABPerson', ZCONTAINER1: 1 },
    ],
    ZABCDPHONENUMBER: [
      { Z_PK: 1, ZOWNER: 2, ZUNIQUEID: 'PHONE-TWIN', ZFULLNUMBER: '1' },
      { Z_PK: 2, ZOWNER: 3, ZUNIQUEID: 'PHONE-TWIN', ZFULLNUMBER: '2' },
    ],
  });
  createStore(join(directory, 'Sources/ACCOUNT-A'), {
    ZABCDRECORD: [
      { Z_PK: 1, Z_ENT: container, ZUNIQUEID: 'A:ABContainer' },
      { Z_PK: 2, Z_ENT: contact, ZUNIQUEID: 'TWIN:ABPerson', ZCONTAINER1: 1 },
    ],
    ZABCDPHONENUMBER: [
      { Z_PK: 1, ZOWNER: 2, ZUNIQUEID: 'PHONE-TWIN', ZFULLNUMBER: '3' },
    ],
  });
  const source = new AppleContactsSource({
    directory,
    preferences: preferencesFixture(scratch.path),
  });
  const destination = withWarehouse(
    new SQLiteDestination({
      path: join(scratch.path, 'out.sqlite'),
    }),
  );
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name: 'twin',
        source,
        destination,
        steps: await copies(source, destination, t.signal),
      }),
    ],
    admission: new SemaphoreSlim(1),
  });

  await pipeline.run();
  const second = await pipeline.run();

  assert.deepEqual(
    rows(
      destination.path,
      'SELECT store, id, uniqueId, containerId FROM contacts ORDER BY store, id',
    ),
    [
      {
        store: 'STORE-ACCOUNT-A',
        id: 2,
        uniqueId: 'TWIN:ABPerson',
        containerId: 1,
      },
      {
        store: 'STORE-AddressBook',
        id: 2,
        uniqueId: 'TWIN:ABPerson',
        containerId: 1,
      },
      {
        store: 'STORE-AddressBook',
        id: 3,
        uniqueId: 'TWIN:ABPerson',
        containerId: 1,
      },
    ],
  );
  // Each number joins its own contact by the store and the contact's id.
  assert.deepEqual(
    rows(
      destination.path,
      'SELECT p.store, p.fullNumber, c.id AS contactId FROM phoneNumbers p JOIN contacts c ON c.store = p.store AND c.id = p.contactId ORDER BY p.fullNumber',
    ),
    [
      { store: 'STORE-AddressBook', fullNumber: '1', contactId: 2 },
      { store: 'STORE-AddressBook', fullNumber: '2', contactId: 3 },
      { store: 'STORE-ACCOUNT-A', fullNumber: '3', contactId: 2 },
    ],
  );
  assert.deepEqual(
    second
      .filter(({ count, deleted }) => count > 0 || deleted > 0)
      .map(({ copy }) => copy.from.name),
    [],
  );
});

test('Contacts exports every stream of every account store by identifier', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-contacts-');
  const directory = addressBookFixture(join(scratch.path, 'AddressBook'));
  // Grace keeps a photo beside her thumbnail: one row with two images.
  const photo = Buffer.from('a larger photo');
  {
    using store = open(
      join(directory, 'Sources/ACCOUNT-A/AddressBook-v22.abcddb'),
    );
    store
      .prepare(
        "UPDATE ZABCDRECORD SET ZIMAGEDATA = ? WHERE ZUNIQUEID = 'GRACE:ABPerson'",
      )
      .run(inline(photo));
  }
  const source = new AppleContactsSource({
    directory,
    preferences: preferencesFixture(scratch.path),
  });
  const destination = withWarehouse(
    new SQLiteDestination({
      path: join(scratch.path, 'out.sqlite'),
    }),
  );

  const results = await new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name: 'test',
        source,
        destination,
        steps: await copies(source, destination, t.signal),
      }),
    ],
    admission: new SemaphoreSlim(1),
  }).run();

  assert.deepEqual(
    results.map(({ copy, count }) => [copy.from.name, count]),
    [
      ['containers', 3],
      ['groups', 2],
      ['groupMembers', 2],
      ['groupSubgroups', 1],
      ['contacts', 4],
      ['notes', 1],
      ['alternateBirthdays', 1],
      ['phoneNumbers', 2],
      ['emailAddresses', 1],
      ['postalAddresses', 1],
      ['urlAddresses', 1],
      ['socialProfiles', 1],
      ['messagingAddresses', 1],
      ['relatedNames', 1],
      ['contactDates', 2],
      ['calendarUris', 1],
      ['addressingGrammars', 1],
      ['likenesses', 1],
      ['alertTones', 1],
      ['customPropertyValues', 1],
      ['remoteLocations', 1],
      ['unknownProperties', 2],
      ['distributionListConfigs', 1],
      ['images', 4],
    ],
  );
  const out = destination.path;
  assert.deepEqual(
    rows(
      out,
      'SELECT store, id, uniqueId, source, isAll, remoteLocation, meContactId, creationDate FROM containers ORDER BY uniqueId',
    ),
    [
      {
        store: 'STORE-ACCOUNT-A',
        id: 1,
        uniqueId: 'A:ABContainer',
        source: 'ACCOUNT-A',
        isAll: null,
        remoteLocation: null,
        meContactId: null,
        creationDate: null,
      },
      {
        store: 'STORE-ACCOUNT-B',
        id: 1,
        uniqueId: 'B:ABContainer',
        source: 'ACCOUNT-B',
        isAll: null,
        remoteLocation: null,
        meContactId: null,
        creationDate: null,
      },
      {
        store: 'STORE-AddressBook',
        id: 1,
        uniqueId: 'LOCAL:ABContainer',
        source: null,
        isAll: 1,
        remoteLocation: 'local',
        meContactId: 2,
        creationDate: '2025-01-02T03:04:05.006Z',
      },
    ],
  );
  assert.deepEqual(
    rows(
      out,
      'SELECT store, id, uniqueId, kind, containerId, firstName, lastName, organization, birthdayYear, birthdayMonth, birthdayDay, meOfContainerId, imageHash, preferredForLinkName, modificationDate FROM contacts ORDER BY uniqueId',
    ),
    [
      {
        store: 'STORE-ACCOUNT-A',
        id: 5,
        uniqueId: 'ALAN:ABPerson',
        kind: 'contact',
        containerId: 1,
        firstName: 'Alan',
        lastName: null,
        organization: null,
        birthdayYear: null,
        birthdayMonth: null,
        birthdayDay: null,
        meOfContainerId: null,
        imageHash: null,
        preferredForLinkName: null,
        modificationDate: null,
      },
      {
        store: 'STORE-ACCOUNT-B',
        id: 2,
        uniqueId: 'BOB:ABPerson',
        kind: 'contact',
        containerId: 1,
        firstName: 'Bob',
        lastName: null,
        organization: null,
        birthdayYear: null,
        birthdayMonth: null,
        birthdayDay: null,
        meOfContainerId: null,
        imageHash: null,
        preferredForLinkName: null,
        modificationDate: null,
      },
      {
        store: 'STORE-ACCOUNT-A',
        id: 4,
        uniqueId: 'GRACE:ABPerson',
        kind: 'contact',
        containerId: 1,
        firstName: 'Grace',
        lastName: 'Hopper',
        organization: 'Navy',
        birthdayYear: 1906,
        birthdayMonth: 12,
        birthdayDay: 9,
        meOfContainerId: null,
        imageHash: 'AQID',
        preferredForLinkName: 0,
        modificationDate: null,
      },
      {
        store: 'STORE-AddressBook',
        id: 2,
        uniqueId: 'ME:ABPerson',
        kind: 'contact',
        containerId: 1,
        firstName: 'Ada',
        lastName: 'Local',
        birthdayYear: null,
        birthdayMonth: 7,
        birthdayDay: 9,
        organization: null,
        meOfContainerId: 1,
        imageHash: null,
        preferredForLinkName: 1,
        modificationDate: '2025-01-03T00:00:00.000Z',
      },
    ],
  );
  assert.deepEqual(
    rows(
      out,
      'SELECT store, id, uniqueId, kind, name, containerId, searchElementData FROM groups ORDER BY id',
    ),
    [
      {
        store: 'STORE-ACCOUNT-A',
        id: 2,
        uniqueId: 'FRIENDS:ABGroup',
        kind: 'group',
        name: 'Friends',
        containerId: 1,
        searchElementData: null,
      },
      {
        store: 'STORE-ACCOUNT-A',
        id: 3,
        uniqueId: 'SMART:ABGroup',
        kind: 'smartGroup',
        name: 'Recent',
        containerId: 1,
        searchElementData: '{"property":"modificationDate"}',
      },
    ],
  );
  assert.deepEqual(
    rows(
      out,
      'SELECT store, groupId, contactId FROM groupMembers ORDER BY contactId',
    ),
    [
      { store: 'STORE-ACCOUNT-A', groupId: 2, contactId: 4 },
      { store: 'STORE-ACCOUNT-A', groupId: 2, contactId: 5 },
    ],
  );
  assert.deepEqual(
    rows(out, 'SELECT store, parentGroupId, childGroupId FROM groupSubgroups'),
    [{ store: 'STORE-ACCOUNT-A', parentGroupId: 2, childGroupId: 3 }],
  );
  assert.deepEqual(
    rows(out, 'SELECT store, id, contactId, text, richTextData FROM notes'),
    [
      {
        store: 'STORE-AddressBook',
        id: 1,
        contactId: 2,
        text: 'first line\nsecond ✓',
        richTextData: null,
      },
    ],
  );
  assert.deepEqual(
    rows(
      out,
      'SELECT store, id, contactId, calendarIdentifier, era, year, month, day, isLeapMonth FROM alternateBirthdays',
    ),
    [
      {
        store: 'STORE-ACCOUNT-A',
        id: 1,
        contactId: 4,
        calendarIdentifier: 'chinese',
        era: 78,
        year: 40,
        month: 5,
        day: 20,
        isLeapMonth: 0,
      },
    ],
  );
  assert.deepEqual(
    rows(
      out,
      'SELECT store, id, uniqueId, contactId, label, fullNumber, isPrimary, orderingIndex, iOSLegacyIdentifier FROM phoneNumbers ORDER BY id',
    ),
    [
      {
        store: 'STORE-ACCOUNT-A',
        id: 1,
        uniqueId: 'PHONE-1',
        contactId: 4,
        label: '_$!<Mobile>!$_',
        fullNumber: '+1 555 0100',
        isPrimary: 1,
        orderingIndex: 0,
        iOSLegacyIdentifier: 5,
      },
      {
        store: 'STORE-ACCOUNT-A',
        id: 2,
        uniqueId: 'PHONE-2',
        contactId: 5,
        label: 'Lab',
        fullNumber: '555-0101',
        isPrimary: null,
        orderingIndex: 0,
        iOSLegacyIdentifier: null,
      },
    ],
  );
  assert.deepEqual(
    rows(
      out,
      'SELECT street, city, customValuesDictionary FROM postalAddresses',
    ),
    [
      {
        street: '1 Main St\nApt 2',
        city: 'Arlington',
        customValuesDictionary: '{"floor":"3"}',
      },
    ],
  );
  assert.deepEqual(
    rows(out, 'SELECT address, service, label FROM messagingAddresses'),
    [{ address: 'grace.h', service: 'SkypeInstant', label: '_$!<Home>!$_' }],
  );
  assert.deepEqual(
    rows(
      out,
      'SELECT uniqueId, label, year, month, day FROM contactDates ORDER BY uniqueId',
    ),
    [
      {
        uniqueId: 'DATE-1',
        label: '_$!<Anniversary>!$_',
        year: 1930,
        month: 6,
        day: 15,
      },
      {
        uniqueId: 'DATE-2',
        label: 'holiday',
        year: null,
        month: 12,
        day: 25,
      },
    ],
  );
  assert.deepEqual(
    rows(
      out,
      'SELECT uniqueId, recordId, propertyName, recordType, valueType, stringValue FROM customPropertyValues',
    ),
    [
      {
        uniqueId: 'CUSTOM-1',
        recordId: 4,
        propertyName: 'X-FAVORITE',
        recordType: 'ABPerson',
        valueType: 1,
        stringValue: 'tea',
      },
    ],
  );
  assert.deepEqual(
    rows(out, 'SELECT uniqueId, recordId, url FROM remoteLocations'),
    [
      {
        uniqueId: 'REMOTE-1',
        recordId: 1,
        url: 'https://contacts.example.com/',
      },
    ],
  );
  assert.deepEqual(
    rows(
      out,
      'SELECT propertyName, originalLine FROM unknownProperties ORDER BY originalLine',
    ),
    [
      {
        propertyName: 'X-ODD',
        originalLine: Buffer.from('X-ODD:1').toString('base64'),
      },
      {
        propertyName: 'X-ODD',
        originalLine: Buffer.from('X-ODD:2').toString('base64'),
      },
    ],
  );
  assert.deepEqual(
    rows(
      out,
      'SELECT store, groupId, contactId, propertyName, emailId, phoneId, addressId FROM distributionListConfigs',
    ),
    [
      {
        store: 'STORE-ACCOUNT-A',
        groupId: 2,
        contactId: 4,
        propertyName: 'Email',
        emailId: 1,
        phoneId: null,
        addressId: null,
      },
    ],
  );
  const images = rows(
    out,
    'SELECT store, contactId, kind, storage, externalId, byteLength, sha256, ref FROM images ORDER BY store, contactId, kind',
  );
  const jpeg = Buffer.from('not really a jpeg');
  assert.deepEqual(
    images.map(({ ref, ...image }) => ({
      ...image,
      bytes: fileBytes(out, ref),
    })),
    [
      {
        store: 'STORE-ACCOUNT-A',
        contactId: 4,
        kind: 'image',
        storage: 'inline',
        externalId: null,
        byteLength: photo.length,
        sha256: sha256(photo),
        bytes: photo,
      },
      {
        store: 'STORE-ACCOUNT-A',
        contactId: 4,
        kind: 'thumbnail',
        storage: 'inline',
        externalId: null,
        byteLength: png.length,
        sha256: sha256(png),
        bytes: png,
      },
      {
        store: 'STORE-ACCOUNT-B',
        contactId: 2,
        kind: 'thumbnail',
        storage: 'external',
        externalId: 'EXTERNAL-BOB',
        byteLength: jpeg.length,
        sha256: sha256(jpeg),
        bytes: jpeg,
      },
      {
        store: 'STORE-AddressBook',
        contactId: 2,
        kind: 'image',
        storage: 'external',
        externalId: 'EXTERNAL-ME',
        byteLength: png.length,
        sha256: sha256(png),
        bytes: png,
      },
    ],
  );
});

test('Contacts loads edits incrementally, deletes removed rows and writes nothing when unchanged', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-contacts-');
  const directory = addressBookFixture(join(scratch.path, 'AddressBook'));
  const source = new AppleContactsSource({
    directory,
    preferences: preferencesFixture(scratch.path),
  });
  const destination = withWarehouse(
    new SQLiteDestination({
      path: join(scratch.path, 'out.sqlite'),
    }),
  );
  const all = await copies(source, destination, t.signal);
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name: 'test',
        source,
        destination,
        steps: all.filter(({ from }) =>
          ['contacts', 'phoneNumbers', 'groupMembers', 'images'].includes(
            from.name,
          ),
        ),
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
  const counts = (results: Awaited<ReturnType<typeof pipeline.run>>) =>
    Object.fromEntries(
      results.map(({ copy, count, deleted }) => [
        copy.from.name,
        { count, deleted },
      ]),
    );

  await pipeline.run();
  const unchanged = await pipeline.run();
  {
    using store = open(
      join(directory, 'Sources/ACCOUNT-A/AddressBook-v22.abcddb'),
    );
    store.exec(`
      UPDATE ZABCDRECORD SET ZJOBTITLE = 'Rear Admiral' WHERE ZUNIQUEID = 'GRACE:ABPerson';
      UPDATE ZABCDPHONENUMBER SET ZFULLNUMBER = '555-0102' WHERE ZUNIQUEID = 'PHONE-2';
      DELETE FROM Z_22PARENTGROUPS WHERE Z_22CONTACTS = 5;
      DELETE FROM ZABCDPHONENUMBER WHERE ZOWNER = 5;
      DELETE FROM ZABCDRECORD WHERE ZUNIQUEID = 'ALAN:ABPerson';
    `);
    store
      .prepare(
        "UPDATE ZABCDRECORD SET ZTHUMBNAILIMAGEDATA = ? WHERE ZUNIQUEID = 'GRACE:ABPerson'",
      )
      .run(inline(Buffer.from('a new photo')));
  }
  const changed = await pipeline.run();

  assert.deepEqual(counts(unchanged), {
    contacts: { count: 0, deleted: 0 },
    phoneNumbers: { count: 0, deleted: 0 },
    groupMembers: { count: 0, deleted: 0 },
    images: { count: 0, deleted: 0 },
  });
  assert.deepEqual(counts(changed), {
    contacts: { count: 1, deleted: 1 },
    phoneNumbers: { count: 0, deleted: 1 },
    groupMembers: { count: 0, deleted: 1 },
    images: { count: 1, deleted: 0 },
  });
  assert.deepEqual(
    rows(
      destination.path,
      'SELECT uniqueId, jobTitle FROM contacts ORDER BY uniqueId',
    ),
    [
      { uniqueId: 'BOB:ABPerson', jobTitle: null },
      { uniqueId: 'GRACE:ABPerson', jobTitle: 'Rear Admiral' },
      { uniqueId: 'ME:ABPerson', jobTitle: null },
    ],
  );
  const [grace] = rows(
    destination.path,
    "SELECT byteLength, ref FROM images WHERE store = 'STORE-ACCOUNT-A' AND contactId = 4",
  );
  assert.deepEqual(
    fileBytes(destination.path, grace?.ref),
    Buffer.from('a new photo'),
  );
});

test(
  'Contacts refuses a store it cannot read instead of reading its account as empty',
  {
    // chmod denies nothing on Windows, and nothing to root.
    skip: process.platform === 'win32' || process.getuid?.() === 0,
  },
  async (t) => {
    await using scratch = await new TemporaryFiles().directory('elt-contacts-');
    const directory = addressBookFixture(join(scratch.path, 'AddressBook'));
    const source = new AppleContactsSource({
      directory,
      preferences: preferencesFixture(scratch.path),
    });
    const destination = withWarehouse(
      new SQLiteDestination({
        path: join(scratch.path, 'out.sqlite'),
      }),
    );
    const pipeline = new Pipeline({
      clock: globalThis,
      history: new SQLiteSyncHistory(),
      connections: [
        new Connection({
          name: 'test',
          source,
          destination,
          steps: (await copies(source, destination, t.signal)).filter(
            ({ from }) => from.name === 'contacts',
          ),
        }),
      ],
      admission: new SemaphoreSlim(1),
    });
    await pipeline.run();
    const store = join(directory, 'Sources/ACCOUNT-B/AddressBook-v22.abcddb');
    // chmod stands in for macOS withholding the grant: SQLite reports CANTOPEN
    // (14) for chmod and for a privacy denial alike.
    await chmod(store, 0o000);

    try {
      // Opening the read fails, so every copy reports it, as the run's cause.
      await assert.rejects(pipeline.run(), (error: Error) => {
        assert.ok(error instanceof PipelineError, String(error));
        assert.ok(Error.isError(error.cause));
        assert.equal(error.cause.name, 'StoreUnavailableError');
        assert.match(
          error.cause.message,
          new RegExp(`ACCOUNT-B.*${RegExp.escape(contacts)}`),
        );
        assert.deepEqual(failureTypes(error), ['config']);
        return true;
      });
    } finally {
      await chmod(store, 0o644);
    }
    assert.equal(
      rows(destination.path, 'SELECT count(*) AS n FROM contacts')[0]?.n,
      4,
    );
  },
);

test('Contacts says that an address book that is not there is not there, and does not name Full Disk Access', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-contacts-');
  const directory = join(scratch.path, 'missing');

  await assert.rejects(
    readFirst(
      new AppleContactsSource({
        directory,
        preferences: preferencesFixture(scratch.path),
      }),
      t.signal,
    ),
    (error: Error) => {
      assert.equal(error.name, 'StoreUnavailableError');
      assert.ok(
        error.message.includes(`${join(directory, 'Sources')} is not there.`),
      );
      assert.doesNotMatch(error.message, /Full Disk Access/);
      return true;
    },
  );
});

test('Contacts fails with the file system error itself when its accounts folder fails for a reason other than access, and does not call it unavailable', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-contacts-');
  const directory = join(scratch.path, 'AddressBook');
  mkdirSync(directory);
  // A link to itself: listing it fails with ELOOP, which neither a missing
  // nor a denied folder gives.
  symlinkSync('Sources', join(directory, 'Sources'));

  await assert.rejects(
    readFirst(
      new AppleContactsSource({
        directory,
        preferences: preferencesFixture(scratch.path),
      }),
      t.signal,
    ),
    (error: Error) => {
      assert.notEqual(error.name, 'StoreUnavailableError');
      assert.equal('code' in error && error.code, 'ELOOP');
      return true;
    },
  );
});

test('Contacts names the columns it needs when a store has another layout', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-contacts-');
  const directory = addressBookFixture(join(scratch.path, 'AddressBook'));
  {
    using store = open(
      join(directory, 'Sources/ACCOUNT-A/AddressBook-v22.abcddb'),
    );
    store.exec('ALTER TABLE ZABCDPHONENUMBER DROP COLUMN ZFULLNUMBER');
  }

  await assert.rejects(
    readFirst(
      new AppleContactsSource({
        directory,
        preferences: preferencesFixture(scratch.path),
      }),
      t.signal,
    ),
    (error: Error) => {
      assert.equal(error.name, 'MissingColumnsError');
      assert.match(error.message, /ACCOUNT-A.*ZABCDPHONENUMBER\.ZFULLNUMBER/);
      return true;
    },
  );
});

test('Contacts refuses a store whose entities it does not know instead of reading no contacts', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-contacts-');
  const directory = addressBookFixture(join(scratch.path, 'AddressBook'));
  {
    using store = open(
      join(directory, 'Sources/ACCOUNT-B/AddressBook-v22.abcddb'),
    );
    store.exec(
      "UPDATE Z_PRIMARYKEY SET Z_NAME = 'ABCDPerson' WHERE Z_NAME = 'ABCDContact'",
    );
  }

  await assert.rejects(
    readFirst(
      new AppleContactsSource({
        directory,
        preferences: preferencesFixture(scratch.path),
      }),
      t.signal,
    ),
    (error: Error) => {
      assert.equal(error.name, 'ContactsSchemaError');
      assert.match(error.message, /ACCOUNT-B.*entity ABCDContact/);
      return true;
    },
  );
});

test('Contacts rejects image data in an encoding it does not know', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-contacts-');
  const directory = addressBookFixture(join(scratch.path, 'AddressBook'));
  {
    using store = open(
      join(directory, 'Sources/ACCOUNT-B/AddressBook-v22.abcddb'),
    );
    store
      .prepare('UPDATE ZABCDRECORD SET ZTHUMBNAILIMAGEDATA = ? WHERE Z_PK = 2')
      .run(Buffer.from([3, 0]));
  }
  const source = new AppleContactsSource({
    directory,
    preferences: preferencesFixture(scratch.path),
  });
  const destination = withWarehouse(
    new SQLiteDestination({
      path: join(scratch.path, 'out.sqlite'),
    }),
  );
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name: 'test',
        source,
        destination,
        steps: (await copies(source, destination, t.signal)).filter(
          ({ from }) => from.name === 'images',
        ),
      }),
    ],
    admission: new SemaphoreSlim(1),
  });

  await assert.rejects(pipeline.run(), (error: Error) => {
    assert.match(String(error.cause), /unknown encoding \(first byte 3\)/);
    return true;
  });
  assert.deepEqual(
    rows(
      destination.path,
      "SELECT name FROM sqlite_schema WHERE name = 'images'",
    ),
    [],
  );
});

test('a Contacts watch loads each commit contactsd makes and each account added', async (t) => {
  const clock = createClock();
  await using scratch = await new TemporaryFiles().directory('elt-contacts-');
  const directory = addressBookFixture(join(scratch.path, 'AddressBook'));
  const source = new AppleContactsSource({
    directory,
    preferences: preferencesFixture(scratch.path),
  });
  const destination = withWarehouse(
    new SQLiteDestination({
      path: join(scratch.path, 'out.sqlite'),
    }),
  );
  const pipeline = new Pipeline({
    clock,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name: 'test',
        source,
        destination,
        steps: (await copies(source, destination, t.signal)).filter(
          ({ from }) => from.name === 'contacts',
        ),
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
  // contactsd holds its connections, and so the WALs, open the whole time.
  using contactsd = open(
    join(directory, 'Sources/ACCOUNT-A/AddressBook-v22.abcddb'),
  );
  const controller = new AbortController();
  const batches: number[] = [];

  const passes = pipeline.watch({
    // A batch that never comes ends the watch, so the assertion fails.
    signal: AbortSignal.any([controller.signal, t.signal]),
  });
  for (let next = passes.next(); ;) {
    const pass = await next;
    if (pass.done) break;
    assert.equal(pass.value.kind, 'pass');
    const { outcomes } = pass.value;
    batches.push(outcomes[0]?.count ?? -1);
    // Pull the next pass before the clock moves, so a spurious pass shows.
    next = passes.next();
    // After the stop, the watch ends: a pass it still gave is counted above.
    if (controller.signal.aborted) continue;
    // The poll is due once the watch waits for it.
    await waitFor(() => assert.ok(clock.countTimers() > 0), {
      signal: t.signal,
      interval: 1,
    });
    if (batches.length === 1) {
      contactsd.exec(
        `INSERT INTO ZABCDRECORD (Z_ENT, ZUNIQUEID, ZCONTAINER1, ZFIRSTNAME) VALUES (${contact}, 'NEW:ABPerson', 1, 'New')`,
      );
      // The next one-second poll sees it.
      await clock.tickAsync(1000);
    } else if (batches.length === 2) {
      createStore(join(directory, 'Sources/ACCOUNT-C'), {
        ZABCDRECORD: [
          { Z_PK: 1, Z_ENT: container, ZUNIQUEID: 'C:ABContainer' },
          {
            Z_PK: 2,
            Z_ENT: contact,
            ZUNIQUEID: 'CAROL:ABPerson',
            ZCONTAINER1: 1,
          },
        ],
      });
      // The next one-second poll sees it.
      await clock.tickAsync(1000);
    }
    // Past the next one-second poll, so a spurious batch would show.
    else {
      await clock.tickAsync(1500);
      // The window's poll was read: the watch waits for the next one.
      await waitFor(() => assert.ok(clock.countTimers() > 0), {
        signal: t.signal,
        interval: 1,
      });
      controller.abort();
    }
  }

  assert.deepEqual(batches, [4, 1, 1]);
});

test('Contacts reads as documented views whose joins keep one row per contact', async (t) => {
  await using scratch = await new TemporaryFiles().directory('contacts-marts-');
  const source = new AppleContactsSource({
    directory: addressBookFixture(join(scratch.path, 'AddressBook')),
    preferences: preferencesFixture(scratch.path),
  });
  const contacts = await appleImport(
    source,
    join(scratch.path, 'import'),
    t.signal,
  );
  await contacts.load();

  // Every stream reads through its own documented view.
  const views = new Set(
    contacts
      .read(`SELECT name FROM catalog WHERE kind = 'view'`)
      .map(({ name }) => name),
  );
  const { streams } = await source.discover({ signal: t.signal });
  assert.equal(streams.length, 24);
  assert.deepEqual(
    streams.map(({ name }) => snake(name)).filter((view) => !views.has(view)),
    [],
  );
  // Each one-to-many stream is aggregated before joining, so every contact
  // counts once however many phones and groups it has.
  assert.deepEqual(
    contacts
      .read(
        `
        SELECT c."uniqueId", c."birthdayYear", coalesce(p.n, 0) AS phones,
          coalesce(g.n, 0) AS "groups", a."calendarIdentifier" AS alternate
        FROM contacts c
        LEFT JOIN (SELECT store, "contactId", count(*) AS n FROM phone_numbers GROUP BY 1, 2) p ON p.store = c.store AND p."contactId" = c.id
        LEFT JOIN (SELECT store, "contactId", count(*) AS n FROM group_members GROUP BY 1, 2) g ON g.store = c.store AND g."contactId" = c.id
        LEFT JOIN alternate_birthdays a ON a.store = c.store AND a."contactId" = c.id
        ORDER BY c."uniqueId"`,
      )
      .map((found) => ({ ...found })),
    [
      {
        uniqueId: 'ALAN:ABPerson',
        birthdayYear: null,
        phones: 1,
        groups: 1,
        alternate: null,
      },
      {
        uniqueId: 'BOB:ABPerson',
        birthdayYear: null,
        phones: 0,
        groups: 0,
        alternate: null,
      },
      {
        uniqueId: 'GRACE:ABPerson',
        birthdayYear: 1906,
        phones: 1,
        groups: 1,
        alternate: 'chinese',
      },
      {
        uniqueId: 'ME:ABPerson',
        birthdayYear: null,
        phones: 0,
        groups: 0,
        alternate: null,
      },
    ],
  );
  assert.deepEqual(
    contacts
      .read(
        `SELECT parent."uniqueId" AS parent, child."uniqueId" AS child, child.kind
        FROM group_subgroups s
        JOIN "groups" parent ON parent.store = s.store AND parent.id = s."parentGroupId"
        JOIN "groups" child ON child.store = s.store AND child.id = s."childGroupId"`,
      )
      .map((found) => ({ ...found })),
    [
      {
        parent: 'FRIENDS:ABGroup',
        child: 'SMART:ABGroup',
        kind: 'smartGroup',
      },
    ],
  );
  const images = contacts.read(
    `SELECT c."uniqueId", i.kind, i.storage, i."attachmentRef"
    FROM images i JOIN contacts c ON c.store = i.store AND c.id = i."contactId"
    ORDER BY c."uniqueId"`,
  );
  assert.deepEqual(
    images.map(({ uniqueId, kind, storage }) => [uniqueId, kind, storage]),
    [
      ['BOB:ABPerson', 'thumbnail', 'external'],
      ['GRACE:ABPerson', 'thumbnail', 'inline'],
      ['ME:ABPerson', 'image', 'external'],
    ],
  );
  assert.deepEqual(
    await readFile(
      join(scratch.path, 'import', 'files', String(images[0]?.attachmentRef)),
    ),
    Buffer.from('not really a jpeg'),
  );
});

test('a Contacts watch keeps every stream current while contactsd changes nothing', async (t) => {
  await using dir = await new TemporaryFiles().directory(
    'elt-contacts-current-',
  );
  const directory = addressBookFixture(join(dir.path, 'AddressBook'));
  const source = new AppleContactsSource({
    directory,
    preferences: preferencesFixture(dir.path),
  });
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
    for (const row of status.all()) {
      assert.equal(row.status, 'succeeded', String(row.stream));
      assert.equal(row.last_successful_sync_at, pass?.completed_at);
    }
    controller.abort();
    assert.deepEqual(await after, { done: true, value: undefined });
  } finally {
    controller.abort();
    await watching.return(undefined);
  }
});

test('Contacts writes each phone number in E.164, reading one without a country code in its own country or else the Mac region', async (t) => {
  await using scratch = await new TemporaryFiles().directory('contacts-e164-');
  const directory = join(scratch.path, 'AddressBook');
  createStore(directory, {
    ZABCDRECORD: [
      { Z_PK: 1, Z_ENT: container, ZUNIQUEID: 'ROOT:ABContainer' },
      { Z_PK: 2, Z_ENT: contact, ZUNIQUEID: 'RANA:ABPerson', ZCONTAINER1: 1 },
    ],
    ZABCDPHONENUMBER: [
      { Z_PK: 1, ZOWNER: 2, ZUNIQUEID: 'LOCAL', ZFULLNUMBER: '079 123 4567' },
      {
        Z_PK: 2,
        ZOWNER: 2,
        ZUNIQUEID: 'INTERNATIONAL-PREFIX',
        ZFULLNUMBER: '00962 79 765 4321',
      },
      {
        Z_PK: 3,
        ZOWNER: 2,
        ZUNIQUEID: 'PLUS',
        ZFULLNUMBER: '+1 (202) 555-0143',
      },
      {
        Z_PK: 4,
        ZOWNER: 2,
        ZUNIQUEID: 'OWN-COUNTRY',
        ZFULLNUMBER: '(202) 555-0199',
        ZCOUNTRYCODE: 'us',
      },
      { Z_PK: 5, ZOWNER: 2, ZUNIQUEID: 'SHORT-CODE', ZFULLNUMBER: '98877' },
    ],
  });
  mkdirSync(join(directory, 'Sources'));
  // The Mac region, as System Settings keeps it in the global preferences.
  const e164s = async (locale: string) => {
    const preferences = join(scratch.path, `${locale}.plist`);
    writeFileSync(
      preferences,
      binaryPlist(
        `<dict><key>AppleLocale</key><string>${locale}</string></dict>`,
      ),
    );
    const contacts = await appleImport(
      new AppleContactsSource({ directory, preferences }),
      join(scratch.path, locale),
      t.signal,
    );
    await contacts.load();
    return Object.fromEntries(
      contacts
        .read('SELECT "uniqueId", e164 FROM phone_numbers')
        .map(({ uniqueId, e164 }): [string, unknown] => [
          String(uniqueId),
          e164,
        ]),
    );
  };

  assert.deepEqual(await e164s('en_JO'), {
    LOCAL: '+962791234567',
    'INTERNATIONAL-PREFIX': '+962797654321',
    PLUS: '+12025550143',
    'OWN-COUNTRY': '+12025550199',
    'SHORT-CODE': null,
  });
  // A region that is not the language's own is an rg keyword.
  assert.equal((await e164s('en_GB@rg=jozzzz')).LOCAL, '+962791234567');
  // Without a region, only numbers that carry their country have a form.
  assert.deepEqual(await e164s('en'), {
    LOCAL: null,
    'INTERNATIONAL-PREFIX': null,
    PLUS: '+12025550143',
    'OWN-COUNTRY': '+12025550199',
    'SHORT-CODE': null,
  });
});

test('a Contacts pass over a large store holds one contact at a time, so it loads in a small heap', async () => {
  await using scratch = await new TemporaryFiles().directory('contacts-large-');
  const directory = join(scratch.path, 'AddressBook');
  createStore(directory, {
    ZABCDRECORD: [{ Z_PK: 1, Z_ENT: container, ZUNIQUEID: 'ROOT:ABContainer' }],
  });
  mkdirSync(join(directory, 'Sources'));
  {
    using store = open(join(directory, 'AddressBook-v22.abcddb'));
    store.exec(`
      WITH RECURSIVE person(n) AS (
        SELECT 2 UNION ALL SELECT n + 1 FROM person WHERE n < 60001
      )
      INSERT INTO ZABCDRECORD (Z_PK, Z_ENT, ZUNIQUEID, ZCONTAINER1, ZFIRSTNAME, ZLASTNAME, ZORGANIZATION, ZJOBTITLE)
        SELECT n, ${contact}, 'PERSON-' || n || ':ABPerson', 1, 'First ' || n, 'Last ' || hex(randomblob(20)), 'Organization ' || hex(randomblob(20)), 'Job ' || hex(randomblob(10))
        FROM person;
      INSERT INTO ZABCDPHONENUMBER (Z_PK, ZOWNER, ZUNIQUEID, ZLABEL, ZFULLNUMBER)
        SELECT Z_PK, Z_PK, 'PHONE-' || Z_PK, '_$!<Mobile>!$_', '+1 202 555 ' || Z_PK
        FROM ZABCDRECORD WHERE Z_ENT = ${contact};
      INSERT INTO ZABCDEMAILADDRESS (Z_PK, ZOWNER, ZUNIQUEID, ZLABEL, ZADDRESS)
        SELECT Z_PK, Z_PK, 'EMAIL-' || Z_PK, '_$!<Home>!$_', 'person' || Z_PK || '@example.com'
        FROM ZABCDRECORD WHERE Z_ENT = ${contact};
      UPDATE ZABCDRECORD SET ZTHUMBNAILIMAGEDATA = unhex('01' || hex(randomblob(16384)))
        WHERE Z_ENT = ${contact} AND Z_PK <= 4001;
    `);
  }
  const preferences = join(scratch.path, 'GlobalPreferences.plist');
  writeFileSync(
    preferences,
    binaryPlist('<dict><key>AppleLocale</key><string>en_US</string></dict>'),
  );
  // The import as a host runs it, in a process whose heap is far smaller
  // than the store: a pass that holds every contact, or every record it
  // keeps, at once runs out of it (it needs about 250 MB; one that reads a
  // contact at a time fits in 32). Image bytes live outside the heap, so the
  // process reports its peak array-buffer memory: about 17-19 MB when it
  // keeps one contact's images at a time, about 66 MB when it keeps the
  // 4,000 thumbnails until the pass ends; the 40 MB bound sits clear of
  // both. The process loads the built source from this package's folder,
  // where its dependencies resolve.
  const pass = `
    const { SemaphoreSlim } = await import('@zukhruf/async');
    const { Connection, Copy, Pipeline } = await import('@eltjs/elt');
    const { SQLiteDestination, SQLiteSyncHistory, warehouse } = await import('@eltjs/elt-sqlite');
    const { open } = await import('@zukhruf/sqlite-open');
    const { AppleContactsSource } = await import(process.env.SOURCE);
    const source = new AppleContactsSource({ directory: process.env.STORE, preferences: process.env.PREFERENCES });
    const destination = new SQLiteDestination({ path: process.env.OUT + '/data.sqlite' });
    { using database = open(destination.path); warehouse.apply(database, { rows: 'keep' }); }
    const { streams } = await source.discover({ signal: AbortSignal.timeout(60_000) });
    const history = new SQLiteSyncHistory();
    let arrayBuffers = 0;
    const sample = setInterval(() => {
      arrayBuffers = Math.max(arrayBuffers, process.memoryUsage().arrayBuffers);
    }, 5);
    await new Pipeline({ admission: new SemaphoreSlim(1), clock: globalThis,
      history,
      connections: [
        new Connection({
          name: 'contacts',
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
    clearInterval(sample);
    process.stdout.write(String(arrayBuffers));
  `;

  const run = spawnSync(
    process.execPath,
    ['--max-old-space-size=64', '--input-type=module', '-e', pass],
    {
      // The package's own folder, where its dependencies resolve.
      cwd: join(import.meta.dirname, '..'),
      env: {
        ...process.env,
        SOURCE: pathToFileURL(
          join(import.meta.dirname, 'apple-contacts-source.ts'),
        ).href,
        STORE: directory,
        PREFERENCES: preferences,
        OUT: scratch.path,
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
      join(scratch.path, 'data.sqlite'),
      `SELECT (SELECT count(*) FROM contacts) AS contacts,
              (SELECT count(*) FROM phoneNumbers) AS phoneNumbers,
              (SELECT count(*) FROM emailAddresses) AS emailAddresses,
              (SELECT count(*) FROM images) AS images`,
    ),
    [
      {
        contacts: 60_000,
        phoneNumbers: 60_000,
        emailAddresses: 60_000,
        images: 4_000,
      },
    ],
  );
  const arrayBuffers = Number(run.stdout);
  assert.ok(
    arrayBuffers < 40_000_000,
    `array buffers peaked at ${arrayBuffers} bytes`,
  );
});

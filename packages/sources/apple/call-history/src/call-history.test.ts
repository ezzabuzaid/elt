import assert from 'node:assert/strict';
import { execFile as execFileCallback, execFileSync } from 'node:child_process';
import { chmod } from 'node:fs/promises';
import { homedir } from 'node:os';
import { join } from 'node:path';
import type { DatabaseSync, SQLInputValue } from 'node:sqlite';
import { test } from 'node:test';
import { pathToFileURL } from 'node:url';
import { type CustomPromisifyLegacy, promisify } from 'node:util';

import { createClock } from '@sinonjs/fake-timers';
import { SemaphoreSlim } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { open } from '@zukhruf/sqlite-open';
import { waitFor } from '@zukhruf/testing/async';

import {
  Connection,
  Copy,
  type CopyResult,
  Pipeline,
  type PipelineClock,
  PipelineError,
  type Target,
} from '@eltjs/elt';
import {
  SQLiteDestination,
  SQLiteSyncHistory,
  warehouse,
} from '@eltjs/elt-sqlite';
import {
  CallHistorySchemaError,
  StoreUnavailableError,
  callHistoryStorePath,
} from '@eltjs/sdk-apple-call-history';
import type { ImportScope } from '@eltjs/source-apple-macos/import-scope';

import { AppleCallHistorySource } from './apple-call-history-source.ts';

// The destination, with the warehouse declaration applied to its file, as a
// host applies it before the first load.
function withWarehouse(destination: SQLiteDestination): SQLiteDestination {
  using database = open(destination.path);
  warehouse.apply(database, { rows: 'keep' });
  return destination;
}

// A synthetic CallHistory.storedata with every table macOS 27's callhistoryd
// creates (CallHistory model 46), as its schema declares them, in WAL mode as
// callhistoryd keeps it.
class ScratchCallHistory implements Disposable {
  readonly #database: DatabaseSync;

  constructor(path: string) {
    this.#database = open(path);
    this.#database.exec(`
      CREATE TABLE ZCALLDBPROPERTIES ( Z_PK INTEGER PRIMARY KEY, Z_ENT INTEGER, Z_OPT INTEGER, ZTIMER_ALL FLOAT, ZTIMER_INCOMING FLOAT, ZTIMER_LAST FLOAT, ZTIMER_LIFETIME FLOAT, ZTIMER_OUTGOING FLOAT );
      CREATE TABLE ZCALLRECORD ( Z_PK INTEGER PRIMARY KEY, Z_ENT INTEGER, Z_OPT INTEGER, ZANSWERED INTEGER, ZAUTOANSWEREDREASON INTEGER, ZCALLDIRECTORYIDENTITYTYPE INTEGER, ZCALL_CATEGORY INTEGER, ZCALLTYPE INTEGER, ZDISCONNECTED_CAUSE INTEGER, ZFACE_TIME_DATA INTEGER, ZFILTERED_OUT_REASON INTEGER, ZHANDLE_TYPE INTEGER, ZHASMESSAGE INTEGER, ZJUNKCONFIDENCE INTEGER, ZNUMBER_AVAILABILITY INTEGER, ZORIGINATED INTEGER, ZREAD INTEGER, ZSCREENSHARINGTYPE INTEGER, ZUSEDEMERGENCYVIDEOSTREAMING INTEGER, ZVERIFICATIONSTATUS INTEGER, ZWASEMERGENCYCALL INTEGER, ZDATE TIMESTAMP, ZDURATION FLOAT, ZADDRESS VARCHAR, ZBLOCKEDBYEXTENSION VARCHAR, ZIDENTITYEXTENSION VARCHAR, ZISO_COUNTRY_CODE VARCHAR, ZJUNKIDENTIFICATIONCATEGORY VARCHAR, ZLOCATION VARCHAR, ZNAME VARCHAR, ZSERVICE_PROVIDER VARCHAR, ZUNIQUE_ID VARCHAR, ZCONVERSATIONID BLOB, ZIMAGEURL VARCHAR, ZLOCALPARTICIPANTUUID BLOB, ZOUTGOINGLOCALPARTICIPANTUUID BLOB, ZPARTICIPANTGROUPUUID BLOB , ZINITIATOR INTEGER, ZBLOCKEDBYEXTENSIONNAME VARCHAR, ZREMINDERUUID BLOB, ZNEEDEDSCANNOUNCEMENT INTEGER, ZCOMMUNICATIONTRUSTSCORE INTEGER, ZORIGINATINGUITYPE INTEGER, ZORIGINATINGDEVICENAME VARCHAR, ZDIDENABLETRANSLATION INTEGER, ZSAINT_DAVIDS_1 INTEGER, ZSAINT_DAVIDS_2 VARCHAR);
      CREATE TABLE ZEMERGENCYMEDIAITEM ( Z_PK INTEGER PRIMARY KEY, Z_ENT INTEGER, Z_OPT INTEGER, ZEMERGENCYMEDIATYPE INTEGER, ZUPLOADEDFORCALL INTEGER, ZASSETID VARCHAR );
      CREATE TABLE ZHANDLE ( Z_PK INTEGER PRIMARY KEY, Z_ENT INTEGER, Z_OPT INTEGER, ZTYPE INTEGER, ZNORMALIZEDVALUE VARCHAR, ZVALUE VARCHAR );
      CREATE TABLE ZSAINTDAVIDSCOUNTS ( Z_PK INTEGER PRIMARY KEY, Z_ENT INTEGER, Z_OPT INTEGER, ZCOUNT INTEGER, ZTYPE INTEGER, ZCALL INTEGER );
      CREATE TABLE Z_2REMOTEPARTICIPANTHANDLES ( Z_2REMOTEPARTICIPANTCALLS INTEGER, Z_4REMOTEPARTICIPANTHANDLES INTEGER, PRIMARY KEY (Z_2REMOTEPARTICIPANTCALLS, Z_4REMOTEPARTICIPANTHANDLES) );
      CREATE TABLE Z_METADATA (Z_VERSION INTEGER PRIMARY KEY, Z_UUID VARCHAR(255), Z_PLIST BLOB);
      CREATE TABLE Z_MODELCACHE (Z_CONTENT BLOB);
      CREATE TABLE Z_PRIMARYKEY (Z_ENT INTEGER PRIMARY KEY, Z_NAME VARCHAR, Z_SUPER INTEGER, Z_MAX INTEGER);
      INSERT INTO Z_PRIMARYKEY VALUES (1, 'CallDBProperties', 0, 0), (2, 'CallRecord', 0, 0), (3, 'EmergencyMediaItem', 0, 0), (4, 'Handle', 0, 0), (5, 'SaintDavidsCounts', 0, 0);
    `);
  }

  insert(table: string, row: Record<string, SQLInputValue>): void {
    const columns = Object.keys(row);
    this.#database
      .prepare(
        `INSERT INTO ${table} (${columns.join(', ')}) VALUES (${columns.map(() => '?').join(', ')})`,
      )
      .run(...Object.values(row));
  }

  exec(sql: string): void {
    this.#database.exec(sql);
  }

  [Symbol.dispose](): void {
    this.#database.close();
  }
}

// Core Data stores dates as seconds since 2001-01-01.
const coreData = (iso: string) => Date.parse(iso) / 1000 - 978307200;
const uuidBytes = (hex: string) => Uint8Array.fromHex(hex);

// Five calls: an answered outgoing phone call with a distinct value in every
// column, an incoming group FaceTime video call with media shared during it, a
// missed call from a withheld number, a call of a type this reader does not
// know, and an outgoing FaceTime audio call; plus a media item and a count that
// name no call.
function callHistoryFixture(path: string): void {
  using store = new ScratchCallHistory(path);
  store.insert('ZHANDLE', {
    Z_PK: 1,
    Z_ENT: 4,
    ZTYPE: 2,
    ZVALUE: '+1 (555) 010-0100',
    ZNORMALIZEDVALUE: '+15550100100',
  });
  store.insert('ZCALLRECORD', {
    Z_PK: 1,
    Z_ENT: 2,
    ZUNIQUE_ID: 'CALL-PHONE',
    // A Core Data date carries microseconds.
    ZDATE: coreData('2026-09-01T10:00:00.250Z') + 0.000123,
    ZDURATION: 125.5,
    ZSERVICE_PROVIDER: 'com.apple.Telephony',
    ZCALLTYPE: 1,
    ZCALL_CATEGORY: 1,
    ZORIGINATED: 1,
    ZANSWERED: 1,
    ZREAD: 1,
    ZHASMESSAGE: 0,
    ZADDRESS: '+1 (555) 010-0100',
    ZNAME: 'Grace Hopper',
    ZLOCATION: 'Arlington, VA',
    ZISO_COUNTRY_CODE: 'us',
    ZHANDLE_TYPE: 2,
    ZNUMBER_AVAILABILITY: 4,
    ZDISCONNECTED_CAUSE: 1,
    ZFILTERED_OUT_REASON: 6,
    ZBLOCKEDBYEXTENSION: 'com.example.blocker',
    ZBLOCKEDBYEXTENSIONNAME: 'Example Blocker',
    ZIDENTITYEXTENSION: 'com.example.callerid',
    ZCALLDIRECTORYIDENTITYTYPE: 3,
    ZJUNKCONFIDENCE: 7,
    ZJUNKIDENTIFICATIONCATEGORY: 'Sales',
    ZVERIFICATIONSTATUS: 8,
    ZCOMMUNICATIONTRUSTSCORE: 5,
    ZAUTOANSWEREDREASON: 2,
    ZSCREENSHARINGTYPE: 9,
    ZORIGINATINGUITYPE: 45,
    ZORIGINATINGDEVICENAME: 'Test iPhone',
    ZFACE_TIME_DATA: 5489619075,
    ZWASEMERGENCYCALL: 0,
    ZUSEDEMERGENCYVIDEOSTREAMING: 1,
    ZDIDENABLETRANSLATION: 1,
    ZNEEDEDSCANNOUNCEMENT: 0,
    ZCONVERSATIONID: uuidBytes('aaaaaaaa000000000000000000000001'),
    ZLOCALPARTICIPANTUUID: uuidBytes('bbbbbbbb000000000000000000000002'),
    ZOUTGOINGLOCALPARTICIPANTUUID: uuidBytes(
      'cccccccc000000000000000000000003',
    ),
    ZPARTICIPANTGROUPUUID: uuidBytes('dddddddd000000000000000000000004'),
    ZREMINDERUUID: uuidBytes('eeeeeeee000000000000000000000005'),
    ZIMAGEURL: 'https://example.com/grace.png',
    ZSAINT_DAVIDS_1: 11,
    ZSAINT_DAVIDS_2: 'twelve',
  });
  store.insert('Z_2REMOTEPARTICIPANTHANDLES', {
    Z_2REMOTEPARTICIPANTCALLS: 1,
    Z_4REMOTEPARTICIPANTHANDLES: 1,
  });
  // The initiator and each remote participant get their own handle rows.
  for (const [pk, value] of [
    [2, 'ada@example.com'],
    [3, 'ada@example.com'],
    [4, 'alan@example.com'],
    [5, 'grace@example.com'],
  ] as const)
    store.insert('ZHANDLE', {
      Z_PK: pk,
      Z_ENT: 4,
      ZTYPE: 3,
      ZVALUE: value,
      ZNORMALIZEDVALUE: value,
    });
  store.insert('ZCALLRECORD', {
    Z_PK: 2,
    Z_ENT: 2,
    ZUNIQUE_ID: 'CALL-GROUP',
    ZDATE: coreData('2026-09-05T18:30:00.000Z'),
    ZDURATION: 600,
    ZSERVICE_PROVIDER: 'com.apple.FaceTime',
    ZCALLTYPE: 8,
    ZCALL_CATEGORY: 2,
    ZORIGINATED: 0,
    ZANSWERED: 1,
    ZREAD: 1,
    ZHANDLE_TYPE: 3,
    ZINITIATOR: 2,
    ZCONVERSATIONID: uuidBytes('0123456789abcdef0123456789abcdef'),
    ZPARTICIPANTGROUPUUID: uuidBytes('fedcba9876543210fedcba9876543210'),
  });
  for (const handle of [3, 4, 5])
    store.insert('Z_2REMOTEPARTICIPANTHANDLES', {
      Z_2REMOTEPARTICIPANTCALLS: 2,
      Z_4REMOTEPARTICIPANTHANDLES: handle,
    });
  store.insert('ZEMERGENCYMEDIAITEM', {
    Z_PK: 1,
    Z_ENT: 3,
    ZEMERGENCYMEDIATYPE: 1,
    ZUPLOADEDFORCALL: 2,
    ZASSETID: 'ASSET-1',
  });
  store.insert('ZEMERGENCYMEDIAITEM', {
    Z_PK: 2,
    Z_ENT: 3,
    ZEMERGENCYMEDIATYPE: 2,
    ZASSETID: 'ASSET-2',
  });
  store.insert('ZCALLRECORD', {
    Z_PK: 3,
    Z_ENT: 2,
    ZUNIQUE_ID: 'CALL-WITHHELD',
    ZDATE: coreData('2026-09-10T08:00:00.000Z'),
    ZDURATION: 0,
    ZSERVICE_PROVIDER: 'com.apple.Telephony',
    ZCALLTYPE: 1,
    ZCALL_CATEGORY: 1,
    ZORIGINATED: 0,
    ZANSWERED: 0,
    ZREAD: 0,
    ZNUMBER_AVAILABILITY: 1,
  });
  store.insert('ZCALLRECORD', {
    Z_PK: 4,
    Z_ENT: 2,
    ZUNIQUE_ID: 'CALL-NEW-KIND',
    ZDATE: coreData('2026-09-12T12:00:00.000Z'),
    ZCALLTYPE: 64,
    ZCALL_CATEGORY: 3,
  });
  store.insert('ZCALLRECORD', {
    Z_PK: 6,
    Z_ENT: 2,
    ZUNIQUE_ID: 'CALL-FACETIME-AUDIO',
    ZDATE: coreData('2026-09-15T20:00:00.000Z'),
    ZDURATION: 30,
    ZSERVICE_PROVIDER: 'com.apple.FaceTime',
    ZCALLTYPE: 16,
    ZCALL_CATEGORY: 1,
    ZORIGINATED: 1,
    ZANSWERED: 1,
    ZREAD: 1,
  });
  store.insert('ZSAINTDAVIDSCOUNTS', {
    Z_PK: 1,
    Z_ENT: 5,
    ZCALL: 1,
    ZTYPE: 4,
    ZCOUNT: 2,
  });
  store.insert('ZSAINTDAVIDSCOUNTS', {
    Z_PK: 2,
    Z_ENT: 5,
    ZTYPE: 7,
    ZCOUNT: 1,
  });
  store.insert('ZCALLDBPROPERTIES', {
    Z_PK: 1,
    Z_ENT: 1,
    ZTIMER_ALL: 0,
    ZTIMER_INCOMING: 3600,
    ZTIMER_OUTGOING: 7200,
    ZTIMER_LAST: 125.5,
    ZTIMER_LIFETIME: 10800,
  });
}

function rows(path: string, sql: string) {
  using db = open(path, { readOnly: true });
  return db
    .prepare(sql)
    .all()
    .map((row) => ({ ...row }));
}

async function pipeline(
  source: AppleCallHistorySource,
  directory: string,
  clock: PipelineClock,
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
    clock,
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

const counts = (results: readonly CopyResult<Target>[]) =>
  Object.fromEntries(
    results.map(({ copy, count, deleted }) => [
      copy.from.name,
      { count, deleted },
    ]),
  );

const unchanged = {
  calls: { count: 0, deleted: 0 },
  callParticipants: { count: 0, deleted: 0 },
  callTimers: { count: 0, deleted: 0 },
  emergencyMediaItems: { count: 0, deleted: 0 },
  saintDavidsCounts: { count: 0, deleted: 0 },
};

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

test('every Call History stream loads the store decoded, and a second run writes nothing', async (t) => {
  await using dir = await new TemporaryFiles().directory('elt-calls-');
  const path = join(dir.path, 'CallHistory.storedata');
  callHistoryFixture(path);
  const source = new AppleCallHistorySource({ path });
  const run = await pipeline(source, dir.path, globalThis, t.signal);
  const out = join(dir.path, 'out.sqlite');

  await run.run();
  const second = await run.run();

  const columns = Object.keys(source.calls.jsonSchema.properties ?? {})
    .map((column) => `"${column}"`)
    .join(', ');
  assert.deepEqual(
    rows(out, `SELECT ${columns} FROM calls WHERE id = 'CALL-PHONE'`),
    [
      {
        id: 'CALL-PHONE',
        startedAt: '2026-09-01T10:00:00.250123Z',
        duration: 125.5,
        serviceProvider: 'com.apple.Telephony',
        kind: 'phone',
        kindCode: 1,
        category: 'audio',
        categoryCode: 1,
        outgoing: 1,
        answered: 1,
        read: 1,
        hasMessage: 0,
        address: '+1 (555) 010-0100',
        name: 'Grace Hopper',
        location: 'Arlington, VA',
        isoCountryCode: 'us',
        handleType: 2,
        initiatorType: null,
        initiatorValue: null,
        initiatorNormalizedValue: null,
        numberAvailability: 4,
        disconnectedCause: 1,
        filteredOutReason: 6,
        blockedByExtension: 'com.example.blocker',
        blockedByExtensionName: 'Example Blocker',
        identityExtension: 'com.example.callerid',
        callDirectoryIdentityType: 3,
        junkConfidence: 7,
        junkIdentificationCategory: 'Sales',
        verificationStatus: 8,
        communicationTrustScore: 5,
        autoAnsweredReason: 2,
        screenSharingType: 9,
        originatingUIType: 45,
        originatingDeviceName: 'Test iPhone',
        faceTimeData: 5489619075,
        wasEmergencyCall: 0,
        usedEmergencyVideoStreaming: 1,
        didEnableTranslation: 1,
        neededSCAnnouncement: 0,
        conversationId: 'AAAAAAAA-0000-0000-0000-000000000001',
        localParticipantUuid: 'BBBBBBBB-0000-0000-0000-000000000002',
        outgoingLocalParticipantUuid: 'CCCCCCCC-0000-0000-0000-000000000003',
        participantGroupUuid: 'DDDDDDDD-0000-0000-0000-000000000004',
        reminderUuid: 'EEEEEEEE-0000-0000-0000-000000000005',
        imageUrl: 'https://example.com/grace.png',
        saintDavids1: 11,
        saintDavids2: 'twelve',
      },
    ],
  );
  assert.deepEqual(
    rows(
      out,
      `SELECT id, startedAt, duration, serviceProvider, kind, kindCode, category,
              categoryCode, outgoing, answered, read, hasMessage, address, name,
              location, isoCountryCode, handleType, initiatorType, initiatorValue,
              initiatorNormalizedValue, numberAvailability, disconnectedCause,
              originatingDeviceName, conversationId, participantGroupUuid
       FROM calls WHERE id != 'CALL-PHONE' ORDER BY startedAt`,
    ),
    [
      {
        id: 'CALL-GROUP',
        startedAt: '2026-09-05T18:30:00.000000Z',
        duration: 600,
        serviceProvider: 'com.apple.FaceTime',
        kind: 'faceTimeVideo',
        kindCode: 8,
        category: 'video',
        categoryCode: 2,
        outgoing: 0,
        answered: 1,
        read: 1,
        hasMessage: null,
        address: null,
        name: null,
        location: null,
        isoCountryCode: null,
        handleType: 3,
        initiatorType: 3,
        initiatorValue: 'ada@example.com',
        initiatorNormalizedValue: 'ada@example.com',
        numberAvailability: null,
        disconnectedCause: null,
        originatingDeviceName: null,
        conversationId: '01234567-89AB-CDEF-0123-456789ABCDEF',
        participantGroupUuid: 'FEDCBA98-7654-3210-FEDC-BA9876543210',
      },
      {
        id: 'CALL-WITHHELD',
        startedAt: '2026-09-10T08:00:00.000000Z',
        duration: 0,
        serviceProvider: 'com.apple.Telephony',
        kind: 'phone',
        kindCode: 1,
        category: 'audio',
        categoryCode: 1,
        outgoing: 0,
        answered: 0,
        read: 0,
        hasMessage: null,
        address: null,
        name: null,
        location: null,
        isoCountryCode: null,
        handleType: null,
        initiatorType: null,
        initiatorValue: null,
        initiatorNormalizedValue: null,
        numberAvailability: 1,
        disconnectedCause: null,
        originatingDeviceName: null,
        conversationId: null,
        participantGroupUuid: null,
      },
      {
        id: 'CALL-NEW-KIND',
        startedAt: '2026-09-12T12:00:00.000000Z',
        duration: null,
        serviceProvider: null,
        kind: null,
        kindCode: 64,
        category: null,
        categoryCode: 3,
        outgoing: null,
        answered: null,
        read: null,
        hasMessage: null,
        address: null,
        name: null,
        location: null,
        isoCountryCode: null,
        handleType: null,
        initiatorType: null,
        initiatorValue: null,
        initiatorNormalizedValue: null,
        numberAvailability: null,
        disconnectedCause: null,
        originatingDeviceName: null,
        conversationId: null,
        participantGroupUuid: null,
      },
      {
        id: 'CALL-FACETIME-AUDIO',
        startedAt: '2026-09-15T20:00:00.000000Z',
        duration: 30,
        serviceProvider: 'com.apple.FaceTime',
        kind: 'faceTimeAudio',
        kindCode: 16,
        category: 'audio',
        categoryCode: 1,
        outgoing: 1,
        answered: 1,
        read: 1,
        hasMessage: null,
        address: null,
        name: null,
        location: null,
        isoCountryCode: null,
        handleType: null,
        initiatorType: null,
        initiatorValue: null,
        initiatorNormalizedValue: null,
        numberAvailability: null,
        disconnectedCause: null,
        originatingDeviceName: null,
        conversationId: null,
        participantGroupUuid: null,
      },
    ],
  );
  assert.deepEqual(
    rows(
      out,
      'SELECT callId, type, value, normalizedValue FROM callParticipants ORDER BY callId, value',
    ),
    [
      {
        callId: 'CALL-GROUP',
        type: 3,
        value: 'ada@example.com',
        normalizedValue: 'ada@example.com',
      },
      {
        callId: 'CALL-GROUP',
        type: 3,
        value: 'alan@example.com',
        normalizedValue: 'alan@example.com',
      },
      {
        callId: 'CALL-GROUP',
        type: 3,
        value: 'grace@example.com',
        normalizedValue: 'grace@example.com',
      },
      {
        callId: 'CALL-PHONE',
        type: 2,
        value: '+1 (555) 010-0100',
        normalizedValue: '+15550100100',
      },
    ],
  );
  assert.deepEqual(
    rows(
      out,
      'SELECT id, "all", incoming, outgoing, last, lifetime FROM callTimers',
    ),
    [
      {
        id: 1,
        all: 0,
        incoming: 3600,
        outgoing: 7200,
        last: 125.5,
        lifetime: 10800,
      },
    ],
  );
  assert.deepEqual(
    rows(
      out,
      'SELECT id, callId, mediaType, assetId FROM emergencyMediaItems ORDER BY id',
    ),
    [
      { id: 1, callId: 'CALL-GROUP', mediaType: 1, assetId: 'ASSET-1' },
      { id: 2, callId: null, mediaType: 2, assetId: 'ASSET-2' },
    ],
  );
  assert.deepEqual(
    rows(
      out,
      'SELECT id, callId, type, count FROM saintDavidsCounts ORDER BY id',
    ),
    [
      { id: 1, callId: 'CALL-PHONE', type: 4, count: 2 },
      { id: 2, callId: null, type: 7, count: 1 },
    ],
  );
  assert.deepEqual(counts(second), unchanged);
});

test('two handle rows with one value on a call load as two participants, each with its own handle id', async (t) => {
  await using dir = await new TemporaryFiles().directory('elt-calls-');
  const path = join(dir.path, 'CallHistory.storedata');
  callHistoryFixture(path);
  {
    using store = open(path);
    store.exec(`
      INSERT INTO ZHANDLE (Z_PK, Z_ENT, ZTYPE, ZVALUE, ZNORMALIZEDVALUE) VALUES (6, 4, 2, '+1 (555) 010-0100', '+15550100100');
      INSERT INTO Z_2REMOTEPARTICIPANTHANDLES VALUES (1, 6);
    `);
  }
  const run = await pipeline(
    new AppleCallHistorySource({ path }),
    dir.path,
    globalThis,
    t.signal,
  );
  const out = join(dir.path, 'out.sqlite');

  await run.run();
  const second = await run.run();

  assert.deepEqual(
    rows(
      out,
      "SELECT callId, value FROM callParticipants WHERE callId = 'CALL-PHONE'",
    ),
    [
      { callId: 'CALL-PHONE', value: '+1 (555) 010-0100' },
      { callId: 'CALL-PHONE', value: '+1 (555) 010-0100' },
    ],
  );
  assert.deepEqual(
    rows(
      out,
      "SELECT handleId FROM callParticipants WHERE callId = 'CALL-PHONE' ORDER BY handleId",
    ),
    [{ handleId: 1 }, { handleId: 6 }],
  );
  assert.deepEqual(counts(second), unchanged);
});

test('a call deleted as Core Data deletes it removes its rows, and edited records update in place', async (t) => {
  await using dir = await new TemporaryFiles().directory('elt-calls-');
  const path = join(dir.path, 'CallHistory.storedata');
  callHistoryFixture(path);
  const run = await pipeline(
    new AppleCallHistorySource({ path }),
    dir.path,
    globalThis,
    t.signal,
  );
  const out = join(dir.path, 'out.sqlite');
  await run.run();
  {
    // CallRecord cascades to its participant handles and emergency media and
    // nullifies its initiator, whose handle row stays.
    using store = open(path);
    store.exec(`
      DELETE FROM ZHANDLE WHERE Z_PK IN (SELECT Z_4REMOTEPARTICIPANTHANDLES FROM Z_2REMOTEPARTICIPANTHANDLES WHERE Z_2REMOTEPARTICIPANTCALLS = 2);
      DELETE FROM Z_2REMOTEPARTICIPANTHANDLES WHERE Z_2REMOTEPARTICIPANTCALLS = 2;
      DELETE FROM ZEMERGENCYMEDIAITEM WHERE ZUPLOADEDFORCALL = 2;
      DELETE FROM ZCALLRECORD WHERE Z_PK = 2;
      UPDATE ZCALLRECORD SET ZREAD = 1 WHERE ZUNIQUE_ID = 'CALL-WITHHELD';
      UPDATE ZCALLDBPROPERTIES SET ZTIMER_LIFETIME = 10900, ZTIMER_LAST = 100;
    `);
  }

  const changed = await run.run();

  assert.deepEqual(counts(changed), {
    calls: { count: 1, deleted: 1 },
    callParticipants: { count: 0, deleted: 3 },
    callTimers: { count: 1, deleted: 0 },
    emergencyMediaItems: { count: 0, deleted: 1 },
    saintDavidsCounts: { count: 0, deleted: 0 },
  });
  assert.deepEqual(rows(out, 'SELECT id, read FROM calls ORDER BY id'), [
    { id: 'CALL-FACETIME-AUDIO', read: 1 },
    { id: 'CALL-NEW-KIND', read: null },
    { id: 'CALL-PHONE', read: 1 },
    { id: 'CALL-WITHHELD', read: 1 },
  ]);
  assert.deepEqual(rows(out, 'SELECT callId FROM callParticipants'), [
    { callId: 'CALL-PHONE' },
  ]);
  assert.deepEqual(rows(out, 'SELECT id FROM emergencyMediaItems'), [
    { id: 2 },
  ]);
  assert.deepEqual(rows(out, 'SELECT last, lifetime FROM callTimers'), [
    { last: 100, lifetime: 10900 },
  ]);
});

test('a date range loads the calls that started in it and only their records', async (t) => {
  await using dir = await new TemporaryFiles().directory('elt-calls-');
  const path = join(dir.path, 'CallHistory.storedata');
  callHistoryFixture(path);
  const scope: ImportScope = {
    startAt: '2026-09-05T18:30:00.000Z',
    endAt: '2026-09-10T08:00:00.000Z',
  };
  const source = new AppleCallHistorySource({ path, scope });
  const out = join(dir.path, 'out.sqlite');

  await (await pipeline(source, dir.path, globalThis, t.signal)).run();

  assert.deepEqual(rows(out, 'SELECT id FROM calls'), [{ id: 'CALL-GROUP' }]);
  assert.deepEqual(rows(out, 'SELECT DISTINCT callId FROM callParticipants'), [
    { callId: 'CALL-GROUP' },
  ]);
  assert.equal(
    rows(out, 'SELECT count(*) AS n FROM callParticipants')[0]?.n,
    3,
  );
  assert.deepEqual(
    rows(out, 'SELECT id, callId FROM emergencyMediaItems ORDER BY id'),
    [
      { id: 1, callId: 'CALL-GROUP' },
      { id: 2, callId: null },
    ],
  );
  assert.deepEqual(rows(out, 'SELECT id, callId FROM saintDavidsCounts'), [
    { id: 2, callId: null },
  ]);
  assert.equal(rows(out, 'SELECT count(*) AS n FROM callTimers')[0]?.n, 1);
  assert.deepEqual(source.coverage(source.calls).selection, scope);
});

test('a one-millisecond range selects the call that started within it, to the microsecond', async (t) => {
  await using dir = await new TemporaryFiles().directory('elt-calls-');
  const path = join(dir.path, 'CallHistory.storedata');
  callHistoryFixture(path);
  // CALL-PHONE started at 10:00:00.250123.
  const source = new AppleCallHistorySource({
    path,
    scope: {
      startAt: '2026-09-01T10:00:00.250Z',
      endAt: '2026-09-01T10:00:00.251Z',
    },
  });
  const out = join(dir.path, 'out.sqlite');

  await (await pipeline(source, dir.path, globalThis, t.signal)).run();

  assert.deepEqual(rows(out, 'SELECT id, startedAt FROM calls'), [
    { id: 'CALL-PHONE', startedAt: '2026-09-01T10:00:00.250123Z' },
  ]);
});

test('participants load whatever entity numbers this macOS gives the join table', async (t) => {
  await using dir = await new TemporaryFiles().directory('elt-calls-');
  const path = join(dir.path, 'CallHistory.storedata');
  callHistoryFixture(path);
  {
    // Core Data names the join table after entity numbers that change
    // between model versions.
    using store = open(path);
    store.exec(`
      ALTER TABLE Z_2REMOTEPARTICIPANTHANDLES RENAME TO Z_7REMOTEPARTICIPANTHANDLES;
      ALTER TABLE Z_7REMOTEPARTICIPANTHANDLES RENAME COLUMN Z_2REMOTEPARTICIPANTCALLS TO Z_7REMOTEPARTICIPANTCALLS;
      ALTER TABLE Z_7REMOTEPARTICIPANTHANDLES RENAME COLUMN Z_4REMOTEPARTICIPANTHANDLES TO Z_9REMOTEPARTICIPANTHANDLES;
    `);
  }
  const out = join(dir.path, 'out.sqlite');

  await (
    await pipeline(
      new AppleCallHistorySource({ path }),
      dir.path,
      globalThis,
      t.signal,
    )
  ).run();

  assert.deepEqual(
    rows(
      out,
      'SELECT callId, value FROM callParticipants ORDER BY callId, value',
    ),
    [
      { callId: 'CALL-GROUP', value: 'ada@example.com' },
      { callId: 'CALL-GROUP', value: 'alan@example.com' },
      { callId: 'CALL-GROUP', value: 'grace@example.com' },
      { callId: 'CALL-PHONE', value: '+1 (555) 010-0100' },
    ],
  );
});

test('a store without the participant join table fails the participants stream by name while the others load', async (t) => {
  await using dir = await new TemporaryFiles().directory('elt-calls-');
  const path = join(dir.path, 'CallHistory.storedata');
  callHistoryFixture(path);
  {
    using store = open(path);
    store.exec('DROP TABLE Z_2REMOTEPARTICIPANTHANDLES');
  }
  const out = join(dir.path, 'out.sqlite');

  await assert.rejects(
    (
      await pipeline(
        new AppleCallHistorySource({ path }),
        dir.path,
        globalThis,
        t.signal,
      )
    ).run(),
    (error) => {
      assert.ok(error instanceof PipelineError);
      assert.equal(error.errors.length, 1);
      const cause: unknown = error.errors[0];
      assert.ok(cause instanceof CallHistorySchemaError);
      assert.match(cause.message, /Z_\*REMOTEPARTICIPANTHANDLES/);
      return true;
    },
  );

  assert.equal(rows(out, 'SELECT count(*) AS n FROM calls')[0]?.n, 5);
});

test('a store that stops being readable fails every stream, naming Full Disk Access, and keeps what loaded', async (t) => {
  await using dir = await new TemporaryFiles().directory('elt-calls-');
  const path = join(dir.path, 'CallHistory.storedata');
  callHistoryFixture(path);
  const run = await pipeline(
    new AppleCallHistorySource({ path }),
    dir.path,
    globalThis,
    t.signal,
  );
  const out = join(dir.path, 'out.sqlite');
  await run.run();
  // chmod stands in for macOS withdrawing Full Disk Access: SQLite reports
  // CANTOPEN (14) for chmod and for a privacy denial alike.
  await chmod(path, 0o000);

  try {
    await assert.rejects(run.run(), (error) => {
      assert.ok(error instanceof PipelineError);
      assert.equal(error.errors.length, 5);
      assert.deepEqual(
        error.errors.filter(
          (cause: unknown) =>
            !(cause instanceof StoreUnavailableError) ||
            !cause.message.includes('Full Disk Access') ||
            !cause.message.includes(path),
        ),
        [],
      );
      assert.deepEqual(failureTypes(error), ['config']);
      return true;
    });
  } finally {
    await chmod(path, 0o644);
  }

  assert.equal(rows(out, 'SELECT count(*) AS n FROM calls')[0]?.n, 5);
  assert.deepEqual(counts(await run.run()), unchanged);
});

test('a store missing a column this reader reads fails every stream by name and keeps what loaded', async (t) => {
  await using dir = await new TemporaryFiles().directory('elt-calls-');
  const path = join(dir.path, 'CallHistory.storedata');
  callHistoryFixture(path);
  const run = await pipeline(
    new AppleCallHistorySource({ path }),
    dir.path,
    globalThis,
    t.signal,
  );
  const out = join(dir.path, 'out.sqlite');
  await run.run();
  {
    using store = open(path);
    store.exec('ALTER TABLE ZCALLRECORD DROP COLUMN ZDURATION');
  }

  await assert.rejects(run.run(), (error) => {
    assert.ok(error instanceof PipelineError);
    assert.equal(error.errors.length, 5);
    assert.deepEqual(
      error.errors.filter(
        (cause: unknown) =>
          !Error.isError(cause) ||
          cause.name !== 'MissingColumnsError' ||
          !cause.message.includes('ZCALLRECORD.ZDURATION'),
      ),
      [],
    );
    return true;
  });

  assert.equal(rows(out, 'SELECT count(*) AS n FROM calls')[0]?.n, 5);
  assert.equal(
    rows(out, 'SELECT count(*) AS n FROM callParticipants')[0]?.n,
    4,
  );
});

test('a Call History watch loads each commit while callhistoryd keeps its store open', async (t) => {
  await using dir = await new TemporaryFiles().directory('elt-calls-');
  const path = join(dir.path, 'CallHistory.storedata');
  callHistoryFixture(path);
  const clock = createClock();
  const run = await pipeline(
    new AppleCallHistorySource({ path }),
    dir.path,
    clock,
    t.signal,
  );
  // callhistoryd holds its connection, and so its WAL, open the whole time.
  using callhistoryd = open(path);
  const controller = new AbortController();
  const passes = run.watch({
    // A batch that never comes ends the watch, so the assertion fails.
    signal: AbortSignal.any([controller.signal, t.signal]),
  });

  // The first check loads the store.
  const first = await passes.next();
  callhistoryd.exec(`
    INSERT INTO ZHANDLE (Z_PK, Z_ENT, ZTYPE, ZVALUE) VALUES (7, 4, 2, '+15550100200');
    INSERT INTO ZCALLRECORD (Z_PK, Z_ENT, ZUNIQUE_ID, ZDATE, ZCALLTYPE) VALUES (5, 2, 'CALL-NEW', ${coreData('2026-10-06T09:00:00.000Z')}, 1);
    INSERT INTO Z_2REMOTEPARTICIPANTHANDLES VALUES (5, 7);
  `);
  // The next one-second poll sees the commit.
  const loading = passes.next();
  // The poll is due once the watch waits for it.
  await waitFor(() => assert.ok(clock.countTimers() > 0), {
    signal: t.signal,
    interval: 1,
  });
  await clock.tickAsync(1000);
  const second = await loading;
  assert.equal(second.done, false, 'the poll after the commit loads it');
  // Past the poll after it, nothing changed: no pass comes before the stop.
  const after = passes.next();
  await waitFor(() => assert.ok(clock.countTimers() > 0), {
    signal: t.signal,
    interval: 1,
  });
  await clock.tickAsync(1500);
  // The window's poll was read: the watch waits for the next one.
  await waitFor(() => assert.ok(clock.countTimers() > 0), {
    signal: t.signal,
    interval: 1,
  });
  controller.abort();

  assert.deepEqual(
    [first, second].map(
      (pass) =>
        pass.done !== true &&
        pass.value.kind === 'pass' &&
        counts(pass.value.outcomes),
    ),
    [
      {
        calls: { count: 5, deleted: 0 },
        callParticipants: { count: 4, deleted: 0 },
        callTimers: { count: 1, deleted: 0 },
        emergencyMediaItems: { count: 2, deleted: 0 },
        saintDavidsCounts: { count: 2, deleted: 0 },
      },
      {
        ...unchanged,
        calls: { count: 1, deleted: 0 },
        callParticipants: { count: 1, deleted: 0 },
      },
    ],
  );
  assert.deepEqual(await after, { done: true, value: undefined });
});

test('this Mac’s call history loads every stream, one row per stored record', async (t) => {
  if (process.platform !== 'darwin') {
    t.skip('Call History requires macOS');
    return;
  }
  // Call History reads the store as macOS 27 lays it out. An older macOS,
  // such as the macOS 26 of GitHub's runners (CI run 44391479307), lacks
  // columns the source reads and fails with MissingColumnsError, so this
  // check of the real store runs on macOS 27 or later.
  const macOS = Number(
    execFileSync('/usr/bin/sw_vers', ['-productVersion'], {
      encoding: 'utf8',
    }).split('.')[0],
  );
  if (macOS < 27) {
    t.skip(
      `Call History reads the store of macOS 27, and this Mac runs macOS ${macOS}`,
    );
    return;
  }
  await using dir = await new TemporaryFiles().directory('elt-calls-live-');
  const out = join(dir.path, 'out.sqlite');

  try {
    await (
      await pipeline(
        new AppleCallHistorySource({ path: callHistoryStorePath(homedir()) }),
        dir.path,
        globalThis,
        t.signal,
      )
    ).run();
  } catch (error) {
    if (
      error instanceof PipelineError &&
      error.errors.every((cause) => cause instanceof StoreUnavailableError)
    ) {
      t.skip('no Full Disk Access to the call history store');
      return;
    }
    throw error;
  }

  // Counted, never printed: these are the user's own calls.
  const stored = (sql: string) =>
    Number(rows(callHistoryStorePath(homedir()), sql)[0]?.n);
  const loaded = (sql: string) => Number(rows(out, sql)[0]?.n);
  assert.equal(
    loaded('SELECT count(*) AS n FROM calls'),
    stored('SELECT count(*) AS n FROM ZCALLRECORD'),
  );
  // The join table's name is this macOS version's (Z_2…).
  assert.equal(
    loaded('SELECT count(*) AS n FROM callParticipants'),
    stored('SELECT count(*) AS n FROM Z_2REMOTEPARTICIPANTHANDLES'),
  );
  assert.equal(
    loaded('SELECT count(*) AS n FROM callTimers'),
    stored('SELECT count(*) AS n FROM ZCALLDBPROPERTIES'),
  );
  assert.equal(
    loaded('SELECT count(*) AS n FROM emergencyMediaItems'),
    stored('SELECT count(*) AS n FROM ZEMERGENCYMEDIAITEM'),
  );
  assert.equal(
    loaded('SELECT count(*) AS n FROM saintDavidsCounts'),
    stored('SELECT count(*) AS n FROM ZSAINTDAVIDSCOUNTS'),
  );
  // Every call type and category on this Mac is one the reader knows.
  assert.equal(
    loaded(
      'SELECT count(*) AS n FROM calls WHERE (kindCode IS NOT NULL AND kind IS NULL) OR (categoryCode IS NOT NULL AND category IS NULL)',
    ),
    0,
  );
});

test('a Call History watch keeps every stream current while callhistoryd changes nothing', async (t) => {
  await using dir = await new TemporaryFiles().directory('elt-calls-current-');
  const store = join(dir.path, 'CallHistory.storedata');
  callHistoryFixture(store);
  const source = new AppleCallHistorySource({ path: store });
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

test('a Call History pass over a large store holds one call at a time, so it loads in a small heap', async () => {
  await using dir = await new TemporaryFiles().directory('elt-calls-large-');
  const path = join(dir.path, 'CallHistory.storedata');
  // The file's tests run at the same time in one process, so the work that
  // takes long runs in asynchronous children and the tests beside this one
  // keep their event loop: one writes the 60,000 calls into the schema, one
  // runs the pass. A child that fails rejects with what it wrote.
  const command: CustomPromisifyLegacy<typeof execFileCallback.__promisify__> =
    execFileCallback;
  const execFile = promisify(command);
  new ScratchCallHistory(path)[Symbol.dispose]();
  await execFile(
    process.execPath,
    [
      '--input-type=module',
      '-e',
      "const { DatabaseSync } = await import('node:sqlite'); const store = new DatabaseSync(process.env.STORE); store.exec(process.env.CALLS); store.close();",
    ],
    {
      env: {
        ...process.env,
        STORE: path,
        CALLS: `
      WITH RECURSIVE call(n) AS (
        SELECT 1 UNION ALL SELECT n + 1 FROM call WHERE n < 60000
      )
      INSERT INTO ZHANDLE (Z_PK, Z_ENT, ZTYPE, ZVALUE, ZNORMALIZEDVALUE)
        SELECT n, 4, 2, '+1 555 ' || n, '+1555' || n || hex(randomblob(512)) FROM call;
      WITH RECURSIVE call(n) AS (
        SELECT 1 UNION ALL SELECT n + 1 FROM call WHERE n < 60000
      )
      INSERT INTO ZCALLRECORD (Z_PK, Z_ENT, ZUNIQUE_ID, ZDATE, ZDURATION, ZSERVICE_PROVIDER, ZCALLTYPE, ZCALL_CATEGORY, ZORIGINATED, ZANSWERED, ZADDRESS, ZNAME, ZLOCATION, ZCONVERSATIONID)
        SELECT n, 2, 'CALL-' || n, 780000000 + n, n % 600, 'com.apple.Telephony', 1, 1, n % 2, 1, '+1 555 ' || n, 'caller ' || n || ' ' || hex(randomblob(40)), 'location ' || hex(randomblob(20)), randomblob(16)
        FROM call;
      INSERT INTO Z_2REMOTEPARTICIPANTHANDLES (Z_2REMOTEPARTICIPANTCALLS, Z_4REMOTEPARTICIPANTHANDLES)
        SELECT Z_PK, Z_PK FROM ZCALLRECORD;
    `,
      },
    },
  );
  // The import as a host runs it, in a process whose heap is far smaller
  // than the store: a pass that holds every call, or every record it keeps,
  // at once runs out of it. Each handle's normalized value carries 1 KB, kept
  // out of the primary key so the snapshot's per-key state stays small.
  // Measured old-space needs: a pass that reads a call at a time, about
  // 26 MB; one whose participants read loads every row at once, about 108 MB;
  // one that loads every read at once, over 270 MB. The cap of 64 leaves over
  // 35 MB on each side. The process loads the built source from this
  // package's folder, where its dependencies resolve.
  const pass = `
    const { SemaphoreSlim } = await import('@zukhruf/async');
    const { Connection, Copy, Pipeline } = await import('@eltjs/elt');
    const { SQLiteDestination, SQLiteSyncHistory, warehouse } = await import('@eltjs/elt-sqlite');
    const { open } = await import('@zukhruf/sqlite-open');
    const { AppleCallHistorySource } = await import(process.env.SOURCE);
    const source = new AppleCallHistorySource({ path: process.env.STORE });
    const destination = new SQLiteDestination({ path: process.env.OUT + '/data.sqlite' });
    { using database = open(destination.path); warehouse.apply(database, { rows: 'keep' }); }
    const { streams } = await source.discover({ signal: AbortSignal.timeout(60_000) });
    const history = new SQLiteSyncHistory();
    await new Pipeline({ admission: new SemaphoreSlim(1), clock: globalThis,
      history,
      connections: [
        new Connection({
          name: 'calls',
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

  // V8 names a heap limit it reached in the first lines it writes.
  await execFile(
    process.execPath,
    ['--max-old-space-size=64', '--input-type=module', '-e', pass],
    {
      // The package's own folder, where its dependencies resolve.
      cwd: join(import.meta.dirname, '..'),
      env: {
        ...process.env,
        SOURCE: pathToFileURL(
          join(import.meta.dirname, 'apple-call-history-source.ts'),
        ).href,
        STORE: path,
        OUT: dir.path,
      },
      timeout: 120_000,
    },
  );

  assert.deepEqual(
    rows(
      join(dir.path, 'data.sqlite'),
      `SELECT (SELECT count(*) FROM calls) AS calls,
              (SELECT count(*) FROM callParticipants) AS participants`,
    ),
    [{ calls: 60_000, participants: 60_000 }],
  );
});

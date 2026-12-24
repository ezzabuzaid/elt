import assert from 'node:assert/strict';
import { execFile, spawnSync } from 'node:child_process';
import {
  chmod,
  mkdir,
  readFile,
  rename,
  rm,
  writeFile,
} from 'node:fs/promises';
import { homedir } from 'node:os';
import { join } from 'node:path';
import type { DatabaseSync } from 'node:sqlite';
import { test } from 'node:test';
import { pathToFileURL } from 'node:url';
import { type CustomPromisifyLegacy, promisify } from 'node:util';
import { crc32 } from 'node:zlib';

import { createClock } from '@sinonjs/fake-timers';
import { SemaphoreSlim } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { open } from '@zukhruf/sqlite-open';
import { Client, FullDiskAccess } from '@zukhruf/tcc';
import { waitFor } from '@zukhruf/testing/async';

import {
  Connection,
  Copy,
  Pipeline,
  PipelineError,
  type Source,
} from '@eltjs/elt';
import {
  SQLiteDestination,
  SQLiteSyncHistory,
  warehouse,
} from '@eltjs/elt-sqlite';
import { AppInFocus, BiomeStore, biomeDirectory } from '@eltjs/sdk-apple-biome';
import { knowledgeStorePath } from '@eltjs/sdk-apple-knowledge';

import { AppleActivitySource } from './apple-activity-source.ts';

// The destination, with the warehouse declaration applied to its file, as a
// host applies it before the first load.
function withWarehouse(destination: SQLiteDestination): SQLiteDestination {
  using database = open(destination.path);
  warehouse.apply(database, { rows: 'keep' });
  return destination;
}

// The remedy that a denied store gives: the Full Disk Access sentence of
// @zukhruf/tcc for the client that macOS charges this test process to.
const fullDiskAccess = new FullDiskAccess().remedy(
  Client.responsibleFor(process.pid),
);

const snake = (name: string) =>
  name.replaceAll(/[A-Z]/g, (letter) => `_${letter.toLowerCase()}`);

// One Apple source loaded as the hosts load it: every stream incrementally
// into the documented reader view <snake_stream> of one SQLite file.
async function appleImport(
  source: Source,
  directory: string,
  signal: AbortSignal,
) {
  await mkdir(directory, { recursive: true });
  const path = join(directory, 'data.sqlite');
  const destination = withWarehouse(new SQLiteDestination({ path }));
  const { streams } = await source.discover({ signal });
  const history = new SQLiteSyncHistory();
  const pipeline = new Pipeline({
    clock: globalThis,
    history,
    connections: [
      new Connection({
        name: 'apple',
        source,
        destination,
        steps: streams.map(
          (stream) =>
            new Copy(stream, destination.table(snake(stream.name)), {
              id: stream.name,
              syncMode: 'incremental',
              destinationSyncMode: 'append_dedup',
            }),
        ),
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
  return {
    load: async () =>
      Object.fromEntries(
        (await pipeline.run()).map(({ copy, count, deleted }) => [
          copy.from.name,
          { count, deleted },
        ]),
      ),
    read: (sql: string) => {
      using database = open(path, { readOnly: true });
      return database
        .prepare(sql)
        .all()
        .map((row) => ({ ...row }));
    },
  };
}

// The protobuf wire format, as Biome writes its payloads.
type Field =
  | readonly [number, 'varint', number]
  | readonly [number, 'double', number]
  | readonly [number, 'string', string]
  | readonly [number, 'bytes', Uint8Array]
  | readonly [number, 'message', readonly Field[]];

function protobuf(fields: readonly Field[]): Uint8Array {
  const out: number[] = [];
  const varint = (value: number) => {
    let rest = BigInt(value);
    do {
      const byte = Number(rest & 0x7fn);
      rest >>= 7n;
      out.push(rest === 0n ? byte : byte | 0x80);
    } while (rest !== 0n);
  };
  const delimited = (number: number, bytes: Uint8Array) => {
    varint((number << 3) | 2);
    varint(bytes.length);
    out.push(...bytes);
  };
  for (const [number, kind, value] of fields) {
    if (kind === 'varint') {
      varint(number << 3);
      varint(value);
    } else if (kind === 'double') {
      varint((number << 3) | 1);
      const bytes = new Uint8Array(8);
      new DataView(bytes.buffer).setFloat64(0, value, true);
      out.push(...bytes);
    } else if (kind === 'string')
      delimited(number, new TextEncoder().encode(value));
    else if (kind === 'bytes') delimited(number, value);
    else delimited(number, protobuf(value));
  }
  return new Uint8Array(out);
}

const appleEpoch = Date.UTC(2001, 0, 1);
const appleSeconds = (at: Date) => (at.getTime() - appleEpoch) / 1000;
const unixSeconds = (at: Date) => at.getTime() / 1000;

// A record as Biome keeps it: written, deleted (zero-filled in place),
// written-but-zeroed (a phantom slot whose checksum fails), or an empty slot.
type Slot = {
  readonly at: Date;
  readonly payload: Uint8Array;
  readonly state?: 'written' | 'deleted' | 'phantom' | 'empty';
};

// A SEGB v2 segment as Biome preallocates it: header, records from byte 32
// each led by its CRC-32 and an int32, and one 16-byte trailer slot per
// record counted back from the end of the file.
function segb(slots: readonly Slot[]): Uint8Array {
  const body: number[] = [];
  const trailer: { end: number; state: number; at: Date }[] = [];
  for (const { at, payload, state = 'written' } of slots) {
    if (state === 'empty') {
      trailer.push({ end: body.length, state: 4, at });
      continue;
    }
    const entry = new Uint8Array(8 + payload.length);
    const view = new DataView(entry.buffer);
    if (state === 'written') {
      view.setUint32(0, crc32(payload), true);
      view.setInt32(4, 1, true);
      entry.set(payload, 8);
    }
    body.push(...entry);
    trailer.push({ end: body.length, state: state === 'deleted' ? 3 : 1, at });
    while (body.length % 4 !== 0) body.push(0);
  }
  const size = 4096;
  const file = new Uint8Array(size);
  const view = new DataView(file.buffer);
  file.set(new TextEncoder().encode('SEGB'), 0);
  view.setInt32(4, slots.length, true);
  view.setFloat64(8, appleSeconds(slots[0]?.at ?? new Date(appleEpoch)), true);
  view.setInt32(16, 10, true);
  file.set(body, 32);
  trailer.forEach(({ end, state, at }, slot) => {
    const offset = size - 16 * (slot + 1);
    view.setInt32(offset, end, true);
    view.setInt32(offset + 4, state, true);
    view.setFloat64(offset + 8, appleSeconds(at), true);
  });
  return file;
}

async function writeSegment(
  root: string,
  stream: string,
  origin: string,
  name: string,
  slots: readonly Slot[],
) {
  const directory = join(
    root,
    'Biome/streams/restricted',
    stream,
    origin === 'local' ? 'local' : join('remote', origin),
  );
  await mkdir(directory, { recursive: true });
  // A watch checks the segment while the test rewrites it, and writeFile
  // empties the file before it writes it: a dot file that Biome's listing
  // skips, renamed into place, shows a check the old segment or the new one,
  // never a torn one (#7714).
  const staged = join(directory, `.${name}`);
  await writeFile(staged, segb(slots));
  await rename(staged, join(directory, name));
}

const command: CustomPromisifyLegacy<typeof execFile.__promisify__> = execFile;
const execute = promisify(command);

// A binary property list, as knowledgeC and Biome embed them.
async function binaryPlist(root: string, xml: string): Promise<Uint8Array> {
  const path = join(root, `${crypto.randomUUID()}.plist`);
  await writeFile(
    path,
    `<?xml version="1.0" encoding="UTF-8"?><plist version="1.0">${xml}</plist>`,
  );
  await execute('/usr/bin/plutil', ['-convert', 'binary1', path]);
  try {
    return new Uint8Array(await readFile(path));
  } finally {
    await rm(path);
  }
}

// knowledgeC's own tables on macOS 27; ZSTRUCTUREDMETADATA keeps only the
// columns this connector reads of its nearly three hundred.
const knowledgeSchema = `
CREATE TABLE ZOBJECT ( Z_PK INTEGER PRIMARY KEY, Z_ENT INTEGER, Z_OPT INTEGER, ZUUIDHASH INTEGER, ZEVENT INTEGER, ZSOURCE INTEGER, ZCATEGORYTYPE INTEGER, ZINTEGERVALUE INTEGER, ZCOMPATIBILITYVERSION INTEGER, ZENDDAYOFWEEK INTEGER, ZENDSECONDOFDAY INTEGER, ZHASCUSTOMMETADATA INTEGER, ZHASSTRUCTUREDMETADATA INTEGER, ZSECONDSFROMGMT INTEGER, ZSHOULDSYNC INTEGER, ZSTARTDAYOFWEEK INTEGER, ZSTARTSECONDOFDAY INTEGER, ZVALUECLASS INTEGER, ZVALUEINTEGER INTEGER, ZVALUETYPECODE INTEGER, ZSTRUCTUREDMETADATA INTEGER, ZVALUE INTEGER, Z9_VALUE INTEGER, ZIDENTIFIERTYPE INTEGER, ZQUANTITYTYPE INTEGER, ZCREATIONDATE TIMESTAMP, ZLOCALCREATIONDATE TIMESTAMP, ZCONFIDENCE FLOAT, ZENDDATE TIMESTAMP, ZSTARTDATE TIMESTAMP, ZVALUEDOUBLE FLOAT, ZDOUBLEVALUE FLOAT, ZUUID VARCHAR, ZSTREAMNAME VARCHAR, ZVALUESTRING VARCHAR, ZSTRING VARCHAR, ZMETADATA BLOB );
CREATE TABLE ZSTRUCTUREDMETADATA ( Z_PK INTEGER PRIMARY KEY, Z_ENT INTEGER, Z_OPT INTEGER, Z_DKINTENTMETADATAKEY__DIRECTION INTEGER, Z_DKINTENTMETADATAKEY__DONATEDBYSIRI INTEGER, Z_DKINTENTMETADATAKEY__INTENTHANDLINGSTATUS INTEGER, Z_DKINTENTMETADATAKEY__INTENTTYPE INTEGER, Z_DKINTENTMETADATAKEY__DERIVEDINTENTIDENTIFIER VARCHAR, Z_DKINTENTMETADATAKEY__INTENTCLASS VARCHAR, Z_DKINTENTMETADATAKEY__INTENTVERB VARCHAR, Z_DKINTENTMETADATAKEY__INTERACTIONIDENTIFIER VARCHAR, Z_DKINTENTMETADATAKEY__RELATEDCONTACTIDENTIFIERS VARCHAR, Z_DKINTENTMETADATAKEY__SERIALIZEDINTERACTION BLOB, Z_DKDISCOVERABILITYSIGNALSMETADATAKEY__OSBUILD VARCHAR, Z_DKDISCOVERABILITYSIGNALSMETADATAKEY__USERINFO BLOB, ZMETADATAHASH VARCHAR );
CREATE TABLE ZSOURCE ( Z_PK INTEGER PRIMARY KEY, Z_ENT INTEGER, Z_OPT INTEGER, ZUSERID INTEGER, ZBUNDLEID VARCHAR, ZDEVICEID VARCHAR, ZGROUPID VARCHAR, ZINTENTID VARCHAR, ZITEMID VARCHAR, ZSOURCEID VARCHAR );
`;

// Biome's device list on macOS 27.
const devicesSchema = `CREATE TABLE DevicePeer (
 device_identifier STRING NOT NULL,
 ids_device_identifier STRING,
 me BOOLEAN,
 name STRING,
 model STRING,
 platform INTEGER,
 last_sync_date INTEGER,
 protocol_version INTEGER NOT NULL
);`;

type Event = {
  readonly id: string;
  readonly stream: string;
  readonly start: Date;
  readonly end: Date;
  readonly value?: { readonly string?: string; readonly integer?: number };
  readonly metadata?: Readonly<Record<string, string | number | Uint8Array>>;
  readonly source?: Readonly<Record<string, string>>;
};

function insertEvent(knowledge: DatabaseSync, event: Event) {
  const metadata =
    event.metadata === undefined
      ? null
      : Number(
          knowledge
            .prepare(
              `INSERT INTO ZSTRUCTUREDMETADATA (${Object.keys(event.metadata).join(', ')}) VALUES (${Object.keys(
                event.metadata,
              )
                .map(() => '?')
                .join(', ')})`,
            )
            .run(...Object.values(event.metadata)).lastInsertRowid,
        );
  const source =
    event.source === undefined
      ? null
      : Number(
          knowledge
            .prepare(
              `INSERT INTO ZSOURCE (${Object.keys(event.source).join(', ')}) VALUES (${Object.keys(
                event.source,
              )
                .map(() => '?')
                .join(', ')})`,
            )
            .run(...Object.values(event.source)).lastInsertRowid,
        );
  knowledge
    .prepare(
      'INSERT INTO ZOBJECT (ZUUID, ZSTREAMNAME, ZSTARTDATE, ZENDDATE, ZCREATIONDATE, ZSECONDSFROMGMT, ZVALUESTRING, ZVALUEINTEGER, ZSTRUCTUREDMETADATA, ZSOURCE) VALUES (?, ?, ?, ?, ?, 10800, ?, ?, ?, ?)',
    )
    .run(
      event.id,
      event.stream,
      appleSeconds(event.start),
      appleSeconds(event.end),
      appleSeconds(event.end) + 0.25,
      event.value?.string ?? null,
      event.value?.integer ?? null,
      metadata,
      source,
    );
}

// An empty activity store: Biome's folders and device list, and knowledgeC,
// both keeping their WAL as macOS does.
async function activityFixture(root: string) {
  await mkdir(join(root, 'Biome/streams/restricted'), { recursive: true });
  await mkdir(join(root, 'Biome/sync'), { recursive: true });
  {
    using knowledge = open(join(root, 'knowledgeC.db'));
    knowledge.exec(knowledgeSchema);
  }
  {
    using devices = open(join(root, 'Biome/sync/sync.db'));
    devices.exec(devicesSchema);
    devices
      .prepare('INSERT INTO DevicePeer VALUES (?, ?, ?, ?, ?, ?, ?, ?)')
      .run('MAC-1', null, 1, '', '26A428', 3, null, 1);
    devices
      .prepare('INSERT INTO DevicePeer VALUES (?, ?, ?, ?, ?, ?, ?, ?)')
      .run('PHONE-1', null, 0, '', '23G90', 2, 1_790_000_000, 1);
  }
  return {
    biome: join(root, 'Biome'),
    knowledge: join(root, 'knowledgeC.db'),
  };
}

const daysAgo = (days: number) => new Date(Date.now() - days * 86_400_000);

// The streams whose copies failed, sorted, under each kind of failure they
// reported.
function failedStreams(error: {
  readonly results: readonly {
    readonly copy: {
      readonly from: { readonly name: string };
    };
    readonly failures: readonly { readonly failureType: string }[];
  }[];
}): Record<string, string[]> {
  const streams: Record<string, string[]> = {};
  for (const { copy, failures } of error.results)
    for (const failureType of new Set(
      failures.map(({ failureType }) => failureType),
    ))
      (streams[failureType] ??= []).push(copy.from.name);
  for (const names of Object.values(streams)) names.sort();
  return streams;
}

test('Activity reads every Biome stream, knowledgeC and the device list as documented views', async (t) => {
  await using scratch = await new TemporaryFiles().directory('activity-');
  const location = await activityFixture(scratch.path);
  const at = new Date('2026-10-01T09:00:00.000Z');
  const root = scratch.path;
  const segment = (
    stream: string,
    payload: readonly Field[],
    origin = 'local',
  ) =>
    writeSegment(root, stream, origin, '812000000000000', [
      { at, payload: protobuf(payload) },
    ]);
  const archive = await binaryPlist(
    root,
    '<dict><key>intent</key><string>INSendMessageIntent</string></dict>',
  );
  await writeSegment(root, 'App.InFocus', 'local', '812000000000000', [
    {
      at,
      payload: protobuf([
        [2, 'varint', 1],
        [3, 'varint', 1],
        [4, 'double', appleSeconds(at)],
        [6, 'string', 'com.apple.Safari'],
        [9, 'string', '27.0'],
        [10, 'string', '21627.1'],
        [11, 'varint', 1],
        [12, 'varint', 1],
        [13, 'varint', 0],
      ]),
    },
    // Biome zero-fills a deleted record, and leaves some written slots zeroed.
    { at, payload: protobuf([[6, 'string', 'gone']]), state: 'deleted' },
    { at, payload: protobuf([[6, 'string', 'zeroed']]), state: 'phantom' },
    { at, payload: new Uint8Array(), state: 'empty' },
  ]);
  await segment(
    'App.InFocus',
    [
      [1, 'string', 'com.apple.SpringBoard.transitionReason.homescreen'],
      [2, 'varint', 1],
      [3, 'varint', 0],
      [4, 'double', appleSeconds(at)],
      [6, 'string', 'net.whatsapp.WhatsApp'],
      [9, 'string', ''],
      [13, 'varint', 1],
    ],
    'PHONE-1',
  );
  await segment('ScreenTime.AppUsage', [
    [1, 'varint', 1],
    [2, 'double', unixSeconds(at)],
    [3, 'string', 'com.apple.Safari'],
    [5, 'varint', 1],
  ]);
  await segment('App.MenuItem', [[1, 'string', 'com.apple.Notes']]);
  await segment('App.Intent', [
    [1, 'double', appleSeconds(at) - 5],
    [2, 'string', 'net.whatsapp.WhatsApp'],
    [3, 'string', 'intents'],
    [4, 'string', 'INSendMessageIntent'],
    [5, 'string', 'SendMessage'],
    [6, 'varint', 1],
    [7, 'varint', 4],
    [8, 'bytes', archive],
    [9, 'string', 'ITEM-1'],
    [10, 'varint', 0],
    [11, 'varint', 3],
    [12, 'string', 'conversation-1'],
  ]);
  await segment('App.WebUsage', [
    [1, 'string', 'VISIT-1'],
    [2, 'double', appleSeconds(at)],
    [3, 'varint', 2],
    [4, 'string', 'https://example.com/page'],
    [5, 'string', 'example.com'],
    [6, 'string', 'com.apple.Safari'],
    [8, 'varint', 1],
  ]);
  await segment('Safari.Navigations', [
    [1, 'string', 'example.com'],
    [2, 'double', unixSeconds(new Date('2026-10-01T09:30:00.000Z'))],
    [3, 'varint', 1],
    [5, 'string', 'AE'],
    [8, 'string', 'https://example.com/page'],
  ]);
  await segment('App.DocumentInteraction', [
    [1, 'varint', 1],
    [
      2,
      'message',
      [
        [1, 'string', '/Users/someone/Documents/report.pdf'],
        [2, 'bytes', new Uint8Array([98, 111, 111, 107])],
      ],
    ],
    [3, 'string', 'com.adobe.pdf'],
    [
      4,
      'message',
      [
        [1, 'string', 'com.apple.Preview'],
        [2, 'string', 'file:///System/Applications/Preview.app/'],
      ],
    ],
  ]);
  await segment('App.MediaUsage', [
    [1, 'varint', 1],
    [2, 'string', 'com.apple.Music'],
    [5, 'varint', 1],
    [6, 'double', unixSeconds(at)],
    [8, 'string', 'PLAY-1'],
  ]);
  await segment('Media.NowPlaying', [
    [2, 'double', appleSeconds(at)],
    [3, 'varint', 1],
    [4, 'string', ''],
    [5, 'string', 'An Artist'],
    [6, 'varint', 4_294_967_295],
    [8, 'string', 'A Song'],
    [13, 'varint', 0],
    [
      14,
      'message',
      [
        [1, 'varint', 4],
        [2, 'varint', 2],
        [3, 'string', 'Speaker'],
      ],
    ],
    [15, 'string', 'com.apple.Music'],
  ]);
  await segment('UserFocus.ComputedMode', [
    [1, 'string', 'MODE-1'],
    [2, 'varint', 1],
    [3, 'varint', 3],
    [4, 'varint', 6],
    [5, 'varint', 1],
    [6, 'string', 'com.apple.focus.work'],
  ]);
  await segment('UserFocus.InferredMode', [
    [1, 'double', appleSeconds(at)],
    [2, 'string', 'MODE-1'],
    [3, 'varint', 1],
    [5, 'varint', 1],
    [6, 'varint', 1],
    [7, 'string', 'SUGGESTION-1'],
    [9, 'varint', 1],
    [10, 'double', 0.8],
    [12, 'varint', 2],
    [13, 'varint', 0],
    [14, 'string', 'Work'],
  ]);
  await segment('Notification.Usage', [
    [2, 'double', appleSeconds(at)],
    [3, 'varint', 1],
    [4, 'string', 'com.apple.mail'],
    [5, 'string', 'NOTE-1'],
  ]);
  await segment('Notification.Delivery', [
    [1, 'string', 'REQUEST-1'],
    [2, 'string', 'com.apple.mail'],
    [3, 'double', unixSeconds(at) - 60],
  ]);
  await segment('Device.Wireless.Bluetooth', [
    [1, 'string', 'AA:BB:CC:DD:EE:FF'],
    [2, 'string', 'AirPods Pro'],
    [3, 'varint', 8219],
    [4, 'varint', 1],
    [5, 'varint', 21],
    [6, 'varint', 80],
    [7, 'varint', 95],
    [8, 'varint', 90],
    [9, 'varint', 1],
    [10, 'varint', 1],
    [11, 'varint', 76],
  ]);
  await segment('Screenshots.Screenshot', [
    [
      1,
      'message',
      [
        [1, 'varint', 2],
        [2, 'varint', 2],
        [
          4,
          'message',
          [[1, 'string', '/Users/someone/Desktop/Screenshot.png']],
        ],
        [6, 'varint', 3],
      ],
    ],
  ]);
  const userInfo = await binaryPlist(
    root,
    '<dict><key>count</key><integer>3</integer></dict>',
  );
  {
    using knowledge = open(location.knowledge);
    insertEvent(knowledge, {
      id: 'INTENT-1',
      stream: '/app/intents',
      start: at,
      end: at,
      value: { string: 'Messages' },
      metadata: {
        Z_DKINTENTMETADATAKEY__INTENTCLASS: 'INSendMessageIntent',
        Z_DKINTENTMETADATAKEY__INTENTVERB: 'SendMessage',
        Z_DKINTENTMETADATAKEY__INTENTTYPE: 1,
        Z_DKINTENTMETADATAKEY__INTENTHANDLINGSTATUS: 3,
        Z_DKINTENTMETADATAKEY__DIRECTION: 1,
        Z_DKINTENTMETADATAKEY__DONATEDBYSIRI: 0,
        Z_DKINTENTMETADATAKEY__INTERACTIONIDENTIFIER: 'INTERACTION-1',
        Z_DKINTENTMETADATAKEY__DERIVEDINTENTIDENTIFIER: 'DERIVED-1',
        Z_DKINTENTMETADATAKEY__RELATEDCONTACTIDENTIFIERS: 'CONTACT-1',
        Z_DKINTENTMETADATAKEY__SERIALIZEDINTERACTION: archive,
      },
      source: {
        ZBUNDLEID: 'net.whatsapp.WhatsApp',
        ZDEVICEID: 'KNOWLEDGE-DEVICE',
        ZITEMID: 'INTERACTION-1',
        ZGROUPID: 'conversation-1',
        ZSOURCEID: 'intents',
      },
    });
    insertEvent(knowledge, {
      id: 'BACKLIGHT-1',
      stream: '/display/isBacklit',
      start: at,
      end: new Date(at.getTime() + 600_000),
      value: { integer: 1 },
    });
    insertEvent(knowledge, {
      id: 'SIGNAL-1',
      stream: '/discoverability/signals',
      start: at,
      end: at,
      value: { string: 'com.apple.spotlight.invoked' },
      metadata: {
        Z_DKDISCOVERABILITYSIGNALSMETADATAKEY__OSBUILD: '26A428',
        Z_DKDISCOVERABILITYSIGNALSMETADATAKEY__USERINFO: userInfo,
      },
      source: { ZBUNDLEID: 'com.apple.Spotlight' },
    });
    // Another stream's events, which no stream here reads.
    insertEvent(knowledge, {
      id: 'USAGE-1',
      stream: '/app/usage',
      start: at,
      end: at,
      value: { string: 'com.apple.Safari' },
    });
  }
  const activity = await appleImport(
    new AppleActivitySource(location),
    join(root, 'import'),
    t.signal,
  );

  const loaded = await activity.load();

  assert.deepEqual(
    Object.fromEntries(
      Object.entries(loaded).map(([name, { count }]) => [name, count]),
    ),
    {
      appFocus: 2,
      screenTimeAppUsage: 1,
      appMenuItems: 1,
      appIntents: 1,
      webUsage: 1,
      safariNavigations: 1,
      documentInteractions: 1,
      mediaUsage: 1,
      nowPlaying: 1,
      focusModes: 1,
      focusSuggestions: 1,
      notificationUsage: 1,
      notificationDeliveries: 1,
      bluetoothConnections: 1,
      screenshots: 1,
      knowledgeIntents: 1,
      displayBacklight: 1,
      discoverabilitySignals: 1,
      devices: 2,
    },
  );
  const recordedAt = at.toISOString();
  const address = (origin = 'local') => ({
    origin,
    segment: '812000000000000',
    slot: 0,
    recordedAt,
  });
  const view = (name: string) =>
    activity
      .read(`SELECT * FROM ${name} ORDER BY 1, 2, 3`)
      .map(({ payload: _, loaded_at: __, ...row }) => row);
  assert.deepEqual(view('app_focus'), [
    {
      ...address('PHONE-1'),
      started: 0,
      occurredAt: recordedAt,
      bundleId: 'net.whatsapp.WhatsApp',
      launchReason: 'com.apple.SpringBoard.transitionReason.homescreen',
      eventType: 1,
      shortVersion: null,
      bundleVersion: null,
      platform: null,
      nativeArchitecture: null,
      displayType: 1,
    },
    {
      ...address(),
      started: 1,
      occurredAt: recordedAt,
      bundleId: 'com.apple.Safari',
      launchReason: null,
      eventType: 1,
      shortVersion: '27.0',
      bundleVersion: '21627.1',
      platform: 1,
      nativeArchitecture: 1,
      displayType: 0,
    },
  ]);
  assert.deepEqual(
    activity.read("SELECT payload FROM app_focus WHERE origin = 'PHONE-1'")[0]
      ?.payload,
    Buffer.from(
      protobuf([
        [1, 'string', 'com.apple.SpringBoard.transitionReason.homescreen'],
        [2, 'varint', 1],
        [3, 'varint', 0],
        [4, 'double', appleSeconds(at)],
        [6, 'string', 'net.whatsapp.WhatsApp'],
        [9, 'string', ''],
        [13, 'varint', 1],
      ]),
    ).toString('base64'),
  );
  assert.deepEqual(view('screen_time_app_usage'), [
    {
      ...address(),
      started: 1,
      occurredAt: recordedAt,
      bundleId: 'com.apple.Safari',
      usageTrusted: 1,
    },
  ]);
  assert.deepEqual(view('app_menu_items'), [
    { ...address(), bundleId: 'com.apple.Notes' },
  ]);
  assert.deepEqual(view('app_intents'), [
    {
      ...address(),
      occurredAt: new Date(at.getTime() - 5000).toISOString(),
      bundleId: 'net.whatsapp.WhatsApp',
      sourceId: 'intents',
      intentClass: 'INSendMessageIntent',
      intentVerb: 'SendMessage',
      intentType: 1,
      handlingStatus: 4,
      direction: 3,
      donatedBySiri: 0,
      itemId: 'ITEM-1',
      groupId: 'conversation-1',
      interaction: '{"intent":"INSendMessageIntent"}',
    },
  ]);
  assert.deepEqual(view('web_usage'), [
    {
      ...address(),
      usageId: 'VISIT-1',
      occurredAt: recordedAt,
      usageState: 2,
      url: 'https://example.com/page',
      domain: 'example.com',
      bundleId: 'com.apple.Safari',
      usageTrusted: 1,
      safariProfileId: null,
    },
  ]);
  assert.deepEqual(view('safari_navigations'), [
    {
      ...address(),
      host: 'example.com',
      url: 'https://example.com/page',
      countryCode: 'AE',
      periodEndsAt: '2026-10-01T09:30:00.000Z',
    },
  ]);
  assert.deepEqual(view('document_interactions'), [
    {
      ...address(),
      interactionType: 1,
      path: '/Users/someone/Documents/report.pdf',
      contentType: 'com.adobe.pdf',
      bundleId: 'com.apple.Preview',
      appUrl: 'file:///System/Applications/Preview.app/',
    },
  ]);
  assert.deepEqual(view('media_usage'), [
    {
      ...address(),
      usageId: 'PLAY-1',
      started: 1,
      occurredAt: recordedAt,
      bundleId: 'com.apple.Music',
      usageTrusted: 1,
    },
  ]);
  assert.deepEqual(view('now_playing'), [
    {
      ...address(),
      occurredAt: recordedAt,
      playbackState: 1,
      title: 'A Song',
      artist: 'An Artist',
      album: null,
      durationSeconds: null,
      mediaType: null,
      airPlayVideo: 0,
      bundleId: 'com.apple.Music',
      outputDeviceIds: '["Speaker"]',
    },
  ]);
  assert.deepEqual(view('focus_modes'), [
    {
      ...address(),
      modeId: 'MODE-1',
      semanticModeId: 'com.apple.focus.work',
      started: 1,
      semanticType: 6,
      updateReason: 3,
      updateSource: 1,
    },
  ]);
  assert.deepEqual(view('focus_suggestions'), [
    {
      ...address(),
      suggestionId: 'SUGGESTION-1',
      occurredAt: recordedAt,
      started: 1,
      modeId: 'MODE-1',
      modeName: 'Work',
      modeType: 2,
      origin: 1,
      automationEnabled: 1,
      uiLocation: 1,
      confidence: 0.8,
      shouldSuggestTriggers: 0,
      triggers: null,
    },
  ]);
  assert.deepEqual(view('notification_usage'), [
    {
      ...address(),
      notificationId: 'NOTE-1',
      occurredAt: recordedAt,
      usageType: 1,
      bundleId: 'com.apple.mail',
    },
  ]);
  assert.deepEqual(view('notification_deliveries'), [
    {
      ...address(),
      requestId: 'REQUEST-1',
      bundleId: 'com.apple.mail',
      occurredAt: new Date(at.getTime() - 60_000).toISOString(),
    },
  ]);
  assert.deepEqual(view('bluetooth_connections'), [
    {
      ...address(),
      address: 'AA:BB:CC:DD:EE:FF',
      deviceName: 'AirPods Pro',
      connected: 1,
      vendorId: 76,
      productId: 8219,
      deviceType: 21,
      appleAudioDevice: 1,
      userWearing: 1,
      batteryCase: 80,
      batteryLeft: 90,
      batteryRight: 95,
    },
  ]);
  assert.deepEqual(view('screenshots'), [
    {
      ...address(),
      path: '/Users/someone/Desktop/Screenshot.png',
      screenshotSource: 2,
      screenshotLocation: 2,
      screenshotStyle: 3,
    },
  ]);
  const event = {
    startedAt: recordedAt,
    createdAt: new Date(at.getTime() + 250).toISOString(),
    utcOffsetSeconds: 10800,
  };
  assert.deepEqual(view('knowledge_intents'), [
    {
      id: 'INTENT-1',
      ...event,
      endedAt: recordedAt,
      category: 'Messages',
      bundleId: 'net.whatsapp.WhatsApp',
      deviceId: 'KNOWLEDGE-DEVICE',
      itemId: 'INTERACTION-1',
      groupId: 'conversation-1',
      intentClass: 'INSendMessageIntent',
      intentVerb: 'SendMessage',
      intentType: 1,
      handlingStatus: 3,
      direction: 1,
      donatedBySiri: 0,
      interactionId: 'INTERACTION-1',
      derivedIntentId: 'DERIVED-1',
      relatedContactIds: 'CONTACT-1',
      interaction: '{"intent":"INSendMessageIntent"}',
    },
  ]);
  assert.deepEqual(view('display_backlight'), [
    {
      id: 'BACKLIGHT-1',
      ...event,
      endedAt: new Date(at.getTime() + 600_000).toISOString(),
      createdAt: new Date(at.getTime() + 600_250).toISOString(),
      backlit: 1,
    },
  ]);
  assert.deepEqual(view('discoverability_signals'), [
    {
      id: 'SIGNAL-1',
      ...event,
      endedAt: recordedAt,
      signal: 'com.apple.spotlight.invoked',
      bundleId: 'com.apple.Spotlight',
      osBuild: '26A428',
      userInfo: '{"count":3}',
    },
  ]);
  assert.deepEqual(view('devices'), [
    {
      id: 1,
      deviceId: 'MAC-1',
      thisMac: 1,
      name: null,
      model: '26A428',
      platform: 3,
      lastSyncedAt: null,
    },
    {
      id: 2,
      deviceId: 'PHONE-1',
      thisMac: 0,
      name: null,
      model: '23G90',
      platform: 2,
      lastSyncedAt: '2026-09-21T14:13:20.000Z',
    },
  ]);
});

// DevicePeer declares no key, so its rowid is the only identity sync.db
// keeps, and two rows can name one device (ADR 0022).
test('Activity loads each DevicePeer row by its rowid, also two rows that name one device', async (t) => {
  await using scratch = await new TemporaryFiles().directory('activity-');
  const location = await activityFixture(scratch.path);
  {
    using devices = open(join(location.biome, 'sync/sync.db'));
    devices
      .prepare('INSERT INTO DevicePeer VALUES (?, ?, ?, ?, ?, ?, ?, ?)')
      .run('PHONE-1', 'IDS-2', 0, '', '24A335', 2, 1_790_000_600, 2);
  }
  const activity = await appleImport(
    new AppleActivitySource(location),
    join(scratch.path, 'import'),
    t.signal,
  );

  const loaded = await activity.load();

  assert.deepEqual(loaded.devices, { count: 3, deleted: 0 });
  assert.deepEqual(
    activity.read('SELECT id, "deviceId", model FROM devices ORDER BY id'),
    [
      { id: 1, deviceId: 'MAC-1', model: '26A428' },
      { id: 2, deviceId: 'PHONE-1', model: '23G90' },
      { id: 3, deviceId: 'PHONE-1', model: '24A335' },
    ],
  );
});

test('Activity keeps the rows of records macOS expired, deletes what was removed within their age, and rereads only changed segments', async (t) => {
  await using scratch = await new TemporaryFiles().directory('activity-');
  const location = await activityFixture(scratch.path);
  const root = scratch.path;
  const focus = (
    bundleId: string,
    days: number,
    state?: 'written' | 'deleted',
  ): Slot => ({
    at: daysAgo(days),
    payload: protobuf([
      [2, 'varint', 1],
      [3, 'varint', 1],
      [4, 'double', appleSeconds(daysAgo(days))],
      [6, 'string', bundleId],
    ]),
    state,
  });
  const delivery = (
    id: string,
    days: number,
    state: 'written' | 'deleted',
  ): Slot => ({
    at: daysAgo(days),
    payload: protobuf([
      [1, 'string', id],
      [2, 'string', 'com.apple.mail'],
      [3, 'double', unixSeconds(daysAgo(days))],
    ]),
    state,
  });
  const recent = focus('com.apple.Notes', 1);
  const local = (states: readonly ('written' | 'deleted')[]) =>
    writeSegment(root, 'App.InFocus', 'local', '810000000000000', [
      focus('com.apple.Mail', 35, states[0]),
      focus('com.apple.Safari', 10, states[1]),
      recent,
    ]);
  const deliveries = (states: readonly ('written' | 'deleted')[]) =>
    writeSegment(root, 'Notification.Delivery', 'local', '810000000000000', [
      delivery('OLD', 4, states[0] ?? 'written'),
      delivery('NEW', 1, states[1] ?? 'written'),
    ]);
  await local(['written', 'written']);
  await writeSegment(root, 'App.InFocus', 'PHONE-1', '809000000000000', [
    focus('com.burbn.instagram', 30),
  ]);
  await deliveries(['written', 'written']);
  {
    using knowledge = open(location.knowledge);
    for (const [id, days] of [
      ['OLD', 30],
      ['NEW', 2],
    ] as const)
      insertEvent(knowledge, {
        id,
        stream: '/display/isBacklit',
        start: daysAgo(days),
        end: daysAgo(days),
        value: { integer: 1 },
      });
  }
  const activity = await appleImport(
    new AppleActivitySource(location),
    join(root, 'import'),
    t.signal,
  );
  const changed = (loaded: Awaited<ReturnType<typeof activity.load>>) =>
    Object.fromEntries(
      Object.entries(loaded).filter(
        ([, { count, deleted }]) => count > 0 || deleted > 0,
      ),
    );
  const bundles = () =>
    activity
      .read('SELECT "bundleId" FROM app_focus ORDER BY "bundleId"')
      .map(({ bundleId }) => bundleId);
  const first = changed(await activity.load());

  // macOS prunes the 35-day-old focus record and the 4-day-old delivery past
  // their streams' ages, removes the phone's emptied segment and drops the
  // month-old backlight span; the newer ones were deleted within their age.
  await local(['deleted', 'deleted']);
  await deliveries(['deleted', 'deleted']);
  await rm(join(root, 'Biome/streams/restricted/App.InFocus/remote'), {
    recursive: true,
  });
  {
    using knowledge = open(location.knowledge);
    knowledge.exec(
      "DELETE FROM ZOBJECT WHERE ZSTREAMNAME = '/display/isBacklit'",
    );
  }
  const second = changed(await activity.load());
  const third = changed(await activity.load());

  // A segment whose trailer did not change is not read again, even when its
  // bytes did.
  const path = join(
    root,
    'Biome/streams/restricted/App.InFocus/local/810000000000000',
  );
  const bytes = await readFile(path);
  const notes = bytes.indexOf(Buffer.from('com.apple.Notes'));
  bytes[notes] = (bytes[notes] ?? 0) ^ 0xff;
  await writeFile(path, bytes);
  const fourth = changed(await activity.load());

  assert.deepEqual(first, {
    appFocus: { count: 4, deleted: 0 },
    notificationDeliveries: { count: 2, deleted: 0 },
    displayBacklight: { count: 2, deleted: 0 },
    devices: { count: 2, deleted: 0 },
  });
  assert.deepEqual(second, {
    appFocus: { count: 0, deleted: 1 },
    notificationDeliveries: { count: 0, deleted: 1 },
    displayBacklight: { count: 0, deleted: 1 },
  });
  assert.deepEqual(third, {});
  assert.deepEqual(fourth, {});
  assert.deepEqual(bundles(), [
    'com.apple.Mail',
    'com.apple.Notes',
    'com.burbn.instagram',
  ]);
  assert.deepEqual(
    activity
      .read('SELECT "requestId" FROM notification_deliveries')
      .map(({ requestId }) => requestId),
    ['OLD'],
  );
  assert.deepEqual(
    activity.read('SELECT id FROM display_backlight').map(({ id }) => id),
    ['OLD'],
  );
});

// A Now Playing record of an app, written so many days ago.
const played = (
  bundleId: string,
  days: number,
  state?: 'written' | 'deleted',
): Slot => ({
  at: daysAgo(days),
  payload: protobuf([
    [2, 'double', appleSeconds(daysAgo(days))],
    [3, 'varint', 1],
    [13, 'varint', 0],
    [15, 'string', bundleId],
  ]),
  state,
});

test('a young record of another device that disappears keeps its row, also when its segment or its whole device leaves Biome, and a young record of this Mac loses its row', async (t) => {
  await using scratch = await new TemporaryFiles().directory('activity-');
  const location = await activityFixture(scratch.path);
  const write = (origin: string, name: string, slots: readonly Slot[]) =>
    writeSegment(scratch.path, 'Media.NowPlaying', origin, name, slots);
  await write('local', '810000000000000', [
    played('mac.removed', 10),
    played('mac.kept', 1),
  ]);
  await write('local', '811000000000000', [played('mac.segment', 5)]);
  await write('PHONE-1', '810000000000000', [
    played('phone.removed', 10),
    played('phone.kept', 1),
  ]);
  await write('PHONE-1', '811000000000000', [played('phone.segment', 5)]);
  await write('WATCH-1', '810000000000000', [played('watch.device', 5)]);
  const activity = await appleImport(
    new AppleActivitySource(location),
    join(scratch.path, 'import'),
    t.signal,
  );
  const first = await activity.load();

  await write('local', '810000000000000', [
    played('mac.removed', 10, 'deleted'),
    played('mac.kept', 1),
  ]);
  await write('PHONE-1', '810000000000000', [
    played('phone.removed', 10, 'deleted'),
    played('phone.kept', 1),
  ]);
  const stream = join(location.biome, 'streams/restricted/Media.NowPlaying');
  await rm(join(stream, 'local/811000000000000'));
  await rm(join(stream, 'remote/PHONE-1/811000000000000'));
  await rm(join(stream, 'remote/WATCH-1'), { recursive: true });
  const second = await activity.load();

  assert.equal(first.nowPlaying?.count, 7);
  assert.deepEqual(
    activity
      .read('SELECT "bundleId" FROM now_playing ORDER BY "bundleId"')
      .map(({ bundleId }) => bundleId),
    [
      'mac.kept',
      'phone.kept',
      'phone.removed',
      'phone.segment',
      'watch.device',
    ],
  );
  assert.equal(second.nowPlaying?.deleted, 2);
});

test('a record of another device that comes back after it expired loads onto its own row', async (t) => {
  await using scratch = await new TemporaryFiles().directory('activity-');
  const location = await activityFixture(scratch.path);
  const slot = played('phone.app', 10);
  const write = (state: 'written' | 'deleted') =>
    writeSegment(
      scratch.path,
      'Media.NowPlaying',
      'PHONE-1',
      '810000000000000',
      [{ ...slot, state }],
    );
  await write('written');
  const activity = await appleImport(
    new AppleActivitySource(location),
    join(scratch.path, 'import'),
    t.signal,
  );
  await activity.load();
  await write('deleted');
  const gone = await activity.load();

  await write('written');
  const back = await activity.load();

  assert.deepEqual(gone.nowPlaying, { count: 0, deleted: 0 });
  assert.deepEqual(back.nowPlaying, { count: 1, deleted: 0 });
  assert.deepEqual(
    activity.read('SELECT origin, segment, slot, "bundleId" FROM now_playing'),
    [
      {
        origin: 'PHONE-1',
        segment: '810000000000000',
        slot: 0,
        bundleId: 'phone.app',
      },
    ],
  );
});

test('a young browsing record of another device that disappears loses its row, as browsing history that the user cleared', async (t) => {
  await using scratch = await new TemporaryFiles().directory('activity-');
  const location = await activityFixture(scratch.path);
  const at = daysAgo(1);
  const write = async (state: 'written' | 'deleted') => {
    await writeSegment(
      scratch.path,
      'Safari.Navigations',
      'PHONE-1',
      '810000000000000',
      [
        {
          at,
          state,
          payload: protobuf([
            [1, 'string', 'example.com'],
            [2, 'double', unixSeconds(at)],
            [5, 'string', 'AE'],
            [8, 'string', 'https://example.com/page'],
          ]),
        },
      ],
    );
    await writeSegment(
      scratch.path,
      'App.WebUsage',
      'PHONE-1',
      '810000000000000',
      [
        {
          at,
          state,
          payload: protobuf([
            [1, 'string', 'VISIT-1'],
            [2, 'double', appleSeconds(at)],
            [3, 'varint', 2],
            [4, 'string', 'https://example.com/page'],
            [5, 'string', 'example.com'],
            [6, 'string', 'com.apple.Safari'],
            [8, 'varint', 1],
          ]),
        },
      ],
    );
  };
  await write('written');
  const activity = await appleImport(
    new AppleActivitySource(location),
    join(scratch.path, 'import'),
    t.signal,
  );
  const first = await activity.load();

  await write('deleted');
  await activity.load();

  assert.equal(first.safariNavigations?.count, 1);
  assert.equal(first.webUsage?.count, 1);
  assert.deepEqual(activity.read('SELECT url FROM safari_navigations'), []);
  assert.deepEqual(activity.read('SELECT url FROM web_usage'), []);
});

test('Activity names Full Disk Access for unreadable Biome folders, refuses an unknown knowledgeC layout, and fails only their streams', async (t) => {
  await using scratch = await new TemporaryFiles().directory('activity-');
  const location = await activityFixture(scratch.path);
  await writeSegment(scratch.path, 'App.MenuItem', 'local', '810000000000000', [
    { at: daysAgo(1), payload: protobuf([[1, 'string', 'com.apple.Notes']]) },
  ]);
  const activity = await appleImport(
    new AppleActivitySource(location),
    join(scratch.path, 'import'),
    t.signal,
  );
  await activity.load();
  const restricted = join(scratch.path, 'Biome/streams/restricted');
  {
    using knowledge = open(location.knowledge);
    knowledge.exec('ALTER TABLE ZOBJECT DROP COLUMN ZSECONDSFROMGMT');
  }
  await chmod(restricted, 0o000);
  try {
    const failure = await activity.load().then(
      () => null,
      (error: unknown) => error,
    );

    assert.ok(failure instanceof PipelineError);
    const failed = Object.fromEntries(
      failure.results
        .filter(({ failures }) => failures.length > 0)
        .map(({ copy, failures }) => [
          copy.from.name,
          String(failures[0]?.error),
        ]),
    );
    assert.equal(Object.keys(failed).length, 18);
    assert.equal(failed.devices, undefined);
    assert.match(
      failed.appMenuItems ?? '',
      new RegExp(
        `restricted cannot be read\\. ${RegExp.escape(fullDiskAccess)}`,
      ),
    );
    assert.match(
      failed.displayBacklight ?? '',
      /lacks the columns ZOBJECT\.ZSECONDSFROMGMT/,
    );
    assert.deepEqual(failedStreams(failure), {
      config: [
        'appFocus',
        'appIntents',
        'appMenuItems',
        'bluetoothConnections',
        'documentInteractions',
        'focusModes',
        'focusSuggestions',
        'mediaUsage',
        'notificationDeliveries',
        'notificationUsage',
        'nowPlaying',
        'safariNavigations',
        'screenTimeAppUsage',
        'screenshots',
        'webUsage',
      ],
      system: [
        'discoverabilitySignals',
        'displayBacklight',
        'knowledgeIntents',
      ],
    });
    assert.deepEqual(activity.read('SELECT "bundleId" FROM app_menu_items'), [
      { bundleId: 'com.apple.Notes' },
    ]);
  } finally {
    await chmod(restricted, 0o755);
  }
});

test('Activity rounds payload and knowledgeC times to the millisecond, and truncates Biome’s write time', async (t) => {
  await using scratch = await new TemporaryFiles().directory('activity-');
  const location = await activityFixture(scratch.path);
  const at = new Date('2026-10-01T09:00:00.000Z');
  await writeSegment(scratch.path, 'App.InFocus', 'local', '810000000000000', [
    {
      at,
      payload: protobuf([
        [2, 'varint', 1],
        [3, 'varint', 1],
        [4, 'double', appleSeconds(at) + 0.0006],
        [6, 'string', 'com.apple.Notes'],
      ]),
    },
  ]);
  const path = join(
    location.biome,
    'streams/restricted/App.InFocus/local/810000000000000',
  );
  const bytes = await readFile(path);
  new DataView(bytes.buffer, bytes.byteOffset, bytes.length).setFloat64(
    bytes.length - 16 + 8,
    appleSeconds(at) + 0.0006,
    true,
  );
  await writeFile(path, bytes);
  {
    using knowledge = open(location.knowledge);
    insertEvent(knowledge, {
      id: 'BACKLIGHT-1',
      stream: '/display/isBacklit',
      start: at,
      end: at,
      value: { integer: 1 },
    });
    knowledge.exec(
      'UPDATE ZOBJECT SET ZSTARTDATE = ZSTARTDATE + 0.0006, ZENDDATE = ZENDDATE + 0.0004',
    );
  }
  const activity = await appleImport(
    new AppleActivitySource(location),
    join(scratch.path, 'import'),
    t.signal,
  );

  await activity.load();

  assert.deepEqual(
    activity.read('SELECT "recordedAt", "occurredAt" FROM app_focus'),
    [
      {
        recordedAt: at.toISOString(),
        occurredAt: new Date(at.getTime() + 1).toISOString(),
      },
    ],
  );
  assert.deepEqual(
    activity.read('SELECT "startedAt", "endedAt" FROM display_backlight'),
    [
      {
        startedAt: new Date(at.getTime() + 1).toISOString(),
        endedAt: at.toISOString(),
      },
    ],
  );
});

test('Activity reads only segment files under local/ and remote/<device>/, not Biome’s tombstones or Finder’s files', async (t) => {
  await using scratch = await new TemporaryFiles().directory('activity-');
  const location = await activityFixture(scratch.path);
  const record = (bundleId: string): Slot => ({
    at: daysAgo(1),
    payload: protobuf([[1, 'string', bundleId]]),
  });
  await writeSegment(scratch.path, 'App.MenuItem', 'local', '810000000000000', [
    record('com.apple.Notes'),
  ]);
  await writeSegment(
    scratch.path,
    'App.MenuItem',
    'PHONE-1',
    '810000000000000',
    [record('com.apple.MobileNotes')],
  );
  const stream = join(location.biome, 'streams/restricted/App.MenuItem');
  await mkdir(join(stream, 'tombstone'));
  await writeFile(
    join(stream, 'tombstone/810000000000000'),
    segb([record('com.apple.Tombstoned')]),
  );
  for (const finder of ['local', 'remote', 'remote/PHONE-1'])
    await writeFile(join(stream, finder, '.DS_Store'), 'Bud1');
  const activity = await appleImport(
    new AppleActivitySource(location),
    join(scratch.path, 'import'),
    t.signal,
  );

  const loaded = await activity.load();

  assert.deepEqual(loaded.appMenuItems, { count: 2, deleted: 0 });
  assert.deepEqual(
    activity.read(
      'SELECT origin, "bundleId" FROM app_menu_items ORDER BY origin',
    ),
    [
      { origin: 'PHONE-1', bundleId: 'com.apple.MobileNotes' },
      { origin: 'local', bundleId: 'com.apple.Notes' },
    ],
  );
});

test('Activity keeps an interaction archive whose root is nil as JSON null, not as a missing interaction', async (t) => {
  await using scratch = await new TemporaryFiles().directory('activity-');
  const location = await activityFixture(scratch.path);
  const archive = await binaryPlist(
    scratch.path,
    '<dict><key>$archiver</key><string>NSKeyedArchiver</string><key>$version</key><integer>100000</integer><key>$top</key><dict><key>root</key><dict><key>CF$UID</key><integer>0</integer></dict></dict><key>$objects</key><array><string>$null</string></array></dict>',
  );
  await writeSegment(scratch.path, 'App.Intent', 'local', '810000000000000', [
    {
      at: daysAgo(1),
      payload: protobuf([
        [1, 'double', appleSeconds(daysAgo(1))],
        [2, 'string', 'net.whatsapp.WhatsApp'],
        [3, 'string', 'intents'],
        [4, 'string', 'INSendMessageIntent'],
        [5, 'string', 'SendMessage'],
        [6, 'varint', 1],
        [7, 'varint', 4],
        [8, 'bytes', archive],
        [9, 'string', 'ITEM-1'],
        [10, 'varint', 0],
        [11, 'varint', 3],
      ]),
    },
    {
      at: daysAgo(1),
      payload: protobuf([
        [1, 'double', appleSeconds(daysAgo(1))],
        [2, 'string', 'net.whatsapp.WhatsApp'],
        [3, 'string', 'intents'],
        [4, 'string', 'INSendMessageIntent'],
        [5, 'string', 'SendMessage'],
        [6, 'varint', 1],
        [7, 'varint', 4],
        [9, 'string', 'ITEM-2'],
        [10, 'varint', 0],
        [11, 'varint', 3],
      ]),
    },
  ]);
  const activity = await appleImport(
    new AppleActivitySource(location),
    join(scratch.path, 'import'),
    t.signal,
  );

  await activity.load();

  assert.deepEqual(
    activity.read(
      'SELECT "itemId", interaction FROM app_intents ORDER BY "itemId"',
    ),
    [
      { itemId: 'ITEM-1', interaction: 'null' },
      { itemId: 'ITEM-2', interaction: null },
    ],
  );
});

test('Activity loads an app intent Biome stored without a verb, such as Clock’s alarm intent, with intentVerb NULL', async (t) => {
  await using scratch = await new TemporaryFiles().directory('activity-');
  const location = await activityFixture(scratch.path);
  const archive = await binaryPlist(
    scratch.path,
    '<dict><key>intent</key><string>MTCreateAlarmIntent</string></dict>',
  );
  // Laid out as this Mac's Biome stored Clock's custom intent on 2026-10-11:
  // intent type 2, no verb (field 5) and no group (field 12).
  await writeSegment(scratch.path, 'App.Intent', 'local', '810000000000000', [
    {
      at: daysAgo(1),
      payload: protobuf([
        [1, 'double', appleSeconds(daysAgo(1))],
        [2, 'string', 'com.apple.clock'],
        [3, 'string', 'intents'],
        [4, 'string', 'MTCreateAlarmIntent'],
        [6, 'varint', 2],
        [7, 'varint', 1],
        [8, 'bytes', archive],
        [9, 'string', 'ITEM-1'],
        [10, 'varint', 0],
        [11, 'varint', 1],
      ]),
    },
  ]);
  const activity = await appleImport(
    new AppleActivitySource(location),
    join(scratch.path, 'import'),
    t.signal,
  );

  await activity.load();

  assert.deepEqual(
    activity.read(
      'SELECT "bundleId", "intentClass", "intentVerb", "intentType", "groupId" FROM app_intents',
    ),
    [
      {
        bundleId: 'com.apple.clock',
        intentClass: 'MTCreateAlarmIntent',
        intentVerb: null,
        intentType: 2,
        groupId: null,
      },
    ],
  );
});

test('Activity loads the use of a menu of a program without a bundle identifier, with bundleId NULL', async (t) => {
  await using scratch = await new TemporaryFiles().directory('activity-');
  const location = await activityFixture(scratch.path);
  // Laid out as this Mac's Biome stored the tray menu of an app started from
  // a bare executable on 2026-12-22: only field 3, the item's title.
  await writeSegment(scratch.path, 'App.MenuItem', 'local', '810000000000000', [
    { at: daysAgo(2), payload: protobuf([[3, 'string', 'Open Window']]) },
    {
      at: daysAgo(1),
      payload: protobuf([
        [1, 'string', 'com.apple.Notes'],
        [3, 'string', 'New Note'],
      ]),
    },
  ]);
  const activity = await appleImport(
    new AppleActivitySource(location),
    join(scratch.path, 'import'),
    t.signal,
  );

  await activity.load();

  assert.deepEqual(
    activity.read('SELECT "bundleId" FROM app_menu_items ORDER BY "slot"'),
    [{ bundleId: null }, { bundleId: 'com.apple.Notes' }],
  );
});

test('Activity loads a Bluetooth event whose product ID Biome stored as -1, as it does for a device with no name, with productId -1', async (t) => {
  await using scratch = await new TemporaryFiles().directory('activity-');
  const location = await activityFixture(scratch.path);
  // Laid out as this Mac's Biome stored one event on 2026-10-30 (address
  // replaced): an empty name, the vendor 0xFFFFFFFF, and the product -1 as a
  // signed varint (ten bytes, 2^64 - 1 unsigned), which protobuf() cannot
  // write.
  await writeSegment(
    scratch.path,
    'Device.Wireless.Bluetooth',
    'local',
    '810000000000000',
    [
      {
        at: daysAgo(1),
        payload: Uint8Array.from([
          ...protobuf([
            [1, 'string', '11:22:33:44:55:66'],
            [2, 'string', ''],
          ]),
          ...[3 << 3, ...Array.from({ length: 9 }, () => 0xff), 0x01],
          ...protobuf([
            [4, 'varint', 0],
            [5, 'varint', 1],
            [6, 'varint', 0],
            [7, 'varint', 0],
            [8, 'varint', 0],
            [9, 'varint', 0],
            [10, 'varint', 1],
            [11, 'varint', 4294967295],
          ]),
        ]),
      },
    ],
  );
  const activity = await appleImport(
    new AppleActivitySource(location),
    join(scratch.path, 'import'),
    t.signal,
  );

  await activity.load();

  assert.deepEqual(
    activity.read(
      'SELECT "address", "deviceName", "connected", "vendorId", "productId", "deviceType", "appleAudioDevice", "userWearing" FROM bluetooth_connections',
    ),
    [
      {
        address: '11:22:33:44:55:66',
        deviceName: null,
        connected: 0,
        vendorId: 4294967295,
        productId: -1,
        deviceType: 1,
        appleAudioDevice: 0,
        userWearing: 1,
      },
    ],
  );
});

test('an Activity watch wakes only the streams whose segments or database changed', async (t) => {
  await using scratch = await new TemporaryFiles().directory('activity-');
  const location = await activityFixture(scratch.path);
  const record = (bundleId: string, days: number): Slot => ({
    at: daysAgo(days),
    payload: protobuf([
      [2, 'varint', 1],
      [3, 'varint', 1],
      [4, 'double', appleSeconds(daysAgo(days))],
      [6, 'string', bundleId],
    ]),
  });
  await writeSegment(scratch.path, 'App.InFocus', 'local', '810000000000000', [
    record('com.apple.Notes', 2),
  ]);
  const source = new AppleActivitySource({ ...location, pollIntervalMs: 50 });
  // knowledgeC keeps its connection, and so its WAL, open the whole time.
  using knowledge = open(location.knowledge);
  const controller = new AbortController();
  const woken: string[][] = [];

  const destination = withWarehouse(
    new SQLiteDestination({
      path: join(scratch.path, 'out.sqlite'),
    }),
  );
  const watch = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name: 'test',
        source,
        destination,
        steps: [
          source.appFocus,
          source.appMenuItems,
          source.displayBacklight,
        ].map((stream) => new Copy(stream, destination.table(stream.name))),
      }),
    ],
    admission: new SemaphoreSlim(1),
  }).watch({
    // A pass that never comes ends the watch, so the assertion fails.
    signal: AbortSignal.any([controller.signal, t.signal]),
  });
  for await (const event of watch) {
    if (event.kind !== 'pass') continue;
    const { outcomes } = event;
    woken.push(outcomes.map(({ copy }) => copy.from.name));
    if (woken.length === 1)
      // Biome appends in place: the file keeps its size.
      await writeSegment(
        scratch.path,
        'App.InFocus',
        'local',
        '810000000000000',
        [record('com.apple.Notes', 2), record('com.apple.Safari', 1)],
      );
    else if (woken.length === 2)
      await writeSegment(
        scratch.path,
        'App.MenuItem',
        'local',
        '810000000000000',
        [
          {
            at: daysAgo(1),
            payload: protobuf([[1, 'string', 'com.apple.Notes']]),
          },
        ],
      );
    else if (woken.length === 3)
      insertEvent(knowledge, {
        id: 'NEW',
        stream: '/display/isBacklit',
        start: daysAgo(1),
        end: daysAgo(1),
        value: { integer: 0 },
      });
    else controller.abort();
  }

  assert.deepEqual(woken, [
    ['appFocus', 'appMenuItems', 'displayBacklight'],
    ['appFocus'],
    ['appMenuItems'],
    ['displayBacklight'],
  ]);
});

test('Activity reads this Mac’s activity into SQLite', async (t) => {
  if (process.platform !== 'darwin') {
    t.skip('Activity requires macOS');
    return;
  }
  await using scratch = await new TemporaryFiles().directory('activity-live-');
  const source = new AppleActivitySource({
    biome: biomeDirectory(homedir()),
    knowledge: knowledgeStorePath(homedir()),
  });
  const activity = await appleImport(source, scratch.path, t.signal);

  const startedAt = Date.now();
  const outcome = await activity.load().then(
    (loaded) => loaded,
    (error: unknown) => error,
  );
  if (
    outcome instanceof PipelineError &&
    /(?:Biome|Knowledge)UnavailableError/.test(
      JSON.stringify(outcome, Object.getOwnPropertyNames(outcome)),
    )
  ) {
    t.skip('no Full Disk Access to Biome and knowledgeC');
    return;
  }
  assert.ok(!Error.isError(outcome), String(outcome));

  // Every Mac has a device list naming itself.
  assert.deepEqual(
    activity.read('SELECT count(*) AS n FROM devices WHERE "thisMac" = 1'),
    [{ n: 1 }],
  );
  // Biome blanks each app focus record once it passes 28 days, on its own
  // schedule, so how far back it keeps varies. The import loads every record
  // Biome kept when the load began, at the time Biome wrote it. A segment is
  // named for when it started, in microseconds since 2001-01-01, and holds
  // the records written until the next one started, so the names bound each
  // record's time apart from how its bytes decode.
  const loaded = new Map(
    activity
      .read(
        `SELECT segment, slot, "recordedAt" FROM app_focus WHERE origin = 'local'`,
      )
      .map(({ segment, slot, recordedAt }) => [
        `${String(segment)}/${String(slot)}`,
        recordedAt,
      ]),
  );
  const streams = await new BiomeStore(biomeDirectory(homedir())).streams();
  const segments = (await streams.segments(new AppInFocus()))
    .filter(({ origin }) => origin === 'local')
    .sort((a, b) => Number(a.name) - Number(b.name));
  const started = (name: string) => appleEpoch + Number(name) / 1000;
  const wrong: string[] = [];
  let kept = 0;
  for (const [index, segment] of segments.entries()) {
    const next = segments[index + 1];
    for (const { slot, writtenAt } of await segment.records()) {
      const address = `${segment.name}/${slot}`;
      const at = writtenAt.getTime();
      const late =
        next === undefined
          ? at > Date.now()
          : at > Math.ceil(started(next.name));
      if (at < Math.floor(started(segment.name)) || late)
        wrong.push(`${address} written outside its segment`);
      if (at >= startedAt) continue;
      kept += 1;
      if (loaded.get(address) !== writtenAt.toISOString())
        wrong.push(`${address} loaded as ${String(loaded.get(address))}`);
    }
  }
  assert.ok(kept > 0);
  assert.deepEqual(
    { wrong: wrong.length, first: wrong.slice(0, 5) },
    { wrong: 0, first: [] },
  );
});

test('an Activity watch keeps every stream current while its stores hold still', async (t) => {
  await using dir = await new TemporaryFiles().directory('activity-current-');
  const location = await activityFixture(dir.path);
  const source = new AppleActivitySource({ ...location, pollIntervalMs: 50 });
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
    await clock.tickAsync(50);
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

test('an Activity pass over a large knowledgeC holds one event at a time, so it loads in a small heap', async () => {
  await using scratch = await new TemporaryFiles().directory('activity-large-');
  const location = await activityFixture(scratch.path);
  // One discoverability signal every 10 seconds back from yesterday, all
  // within the stream's two years. Each signal carries a 1 KB value, so a
  // pass that holds the whole stream needs far more heap than one that reads
  // a signal at a time; the snapshot's per-key state grows with the event
  // count, not with the value, so the payload widens the gap and rows would
  // not.
  const at = appleSeconds(daysAgo(1));
  {
    using knowledge = open(location.knowledge);
    knowledge.exec(
      `WITH RECURSIVE event(n) AS (
         SELECT 1 UNION ALL SELECT n + 1 FROM event WHERE n < 120000
       )
       INSERT INTO ZOBJECT (ZUUID, ZSTREAMNAME, ZSTARTDATE, ZENDDATE, ZCREATIONDATE, ZSECONDSFROMGMT, ZVALUESTRING)
         SELECT hex(randomblob(16)), '/discoverability/signals', ${at} - n * 10, ${at} - n * 10 + 5, ${at} - n * 10 + 6, 10800, hex(randomblob(512))
         FROM event;`,
    );
  }
  // The import as a host runs it, in a process whose heap is far smaller
  // than the store: a pass that holds every event, or every record it keeps,
  // at once runs out of it. Measured old-space needs: a pass that reads an
  // event at a time, about 64 MB (mostly the snapshot's per-key state); one
  // that validates the whole stream's records at once, about 220 MB. The cap
  // of 128 leaves over 60 MB on each side. The process loads the built source
  // from this package's folder, where its dependencies resolve.
  const pass = `
    const { SemaphoreSlim } = await import('@zukhruf/async');
    const { Connection, Copy, Pipeline } = await import('@eltjs/elt');
    const { SQLiteDestination, SQLiteSyncHistory, warehouse } = await import('@eltjs/elt-sqlite');
    const { open } = await import('@zukhruf/sqlite-open');
    const { AppleActivitySource } = await import(process.env.SOURCE);
    const source = new AppleActivitySource({ biome: process.env.BIOME, knowledge: process.env.KNOWLEDGE });
    const destination = new SQLiteDestination({ path: process.env.OUT + '/data.sqlite' });
    { using database = open(destination.path); warehouse.apply(database, { rows: 'keep' }); }
    const { streams } = await source.discover({ signal: AbortSignal.timeout(60_000) });
    const history = new SQLiteSyncHistory();
    await new Pipeline({ admission: new SemaphoreSlim(1), clock: globalThis,
      history,
      connections: [
        new Connection({
          name: 'activity',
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
    ['--max-old-space-size=128', '--input-type=module', '-e', pass],
    {
      // The package's own folder, where its dependencies resolve.
      cwd: join(import.meta.dirname, '..'),
      env: {
        ...process.env,
        SOURCE: pathToFileURL(
          join(import.meta.dirname, 'apple-activity-source.ts'),
        ).href,
        BIOME: location.biome,
        KNOWLEDGE: location.knowledge,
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
  using imported = open(join(scratch.path, 'data.sqlite'), {
    readOnly: true,
  });
  assert.deepEqual(
    {
      ...imported
        .prepare('SELECT count(*) AS n FROM discoverabilitySignals')
        .get(),
    },
    { n: 120_000 },
  );
});

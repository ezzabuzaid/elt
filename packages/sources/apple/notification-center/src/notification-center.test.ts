import assert from 'node:assert/strict';
import { execFileSync, spawnSync } from 'node:child_process';
import { chmod } from 'node:fs/promises';
import { homedir } from 'node:os';
import { join } from 'node:path';
import type { DatabaseSync, SQLInputValue } from 'node:sqlite';
import { pathToFileURL } from 'node:url';

import { createClock } from '@sinonjs/fake-timers';
import { SemaphoreSlim } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { test } from '@zukhruf/parameterized-test';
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
  StoreUnavailableError,
  notificationCenterStorePath,
} from '@eltjs/sdk-apple-notification-center';
import type { ImportScope } from '@eltjs/source-apple-macos/import-scope';

import { AppleNotificationCenterSource } from './apple-notification-center-source.ts';

// The destination, with the warehouse declaration applied to its file, as a
// host applies it before the first load.
function withWarehouse(destination: SQLiteDestination): SQLiteDestination {
  using database = open(destination.path);
  warehouse.apply(database, { rows: 'keep' });
  return destination;
}

// A synthetic Notification Center store with every table macOS 27's usernoted
// creates (database version 19), as its schema declares them, in WAL mode as
// usernoted keeps it.
class ScratchNotificationCenter implements Disposable {
  readonly #database: DatabaseSync;

  // existing opens a store already made, as usernoted does when it delivers.
  constructor(path: string, { existing = false } = {}) {
    this.#database = open(path);
    if (existing) return;
    this.#database.exec(`
      CREATE TABLE dbinfo (key VARCHAR, value VARCHAR);
      CREATE TABLE app (app_id INTEGER PRIMARY KEY, identifier VARCHAR, badge INTEGER NULL);
      CREATE TABLE record (rec_id INTEGER PRIMARY KEY, app_id INTEGER, uuid BLOB, data BLOB, request_date REAL, request_last_date REAL, delivered_date REAL, presented Bool, style INTEGER, snooze_fire_date REAL);
      CREATE TABLE requests (app_id INTEGER PRIMARY KEY, list BLOB);
      CREATE TABLE delivered (app_id INTEGER PRIMARY KEY, list BLOB);
      CREATE TABLE displayed (app_id INTEGER PRIMARY KEY, list BLOB);
      CREATE TABLE categories (app_id INTEGER PRIMARY KEY, categories BLOB);
      CREATE TRIGGER app_deleted AFTER DELETE ON app
      BEGIN
          DELETE FROM record WHERE app_id=old.app_id;
          DELETE FROM requests WHERE app_id=old.app_id;
          DELETE FROM delivered WHERE app_id=old.app_id;
          DELETE FROM displayed WHERE app_id=old.app_id;
          DELETE FROM categories WHERE app_id=old.app_id;
      END;
      INSERT INTO dbinfo VALUES ('compatibleVersion', '17'), ('version', '19'), ('build', '26A428');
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

// A plist value as usernoted writes it: a real where it stores a double, even
// a whole one, and a keyed archive where it stores a Foundation object.
class Real {
  readonly value: number;

  constructor(value: number) {
    this.value = value;
  }
}
class Uid {
  readonly value: number;

  constructor(value: number) {
    this.value = value;
  }
}
type PlistInput =
  | string
  | number
  | boolean
  | Real
  | Uid
  | Uint8Array
  | PlistInput[]
  | { [key: string]: PlistInput };

const escape = (text: string) =>
  text.replaceAll('&', '&amp;').replaceAll('<', '&lt;').replaceAll('>', '&gt;');

function plistXml(value: PlistInput): string {
  if (typeof value === 'string') return `<string>${escape(value)}</string>`;
  if (typeof value === 'boolean') return value ? '<true/>' : '<false/>';
  if (typeof value === 'number') return `<integer>${value}</integer>`;
  if (value instanceof Real) return `<real>${value.value}</real>`;
  if (value instanceof Uid)
    return `<dict><key>CF$UID</key><integer>${value.value}</integer></dict>`;
  if (value instanceof Uint8Array)
    return `<data>${Buffer.from(value).toString('base64')}</data>`;
  if (Array.isArray(value))
    return `<array>${value.map(plistXml).join('')}</array>`;
  return `<dict>${Object.entries(value)
    .map(([key, field]) => `<key>${escape(key)}</key>${plistXml(field)}`)
    .join('')}</dict>`;
}

const binaryPlist = (value: PlistInput) =>
  execFileSync('/usr/bin/plutil', ['-convert', 'binary1', '-o', '-', '-'], {
    input: `<?xml version="1.0" encoding="UTF-8"?><plist version="1.0">${plistXml(value)}</plist>`,
  });

// An NSDictionary of strings, archived as NSKeyedArchiver writes it, the way
// usernoted keeps a notification's userInfo and communication context.
function keyedArchive(entries: Record<string, string>): Uint8Array {
  const keys = Object.keys(entries);
  const objects: PlistInput[] = [
    '$null',
    {
      'NS.keys': keys.map((_, index) => new Uid(2 + index)),
      'NS.objects': keys.map((_, index) => new Uid(2 + keys.length + index)),
      $class: new Uid(2 + 2 * keys.length),
    },
    ...keys,
    ...Object.values(entries),
    { $classname: 'NSDictionary', $classes: ['NSDictionary', 'NSObject'] },
  ];
  return binaryPlist({
    $version: 100000,
    $archiver: 'NSKeyedArchiver',
    $top: { root: new Uid(1) },
    $objects: objects,
  });
}

// usernoted stores dates as seconds since 2001-01-01 in a double.
const appleTime = (iso: string, micros = 0) =>
  Date.parse(iso) / 1000 - 978307200 + micros / 1e6;
const uuidBytes = (uuid: string) =>
  Uint8Array.fromHex(uuid.replaceAll('-', ''));

type Delivery = {
  recId: number;
  appId: number;
  uuid: string;
  delivered: number;
  style: number;
  app: string;
  request: { [key: string]: PlistInput };
};

function deliver(store: ScratchNotificationCenter, delivery: Delivery): void {
  const uuid = uuidBytes(delivery.uuid);
  store.insert('record', {
    rec_id: delivery.recId,
    app_id: delivery.appId,
    uuid,
    data: binaryPlist({
      app: delivery.app,
      uuid,
      date: new Real(delivery.delivered),
      styl: delivery.style,
      orig: 2,
      srce: uuidBytes('00000000-0000-0000-0000-000000000001'),
      req: delivery.request,
    }),
    delivered_date: delivery.delivered,
    presented: 0,
    style: delivery.style,
  });
}

const messagesDelivery: Delivery = {
  recId: 1,
  appId: 1,
  uuid: '9FE19B3E-C190-4C21-B358-2D10E417FEB0',
  delivered: appleTime('2026-10-06T07:14:07.000Z', 997621),
  style: 1,
  app: 'com.apple.MobileSMS',
  request: {
    titl: 'Sam Rivera',
    subt: 'Weekend plans',
    body: 'Lunch at noon?',
    iden: 'message-1',
    thre: 'chat-1',
    cate: 'com.apple.messages.IncomingFilesCategory.Madrid',
    durl: 'messages://open?message-guid=GUID-1',
    soun: { nam: 'Note' },
    unct: 'UNNotificationContentTypeMessagingDirect',
    dest: 15,
    usda: keyedArchive({ CKBBContextKeyMessageGUID: 'GUID-1' }),
    uncc: keyedArchive({ identifier: 'chat-1' }),
  },
};

const codexDelivery: Delivery = {
  recId: 2,
  appId: 2,
  uuid: '00A11FCA-17A3-4A11-BE3E-B100BB1CA002',
  delivered: appleTime('2026-10-07T11:00:32.022Z'),
  style: 1,
  app: 'com.openai.codex',
  request: {
    titl: 'Task finished',
    body: 'Tests pass',
    iden: 'request-1',
    thre: 'conversation-1',
    intrp: 2,
    edat: new Real(appleTime('2026-10-07T15:00:00.000Z')),
    dest: 7,
    usda: keyedArchive({ conversation_id: 'conversation-1' }),
  },
};

// Script Editor posts through the legacy API, which sets no request
// identifier, thread or category.
const scriptEditorDelivery: Delivery = {
  recId: 3,
  appId: 3,
  uuid: '3FBB12A1-1C2A-411F-AD11-AB2B11F11F13',
  delivered: appleTime('2026-10-07T12:30:00.000Z', 125),
  style: 0,
  app: 'com.apple.ScriptEditor2',
  request: { titl: 'Script Editor', body: 'Done', dest: 7 },
};

// Three apps with a notification each; Messages has a badge and registered
// categories, one with a reply action and one whose title Messages localizes.
function notificationCenterFixture(path: string): void {
  using store = new ScratchNotificationCenter(path);
  store.insert('app', {
    app_id: 1,
    identifier: 'com.apple.mobilesms',
    badge: 2,
  });
  store.insert('app', {
    app_id: 2,
    identifier: 'com.openai.codex',
    badge: null,
  });
  store.insert('app', {
    app_id: 3,
    identifier: 'com.apple.scripteditor2',
    badge: null,
  });
  store.insert('categories', {
    app_id: 1,
    categories: binaryPlist([
      {
        id: 'com.apple.messages.IncomingFilesCategory.Madrid',
        opt: 384,
        ints: ['INSearchForMessagesIntent', 'INSendMessageIntent'],
        hidb: ['MADRID_MESSAGE_FORMAT', 'MADRID_MESSAGE_FORMAT', []],
        sumf: ['SINGLE_SUMMARY_FORMAT', 'SINGLE_SUMMARY_FORMAT', []],
        acts: [
          {
            id: 'com.apple.messages.ReplyAction',
            op: 0,
            st: 1,
            ti: ['Show More', 'Show More', []],
            tia: ['Send', 'Send', []],
            tip: ['Text Message', 'Text Message', []],
          },
        ],
      },
      {
        id: 'com.apple.messages.Mute',
        opt: 0,
        atit: 'Options',
        acts: [{ id: 'com.apple.messages.MuteAction', op: 2, ti: 'Mute' }],
      },
    ]),
  });
  deliver(store, messagesDelivery);
  deliver(store, codexDelivery);
  deliver(store, scriptEditorDelivery);
}

function rows(path: string, sql: string) {
  using db = open(path, { readOnly: true });
  return db
    .prepare(sql)
    .all()
    .map((row) => ({ ...row }));
}

async function pipeline(
  source: AppleNotificationCenterSource,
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

test('a notification Notification Center drops stays loaded, while the next run loads only what is new', async (t) => {
  await using dir = await new TemporaryFiles().directory('elt-notes-center-');
  const path = join(dir.path, 'db');
  notificationCenterFixture(path);
  const run = await pipeline(
    new AppleNotificationCenterSource({ path }),
    dir.path,
    globalThis,
    t.signal,
  );
  const out = join(dir.path, 'out.sqlite');
  await run.run();
  // usernoted deletes a row when the app withdraws it, the user clears it or
  // a newer one replaces it, and records none of these.
  {
    using usernoted = new ScratchNotificationCenter(path, { existing: true });
    usernoted.exec('DELETE FROM record WHERE rec_id IN (1, 2)');
    deliver(usernoted, {
      ...scriptEditorDelivery,
      recId: 4,
      uuid: '4E000000-0000-4000-8000-000000000004',
      delivered: appleTime('2026-10-07T14:00:00.000Z'),
    });
  }

  const second = counts(await run.run());

  assert.deepEqual(second.notifications, { count: 1, deleted: 0 });
  assert.deepEqual(
    rows(out, 'SELECT uuid FROM notifications ORDER BY deliveredAt'),
    [
      { uuid: messagesDelivery.uuid },
      { uuid: codexDelivery.uuid },
      { uuid: scriptEditorDelivery.uuid },
      { uuid: '4E000000-0000-4000-8000-000000000004' },
    ],
  );
});

const unchanged = {
  notifications: { count: 0, deleted: 0 },
  apps: { count: 0, deleted: 0 },
  categories: { count: 0, deleted: 0 },
  categoryActions: { count: 0, deleted: 0 },
};

test('every Notification Center stream loads the store decoded, and a second run writes nothing', async (t) => {
  await using dir = await new TemporaryFiles().directory('elt-notes-center-');
  const path = join(dir.path, 'db');
  notificationCenterFixture(path);
  const source = new AppleNotificationCenterSource({ path });
  const run = await pipeline(source, dir.path, globalThis, t.signal);
  const out = join(dir.path, 'out.sqlite');

  const first = counts(await run.run());

  assert.deepEqual(first, {
    notifications: { count: 3, deleted: 0 },
    apps: { count: 3, deleted: 0 },
    categories: { count: 2, deleted: 0 },
    categoryActions: { count: 2, deleted: 0 },
  });
  const notificationFields = Object.keys(
    source.notifications.jsonSchema.properties ?? {},
  ).filter((field) => field !== 'payload');
  assert.deepEqual(
    rows(
      out,
      `SELECT ${notificationFields.join(', ')} FROM notifications ORDER BY deliveredAt`,
    ),
    [
      {
        id: 1,
        uuid: messagesDelivery.uuid,
        appId: 1,
        bundleId: 'com.apple.MobileSMS',
        deliveredAt: '2026-10-06T07:14:07.997621Z',
        requestId: 'message-1',
        threadId: 'chat-1',
        category: 'com.apple.messages.IncomingFilesCategory.Madrid',
        title: 'Sam Rivera',
        subtitle: 'Weekend plans',
        body: 'Lunch at noon?',
        defaultActionUrl: 'messages://open?message-guid=GUID-1',
        soundName: 'Note',
        expiresAt: null,
        interruptionLevel: null,
        contentType: 'UNNotificationContentTypeMessagingDirect',
        style: 1,
        userInfo: '{"CKBBContextKeyMessageGUID":"GUID-1"}',
      },
      {
        id: 2,
        uuid: codexDelivery.uuid,
        appId: 2,
        bundleId: 'com.openai.codex',
        deliveredAt: '2026-10-07T11:00:32.022000Z',
        requestId: 'request-1',
        threadId: 'conversation-1',
        category: null,
        title: 'Task finished',
        subtitle: null,
        body: 'Tests pass',
        defaultActionUrl: null,
        soundName: null,
        expiresAt: '2026-10-07T15:00:00.000000Z',
        interruptionLevel: 'timeSensitive',
        contentType: null,
        style: 1,
        userInfo: '{"conversation_id":"conversation-1"}',
      },
      {
        id: 3,
        uuid: scriptEditorDelivery.uuid,
        appId: 3,
        bundleId: 'com.apple.ScriptEditor2',
        deliveredAt: '2026-10-07T12:30:00.000125Z',
        requestId: null,
        threadId: null,
        category: null,
        title: 'Script Editor',
        subtitle: null,
        body: 'Done',
        defaultActionUrl: null,
        soundName: null,
        expiresAt: null,
        interruptionLevel: null,
        contentType: null,
        style: 0,
        userInfo: null,
      },
    ],
  );
  // The payload keeps what usernoted stores beyond the named fields, with
  // nested archives decoded where they sit.
  const payload = JSON.parse(
    String(
      rows(
        out,
        `SELECT payload FROM notifications WHERE uuid = '${messagesDelivery.uuid}'`,
      )[0]?.payload,
    ),
  );
  assert.equal(payload.orig, 2);
  assert.equal(payload.req.dest, 15);
  assert.deepEqual(payload.req.uncc, { identifier: 'chat-1' });
  assert.deepEqual(
    rows(out, 'SELECT id, bundleId, badge FROM apps ORDER BY id'),
    [
      { id: 1, bundleId: 'com.apple.mobilesms', badge: 2 },
      { id: 2, bundleId: 'com.openai.codex', badge: null },
      { id: 3, bundleId: 'com.apple.scripteditor2', badge: null },
    ],
  );
  assert.deepEqual(
    rows(
      out,
      'SELECT appId, bundleId, position, id, options, intentIdentifiers, hiddenPreviewsBodyPlaceholder, summaryFormat, actionsMenuTitle FROM categories ORDER BY position',
    ),
    [
      {
        appId: 1,
        bundleId: 'com.apple.mobilesms',
        position: 0,
        id: 'com.apple.messages.IncomingFilesCategory.Madrid',
        options: 384,
        intentIdentifiers:
          '["INSearchForMessagesIntent","INSendMessageIntent"]',
        hiddenPreviewsBodyPlaceholder: 'MADRID_MESSAGE_FORMAT',
        summaryFormat: 'SINGLE_SUMMARY_FORMAT',
        actionsMenuTitle: null,
      },
      {
        appId: 1,
        bundleId: 'com.apple.mobilesms',
        position: 1,
        id: 'com.apple.messages.Mute',
        options: 0,
        intentIdentifiers: null,
        hiddenPreviewsBodyPlaceholder: null,
        summaryFormat: null,
        actionsMenuTitle: 'Options',
      },
    ],
  );
  assert.deepEqual(
    rows(
      out,
      'SELECT appId, categoryPosition, position, id, title, options, typeCode, textInputButtonTitle, textInputPlaceholder FROM categoryActions ORDER BY categoryPosition',
    ),
    [
      {
        appId: 1,
        categoryPosition: 0,
        position: 0,
        id: 'com.apple.messages.ReplyAction',
        title: 'Show More',
        options: 0,
        typeCode: 1,
        textInputButtonTitle: 'Send',
        textInputPlaceholder: 'Text Message',
      },
      {
        appId: 1,
        categoryPosition: 1,
        position: 0,
        id: 'com.apple.messages.MuteAction',
        title: 'Mute',
        options: 2,
        typeCode: null,
        textInputButtonTitle: null,
        textInputPlaceholder: null,
      },
    ],
  );

  assert.deepEqual(counts(await run.run()), unchanged);
});

test('an app that posts again under the same request loads the new notification beside the one it replaced', async (t) => {
  await using dir = await new TemporaryFiles().directory('elt-notes-center-');
  const path = join(dir.path, 'db');
  notificationCenterFixture(path);
  const run = await pipeline(
    new AppleNotificationCenterSource({ path }),
    dir.path,
    globalThis,
    t.signal,
  );
  const out = join(dir.path, 'out.sqlite');
  await run.run();
  // usernoted deletes the replaced row, and its rec_id is free for the next.
  {
    using usernoted = new ScratchNotificationCenter(path, { existing: true });
    usernoted.exec('DELETE FROM record WHERE rec_id = 2');
    deliver(usernoted, {
      ...codexDelivery,
      uuid: '7C0DE5E1-0000-4000-8000-000000000002',
      delivered: appleTime('2026-10-07T13:00:00.000Z'),
      request: { ...codexDelivery.request, titl: 'Task finished again' },
    });
  }

  const second = counts(await run.run());

  assert.deepEqual(second, {
    ...unchanged,
    notifications: { count: 1, deleted: 0 },
  });
  assert.deepEqual(
    rows(
      out,
      "SELECT id, uuid, requestId, title FROM notifications WHERE bundleId = 'com.openai.codex' ORDER BY deliveredAt",
    ),
    // The new notification has the replaced one's rec_id, and its own UUID.
    [
      {
        id: 2,
        uuid: codexDelivery.uuid,
        requestId: 'request-1',
        title: 'Task finished',
      },
      {
        id: 2,
        uuid: '7C0DE5E1-0000-4000-8000-000000000002',
        requestId: 'request-1',
        title: 'Task finished again',
      },
    ],
  );
});

test('a category an app registered twice loads both, told apart by position', async (t) => {
  await using dir = await new TemporaryFiles().directory('elt-notes-center-');
  const path = join(dir.path, 'db');
  notificationCenterFixture(path);
  {
    using usernoted = new ScratchNotificationCenter(path, { existing: true });
    usernoted.insert('categories', {
      app_id: 2,
      categories: binaryPlist([
        { id: 'payment-due', opt: 0, acts: [] },
        {
          id: 'payment-due',
          opt: 2176,
          acts: [{ id: 'pay', op: 4, ti: 'Pay' }],
        },
      ]),
    });
  }
  const run = await pipeline(
    new AppleNotificationCenterSource({ path }),
    dir.path,
    globalThis,
    t.signal,
  );
  const out = join(dir.path, 'out.sqlite');

  await run.run();

  assert.deepEqual(
    rows(
      out,
      "SELECT position, id, options FROM categories WHERE bundleId = 'com.openai.codex' ORDER BY position",
    ),
    [
      { position: 0, id: 'payment-due', options: 0 },
      { position: 1, id: 'payment-due', options: 2176 },
    ],
  );
  assert.deepEqual(
    rows(
      out,
      'SELECT categoryPosition, id FROM categoryActions WHERE appId = 2',
    ),
    [{ categoryPosition: 1, id: 'pay' }],
  );
});

// usernoted, rebuilding its store, commits an app's categories row before its
// list: on 2026-11-24 one row stayed NULL for 83 minutes.
test('an app whose categories usernoted has not written yet loads none, and loads them once usernoted writes them', async (t) => {
  await using dir = await new TemporaryFiles().directory('elt-notes-center-');
  const path = join(dir.path, 'db');
  notificationCenterFixture(path);
  {
    using usernoted = new ScratchNotificationCenter(path, { existing: true });
    usernoted.insert('categories', { app_id: 2, categories: null });
  }
  const run = await pipeline(
    new AppleNotificationCenterSource({ path }),
    dir.path,
    globalThis,
    t.signal,
  );
  const out = join(dir.path, 'out.sqlite');

  await run.run();
  assert.deepEqual(
    rows(
      out,
      'SELECT appId, count(*) AS categories FROM categories GROUP BY appId',
    ),
    [{ appId: 1, categories: 2 }],
  );

  {
    using usernoted = new ScratchNotificationCenter(path, { existing: true });
    const list = binaryPlist([{ id: 'payment-due', opt: 0, acts: [] }]);
    usernoted.exec(
      `UPDATE categories SET categories = x'${list.toHex()}' WHERE app_id = 2`,
    );
  }
  await run.run();
  assert.deepEqual(
    rows(out, 'SELECT position, id FROM categories WHERE appId = 2'),
    [{ position: 0, id: 'payment-due' }],
  );
});

// usernoted's record table declares only rec_id unique: no index keeps uuid
// unique, so two rows can hold one UUID.
test('two notifications usernoted stores under one UUID load as two rows', async (t) => {
  await using dir = await new TemporaryFiles().directory('elt-notes-center-');
  const path = join(dir.path, 'db');
  notificationCenterFixture(path);
  {
    using usernoted = new ScratchNotificationCenter(path, { existing: true });
    deliver(usernoted, {
      ...codexDelivery,
      recId: 4,
      delivered: appleTime('2026-10-07T13:00:00.000Z'),
    });
  }
  const run = await pipeline(
    new AppleNotificationCenterSource({ path }),
    dir.path,
    globalThis,
    t.signal,
  );
  const out = join(dir.path, 'out.sqlite');

  await run.run();

  assert.deepEqual(
    rows(
      out,
      `SELECT id, uuid FROM notifications WHERE uuid = '${codexDelivery.uuid}' ORDER BY id`,
    ),
    [
      { id: 2, uuid: codexDelivery.uuid },
      { id: 4, uuid: codexDelivery.uuid },
    ],
  );
});

// usernoted's app table declares only app_id unique: no index keeps
// identifier unique, so two apps can hold one bundle identifier.
test('two apps usernoted keeps under one bundle identifier load as two apps', async (t) => {
  await using dir = await new TemporaryFiles().directory('elt-notes-center-');
  const path = join(dir.path, 'db');
  notificationCenterFixture(path);
  {
    using usernoted = new ScratchNotificationCenter(path, { existing: true });
    usernoted.insert('app', {
      app_id: 4,
      identifier: 'com.openai.codex',
      badge: 5,
    });
  }
  const run = await pipeline(
    new AppleNotificationCenterSource({ path }),
    dir.path,
    globalThis,
    t.signal,
  );
  const out = join(dir.path, 'out.sqlite');

  await run.run();

  assert.deepEqual(
    rows(
      out,
      "SELECT id, bundleId, badge FROM apps WHERE bundleId = 'com.openai.codex' ORDER BY id",
    ),
    [
      { id: 2, bundleId: 'com.openai.codex', badge: null },
      { id: 4, bundleId: 'com.openai.codex', badge: 5 },
    ],
  );
});

test('the categories of two apps under one bundle identifier load for each app', async (t) => {
  await using dir = await new TemporaryFiles().directory('elt-notes-center-');
  const path = join(dir.path, 'db');
  notificationCenterFixture(path);
  {
    using usernoted = new ScratchNotificationCenter(path, { existing: true });
    usernoted.insert('app', { app_id: 4, identifier: 'com.openai.codex' });
    for (const appId of [2, 4])
      usernoted.insert('categories', {
        app_id: appId,
        categories: binaryPlist([
          {
            id: `task-${appId}`,
            opt: 0,
            acts: [{ id: `open-${appId}`, op: 4, ti: 'Open' }],
          },
        ]),
      });
  }
  const run = await pipeline(
    new AppleNotificationCenterSource({ path }),
    dir.path,
    globalThis,
    t.signal,
  );
  const out = join(dir.path, 'out.sqlite');

  await run.run();

  assert.deepEqual(
    rows(
      out,
      "SELECT appId, position, id FROM categories WHERE bundleId = 'com.openai.codex' ORDER BY appId",
    ),
    [
      { appId: 2, position: 0, id: 'task-2' },
      { appId: 4, position: 0, id: 'task-4' },
    ],
  );
  assert.deepEqual(
    rows(
      out,
      'SELECT appId, categoryPosition, position, id FROM categoryActions WHERE appId IN (2, 4) ORDER BY appId',
    ),
    [
      { appId: 2, categoryPosition: 0, position: 0, id: 'open-2' },
      { appId: 4, categoryPosition: 0, position: 0, id: 'open-4' },
    ],
  );
});

test('an app macOS forgets deletes its app and categories while its notifications stay', async (t) => {
  await using dir = await new TemporaryFiles().directory('elt-notes-center-');
  const path = join(dir.path, 'db');
  notificationCenterFixture(path);
  const run = await pipeline(
    new AppleNotificationCenterSource({ path }),
    dir.path,
    globalThis,
    t.signal,
  );
  const out = join(dir.path, 'out.sqlite');
  await run.run();
  // usernoted's app_deleted trigger takes the app's records and categories.
  {
    using usernoted = new ScratchNotificationCenter(path, { existing: true });
    usernoted.exec('DELETE FROM app WHERE app_id = 1');
  }

  const second = counts(await run.run());

  assert.deepEqual(second, {
    notifications: { count: 0, deleted: 0 },
    apps: { count: 0, deleted: 1 },
    categories: { count: 0, deleted: 2 },
    categoryActions: { count: 0, deleted: 2 },
  });
  assert.deepEqual(
    rows(
      out,
      "SELECT uuid FROM notifications WHERE bundleId = 'com.apple.MobileSMS'",
    ),
    [{ uuid: messagesDelivery.uuid }],
  );
});

const dateRanges: [ImportScope, string[]][] = [
  [
    { startAt: '2026-10-07T00:00:00.000Z' },
    [codexDelivery.uuid, scriptEditorDelivery.uuid],
  ],
  // Delivered at 12:30:00.000125, inside its own millisecond.
  [
    {
      startAt: '2026-10-07T12:30:00.000Z',
      endAt: '2026-10-07T12:30:00.001Z',
    },
    [scriptEditorDelivery.uuid],
  ],
];

void test.each(dateRanges, ([scope, expected]) =>
  test(`a date range loads the notifications delivered in it, to the microsecond, and every app and category: ${JSON.stringify(scope)}`, async (t) => {
    await using dir = await new TemporaryFiles().directory('elt-notes-center-');
    const path = join(dir.path, 'db');
    notificationCenterFixture(path);
    const run = await pipeline(
      new AppleNotificationCenterSource({ path, scope }),
      dir.path,
      globalThis,
      t.signal,
    );
    const out = join(dir.path, 'out.sqlite');

    const loaded = counts(await run.run());

    assert.deepEqual(
      rows(out, 'SELECT uuid FROM notifications ORDER BY deliveredAt').map(
        ({ uuid }) => uuid,
      ),
      expected,
    );
    assert.deepEqual(loaded.apps, { count: 3, deleted: 0 });
    assert.deepEqual(loaded.categories, { count: 2, deleted: 0 });
  }),
);

test('a store that stops being readable fails every stream, naming Full Disk Access, and keeps what loaded', async (t) => {
  await using dir = await new TemporaryFiles().directory('elt-notes-center-');
  const path = join(dir.path, 'db');
  notificationCenterFixture(path);
  const run = await pipeline(
    new AppleNotificationCenterSource({ path }),
    dir.path,
    globalThis,
    t.signal,
  );
  const out = join(dir.path, 'out.sqlite');
  await run.run();
  // chmod stands in for macOS withholding Full Disk Access: SQLite reports
  // CANTOPEN (14) for chmod and for a privacy denial alike.
  await chmod(path, 0o000);

  try {
    await assert.rejects(run.run(), (error) => {
      assert.ok(error instanceof PipelineError);
      assert.equal(error.errors.length, 4);
      for (const cause of error.errors) {
        assert.ok(cause instanceof StoreUnavailableError);
        assert.match(cause.message, /Full Disk Access/);
        assert.ok(cause.message.includes(path));
      }
      assert.deepEqual(failureTypes(error), ['config']);
      return true;
    });
  } finally {
    await chmod(path, 0o644);
  }

  assert.equal(rows(out, 'SELECT count(*) AS n FROM notifications')[0]?.n, 3);
  assert.deepEqual(counts(await run.run()), unchanged);
});

test('a store that is not there fails every stream saying so and what makes macOS create it, and does not name Full Disk Access', async (t) => {
  await using dir = await new TemporaryFiles().directory('elt-notes-center-');
  // As on a Mac of 2026-11-13: the folder of the store is there and holds no
  // file, and the process has the grant.
  const path = join(dir.path, 'db');
  const run = await pipeline(
    new AppleNotificationCenterSource({ path }),
    dir.path,
    globalThis,
    t.signal,
  );

  await assert.rejects(run.run(), (error) => {
    assert.ok(error instanceof PipelineError);
    assert.equal(error.errors.length, 4);
    for (const cause of error.errors) {
      assert.ok(cause instanceof StoreUnavailableError);
      assert.match(cause.message, /is not there\..*log out and log in/);
      assert.doesNotMatch(cause.message, /Full Disk Access/);
      assert.ok(cause.message.includes(path));
    }
    assert.deepEqual(failureTypes(error), ['config']);
    return true;
  });
});

test('a store missing a column this reader reads fails every stream by name and keeps what loaded', async (t) => {
  await using dir = await new TemporaryFiles().directory('elt-notes-center-');
  const path = join(dir.path, 'db');
  notificationCenterFixture(path);
  const run = await pipeline(
    new AppleNotificationCenterSource({ path }),
    dir.path,
    globalThis,
    t.signal,
  );
  const out = join(dir.path, 'out.sqlite');
  await run.run();
  {
    using store = open(path);
    store.exec('ALTER TABLE record DROP COLUMN style');
  }

  await assert.rejects(run.run(), (error) => {
    assert.ok(error instanceof PipelineError);
    assert.equal(error.errors.length, 4);
    for (const cause of error.errors) {
      assert.ok(Error.isError(cause));
      assert.equal(cause.name, 'MissingColumnsError');
      assert.match(cause.message, /record\.style/);
    }
    return true;
  });

  assert.equal(rows(out, 'SELECT count(*) AS n FROM notifications')[0]?.n, 3);
  assert.equal(rows(out, 'SELECT count(*) AS n FROM apps')[0]?.n, 3);
});

test('a Notification Center watch loads each commit while usernoted keeps its store open', async (t) => {
  const clock = createClock();
  await using dir = await new TemporaryFiles().directory('elt-notes-center-');
  const path = join(dir.path, 'db');
  notificationCenterFixture(path);
  const run = await pipeline(
    new AppleNotificationCenterSource({ path }),
    dir.path,
    clock,
    t.signal,
  );
  // usernoted holds its connection, and so its WAL, open the whole time.
  using usernoted = new ScratchNotificationCenter(path, { existing: true });
  const controller = new AbortController();
  const batches: Record<string, { count: number; deleted: number }>[] = [];

  const passes = run.watch({
    // A batch that never comes ends the watch, so the assertion fails.
    signal: AbortSignal.any([controller.signal, t.signal]),
  });
  for (let next = passes.next(); ;) {
    const pass = await next;
    if (pass.done) break;
    assert.equal(pass.value.kind, 'pass');
    const { outcomes } = pass.value;
    batches.push(counts(outcomes));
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
      deliver(usernoted, {
        ...scriptEditorDelivery,
        recId: 4,
        uuid: '4E000000-0000-4000-8000-000000000004',
        delivered: appleTime('2026-10-07T14:00:00.000Z'),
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

  assert.deepEqual(batches, [
    {
      notifications: { count: 3, deleted: 0 },
      apps: { count: 3, deleted: 0 },
      categories: { count: 2, deleted: 0 },
      categoryActions: { count: 2, deleted: 0 },
    },
    { ...unchanged, notifications: { count: 1, deleted: 0 } },
  ]);
});

test('this Mac’s Notification Center loads every notification and app it holds, UUIDs as Biome writes them', async (t) => {
  if (process.platform !== 'darwin') {
    t.skip('Notification Center requires macOS');
    return;
  }
  await using dir = await new TemporaryFiles().directory(
    'elt-notes-center-live-',
  );
  const out = join(dir.path, 'out.sqlite');

  try {
    await (
      await pipeline(
        new AppleNotificationCenterSource({
          path: notificationCenterStorePath(homedir()),
        }),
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
      t.skip('no Full Disk Access to the Notification Center store');
      return;
    }
    throw error;
  }

  // Counted, never printed: these are the user's own notifications. usernoted
  // delivers and withdraws by the minute, so notifications are checked by
  // shape; apps, which change rarely, by count.
  const loaded = (sql: string) => Number(rows(out, sql)[0]?.n);
  const stored = (sql: string) =>
    Number(rows(notificationCenterStorePath(homedir()), sql)[0]?.n);
  assert.equal(
    loaded('SELECT count(*) AS n FROM apps'),
    stored('SELECT count(*) AS n FROM app'),
  );
  if (loaded('SELECT count(*) AS n FROM notifications') === 0) {
    t.skip('Notification Center holds no notification to check');
    return;
  }
  assert.equal(
    loaded(
      "SELECT count(*) AS n FROM notifications WHERE uuid NOT GLOB '[0-9A-F][0-9A-F][0-9A-F][0-9A-F][0-9A-F][0-9A-F][0-9A-F][0-9A-F]-[0-9A-F][0-9A-F][0-9A-F][0-9A-F]-[0-9A-F][0-9A-F][0-9A-F][0-9A-F]-[0-9A-F][0-9A-F][0-9A-F][0-9A-F]-[0-9A-F][0-9A-F][0-9A-F][0-9A-F][0-9A-F][0-9A-F][0-9A-F][0-9A-F][0-9A-F][0-9A-F][0-9A-F][0-9A-F]'",
    ),
    0,
  );
  // Every interruption level on this Mac is one the reader names.
  assert.equal(
    loaded(
      "SELECT count(*) AS n FROM notifications WHERE interruptionLevel IS NULL AND json_extract(payload, '$.req.intrp') IS NOT NULL",
    ),
    0,
  );
  // Every archive usernoted nests decodes where it sits, rather than loading
  // as Base64: the app's userInfo and the communication context.
  assert.equal(
    loaded(
      "SELECT count(*) AS n FROM notifications WHERE (userInfo IS NOT NULL AND json_type(userInfo) <> 'object') OR json_type(payload, '$.req.usda') = 'text' OR json_type(payload, '$.req.uncc') = 'text'",
    ),
    0,
  );
});

test('a Notification Center watch keeps every stream current while usernoted changes nothing', async (t) => {
  await using dir = await new TemporaryFiles().directory(
    'elt-notes-center-current-',
  );
  const store = join(dir.path, 'db');
  notificationCenterFixture(store);
  const source = new AppleNotificationCenterSource({ path: store });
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

test('a Notification Center pass over a large store holds one notification at a time, so it loads in a small heap', async () => {
  await using dir = await new TemporaryFiles().directory(
    'elt-notes-center-large-',
  );
  const path = join(dir.path, 'db');
  {
    using store = new ScratchNotificationCenter(path);
    store.insert('app', { app_id: 1, identifier: 'com.apple.mobilesms' });
    deliver(store, messagesDelivery);
    // Every other notification copies the first one's request under its own
    // UUID, so the store is large without a plist written for each.
    store.exec(`
      WITH RECURSIVE n(i) AS (SELECT 2 UNION ALL SELECT i + 1 FROM n WHERE i < 60000)
      INSERT INTO record (rec_id, app_id, uuid, data, delivered_date, presented, style)
        SELECT i, 1, randomblob(16), (SELECT data FROM record WHERE rec_id = 1),
               ${messagesDelivery.delivered} + i, 0, 1
        FROM n;
    `);
  }
  // The import as a host runs it, in a process whose heap is far smaller
  // than the store: a pass that holds every notification, or every record it
  // keeps, at once runs out of it (it needs about 192 MB; one that reads a
  // notification at a time fits in 32). The process loads the built source from
  // this package's folder, where its dependencies resolve.
  const pass = `
    const { SemaphoreSlim } = await import('@zukhruf/async');
    const { Connection, Copy, Pipeline } = await import('@eltjs/elt');
    const { SQLiteDestination, SQLiteSyncHistory, warehouse } = await import('@eltjs/elt-sqlite');
    const { open } = await import('@zukhruf/sqlite-open');
    const { AppleNotificationCenterSource } = await import(process.env.SOURCE);
    const source = new AppleNotificationCenterSource({ path: process.env.STORE });
    const destination = new SQLiteDestination({ path: process.env.OUT + '/out.sqlite' });
    { using database = open(destination.path); warehouse.apply(database, { rows: 'keep' }); }
    const { streams } = await source.discover({ signal: AbortSignal.timeout(60_000) });
    const history = new SQLiteSyncHistory();
    await new Pipeline({ admission: new SemaphoreSlim(1), clock: globalThis,
      history,
      connections: [
        new Connection({
          name: 'notification-center',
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
    ['--max-old-space-size=64', '--input-type=module', '-e', pass],
    {
      // The package's own folder, where its dependencies resolve.
      cwd: join(import.meta.dirname, '..'),
      env: {
        ...process.env,
        SOURCE: pathToFileURL(
          join(import.meta.dirname, 'apple-notification-center-source.ts'),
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
      'SELECT count(*) AS n FROM notifications',
    ),
    [{ n: 60_000 }],
  );
});

import assert from 'node:assert/strict';
import { execFile, spawnSync } from 'node:child_process';
import { closeSync, mkdirSync, openSync } from 'node:fs';
import {
  chmod,
  mkdir,
  open as openFile,
  readFile,
  rm,
  utimes,
  writeFile,
} from 'node:fs/promises';
import { homedir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { pathToFileURL } from 'node:url';
import { type CustomPromisifyLegacy, promisify } from 'node:util';
import { deflateSync } from 'node:zlib';

import { createClock } from '@sinonjs/fake-timers';
import { ChangeWatcher, SemaphoreSlim } from '@zukhruf/async';
import {
  CheckpointStore,
  ConsumerGroup,
  type Format,
} from '@zukhruf/checkpoint';
import { SqliteDatabase } from '@zukhruf/database/sqlite';
import { TemporaryFiles } from '@zukhruf/fs';
import { RollbackJournal, open } from '@zukhruf/sqlite-open';
import { Client, FullDiskAccess } from '@zukhruf/tcc';
import { waitFor } from '@zukhruf/testing/async';

import { referenceDate } from '@eltjs/codec-apple-reference-date';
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
  type Stream,
  StreamStatus,
  readerCatalog,
  syncHistoryRelations,
} from '@eltjs/elt';
import {
  SQLiteColumns,
  SQLiteDestination,
  SQLiteSyncHistory,
  warehouse,
} from '@eltjs/elt-sqlite';
import {
  StoreUnavailableError,
  safariContainer,
  safariDirectory,
} from '@eltjs/sdk-apple-safari';
import type { ImportScope } from '@eltjs/source-apple-macos/import-scope';

import { AppleSafariSource } from './apple-safari-source.ts';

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

const command: CustomPromisifyLegacy<typeof execFile.__promisify__> = execFile;
const execute = promisify(command);

// Safari 27's own schemas on macOS 27, as its stores declare them.
const historySchema = `
CREATE TABLE history_items (id INTEGER PRIMARY KEY AUTOINCREMENT,url TEXT NOT NULL UNIQUE,domain_expansion TEXT NULL,visit_count INTEGER NOT NULL,daily_visit_counts BLOB NOT NULL,weekly_visit_counts BLOB NULL,autocomplete_triggers BLOB NULL,should_recompute_derived_visit_counts INTEGER NOT NULL,visit_count_score INTEGER NOT NULL,status_code INTEGER NOT NULL DEFAULT 0);
CREATE TABLE history_visits (id INTEGER PRIMARY KEY AUTOINCREMENT,history_item INTEGER NOT NULL REFERENCES history_items(id) ON DELETE CASCADE,visit_time REAL NOT NULL,title TEXT NULL,load_successful BOOLEAN NOT NULL DEFAULT 1,http_non_get BOOLEAN NOT NULL DEFAULT 0,synthesized BOOLEAN NOT NULL DEFAULT 0,redirect_source INTEGER NULL UNIQUE REFERENCES history_visits(id) ON DELETE CASCADE,redirect_destination INTEGER NULL UNIQUE REFERENCES history_visits(id) ON DELETE CASCADE,origin INTEGER NOT NULL DEFAULT 0,generation INTEGER NOT NULL DEFAULT 0,attributes INTEGER NOT NULL DEFAULT 0,score INTEGER NOT NULL DEFAULT 0);
CREATE TABLE history_tombstones (id INTEGER PRIMARY KEY AUTOINCREMENT,start_time REAL NOT NULL,end_time REAL NOT NULL,url TEXT,generation INTEGER NOT NULL DEFAULT 0, udid TEXT, attributes INTEGER NOT NULL DEFAULT 0);
CREATE TABLE metadata (key TEXT NOT NULL UNIQUE, value);
CREATE TABLE history_client_versions (client_version INTEGER PRIMARY KEY,last_seen REAL NOT NULL);
CREATE TABLE history_event_listeners (listener_name TEXT PRIMARY KEY NOT NULL UNIQUE,last_seen REAL NOT NULL);
CREATE TABLE history_events (id INTEGER PRIMARY KEY AUTOINCREMENT,event_type TEXT NOT NULL,event_time REAL NOT NULL,pending_listeners TEXT NOT NULL,value BLOB);
CREATE TABLE history_tags (id INTEGER PRIMARY KEY,type INTEGER NOT NULL,level INTEGER NOT NULL,identifier TEXT NOT NULL,title TEXT NOT NULL,modification_timestamp REAL NOT NULL,item_count INTEGER NOT NULL DEFAULT 0);
CREATE TABLE history_items_to_tags (history_item INTEGER NOT NULL,tag_id INTEGER NOT NULL,timestamp REAL NOT NULL,FOREIGN KEY(tag_id) REFERENCES history_tags(id) ON DELETE CASCADE,FOREIGN KEY(history_item) REFERENCES history_items(id) ON DELETE CASCADE,UNIQUE(history_item, tag_id) ON CONFLICT REPLACE);
CREATE TRIGGER increment_count_on_insert AFTER INSERT ON history_items_to_tags BEGIN  UPDATE history_tags SET item_count = item_count + 1 WHERE id = NEW.tag_id;END;
CREATE TRIGGER decrement_count_on_delete BEFORE DELETE ON history_items_to_tags BEGIN  UPDATE history_tags SET item_count = item_count - 1 WHERE id = OLD.tag_id;END;
`;

const tabsSchema = `
CREATE TABLE bookmarks (id INTEGER PRIMARY KEY AUTOINCREMENT,special_id INTEGER DEFAULT 0,parent INTEGER, type INTEGER,title TEXT,url TEXT COLLATE NOCASE,num_children INTEGER DEFAULT 0,editable INTEGER DEFAULT 1,deletable INTEGER DEFAULT 1,hidden INTEGER DEFAULT 0,hidden_ancestor_count INTEGER DEFAULT 0,order_index INTEGER NOT NULL,external_uuid TEXT UNIQUE,read INTEGER DEFAULT NULL,last_modified REAL DEFAULT NULL,server_id TEXT, sync_key TEXT,sync_data BLOB,added INTEGER DEFAULT 1,deleted INTEGER DEFAULT 0,extra_attributes BLOB DEFAULT NULL,local_attributes BLOB DEFAULT NULL,fetched_icon BOOL DEFAULT 0, icon BLOB DEFAULT NULL,dav_generation INTEGER DEFAULT 0,locally_added BOOL DEFAULT 0,archive_status INTEGER DEFAULT 0,syncable BOOL DEFAULT 1,web_filter_status INTEGER DEFAULT 0, modified_attributes UNSIGNED BIG INT DEFAULT 0, date_closed REAL DEFAULT NULL, last_selected_child INTEGER DEFAULT NULL, subtype INTEGER DEFAULT 0, cookies_uuid TEXT DEFAULT NULL, local_storage_uuid TEXT DEFAULT NULL, session_storage_uuid TEXT DEFAULT NULL, topic_title TEXT, feature_text TEXT, fetched_feature_text BOOL DEFAULT 0, is_marked_for_expiration INTEGER, FOREIGN KEY (last_selected_child) REFERENCES bookmarks (id) ON DELETE SET NULL);
CREATE TABLE windows (id INTEGER PRIMARY KEY,active_tab_group_id INTEGER DEFAULT NULL,active_profile_id INTEGER DEFAULT NULL,date_closed REAL DEFAULT NULL,extra_attributes BLOB DEFAULT NULL,is_last_session INTEGER DEFAULT 0,local_tab_group_id INTEGER DEFAULT NULL,private_tab_group_id INTEGER DEFAULT NULL,scene_id TEXT DEFAULT NULL,uuid TEXT NOT NULL UNIQUE,restoration_archive BLOB DEFAULT NULL,FOREIGN KEY (active_tab_group_id) REFERENCES bookmarks (id) ON UPDATE CASCADE ON DELETE SET NULL,FOREIGN KEY (active_profile_id) REFERENCES bookmarks (id) ON UPDATE CASCADE ON DELETE SET NULL,FOREIGN KEY (local_tab_group_id) REFERENCES bookmarks (id) ON UPDATE CASCADE ON DELETE CASCADE,FOREIGN KEY (private_tab_group_id) REFERENCES bookmarks (id) ON UPDATE CASCADE ON DELETE CASCADE);
CREATE TABLE windows_tab_groups (id INTEGER PRIMARY KEY,active_tab_id INTEGER DEFAULT NULL,tab_group_id INTEGER NOT NULL,window_id INTEGER NOT NULL,FOREIGN KEY (active_tab_id) REFERENCES bookmarks (id) ON UPDATE CASCADE ON DELETE CASCADE,FOREIGN KEY (tab_group_id) REFERENCES bookmarks (id) ON UPDATE CASCADE ON DELETE CASCADE,FOREIGN KEY (window_id) REFERENCES windows (id) ON UPDATE CASCADE ON DELETE CASCADE,UNIQUE (tab_group_id, window_id));
CREATE TABLE windows_profiles (id INTEGER PRIMARY KEY,active_tab_group_id INTEGER DEFAULT NULL,profile_id INTEGER NOT NULL,window_id INTEGER NOT NULL,FOREIGN KEY (active_tab_group_id) REFERENCES bookmarks (id) ON UPDATE CASCADE ON DELETE CASCADE,FOREIGN KEY (profile_id) REFERENCES bookmarks (id) ON UPDATE CASCADE ON DELETE CASCADE,FOREIGN KEY (window_id) REFERENCES windows (id) ON UPDATE CASCADE ON DELETE CASCADE,UNIQUE (profile_id, window_id));
CREATE TABLE windows_unnamed_tab_groups (id INTEGER PRIMARY KEY,tab_group_id INTEGER NOT NULL,window_id INTEGER NOT NULL,FOREIGN KEY (tab_group_id) REFERENCES bookmarks (id) ON UPDATE CASCADE ON DELETE CASCADE,FOREIGN KEY (window_id) REFERENCES windows (id) ON UPDATE CASCADE ON DELETE CASCADE,UNIQUE (tab_group_id, window_id));
CREATE TABLE settings (id INTEGER PRIMARY KEY, key TEXT NOT NULL, value NUMERIC NOT NULL, generation INTEGER NOT NULL, device_identifier TEXT NOT NULL, parent INTEGER, sync_data BLOB, modified INTEGER NOT NULL, deleted INTEGER NOT NULL, server_id TEXT,FOREIGN KEY (parent) REFERENCES bookmarks (id) ON UPDATE CASCADE ON DELETE SET NULL, UNIQUE (key, parent));
`;

const cloudTabsSchema = `
CREATE TABLE cloud_tab_devices (device_uuid TEXT PRIMARY KEY NOT NULL,system_fields BLOB NOT NULL,device_name TEXT,device_type_identifier TEXT,has_duplicate_device_name BOOLEAN DEFAULT 0,is_ephemeral_device BOOLEAN DEFAULT 0,last_modified REAL NOT NULL);
CREATE TABLE cloud_tabs (tab_uuid TEXT PRIMARY KEY NOT NULL,system_fields BLOB NOT NULL,device_uuid TEXT NOT NULL,position BLOB NOT NULL,title TEXT,url TEXT NOT NULL,is_showing_reader BOOLEAN DEFAULT 0,is_pinned BOOLEAN DEFAULT 0,reader_scroll_position_page_index INTEGER,scene_id TEXT,last_viewed_time REAL DEFAULT 0,topic_title TEXT,FOREIGN KEY(device_uuid) REFERENCES cloud_tab_devices(device_uuid) ON DELETE CASCADE);
CREATE TABLE cloud_tab_close_requests (close_request_uuid TEXT PRIMARY KEY NOT NULL,system_fields BLOB NOT NULL,destination_device_uuid TEXT NOT NULL,url TEXT NOT NULL,tab_uuid TEXT NOT NULL,FOREIGN KEY(destination_device_uuid) REFERENCES cloud_tab_devices(device_uuid) ON DELETE CASCADE);
CREATE TABLE metadata (key TEXT NOT NULL UNIQUE, value);
`;

const escapeXml = (value: string) =>
  value
    .replaceAll('&', '&amp;')
    .replaceAll('<', '&lt;')
    .replaceAll('>', '&gt;');

function xml(value: unknown): string {
  if (typeof value === 'string') return `<string>${escapeXml(value)}</string>`;
  if (typeof value === 'boolean') return value ? '<true/>' : '<false/>';
  if (typeof value === 'bigint') return `<integer>${value}</integer>`;
  if (typeof value === 'number')
    return Number.isInteger(value)
      ? `<integer>${value}</integer>`
      : `<real>${value}</real>`;
  if (value instanceof Date)
    return `<date>${value.toISOString().replace(/\.\d{3}Z$/, 'Z')}</date>`;
  if (value instanceof Uint8Array)
    return `<data>${Buffer.from(value).toString('base64')}</data>`;
  if (Array.isArray(value)) return `<array>${value.map(xml).join('')}</array>`;
  if (value === null || typeof value !== 'object')
    throw new TypeError(`A property list cannot hold ${String(value)}`);
  return `<dict>${Object.entries(value)
    .filter(([, item]) => item !== undefined)
    .map(([key, item]) => `<key>${escapeXml(key)}</key>${xml(item)}`)
    .join('')}</dict>`;
}

// A property list as Safari writes it: binary, converted by plutil.
async function writePlist(path: string, value: unknown): Promise<void> {
  await writeFile(
    path,
    `<?xml version="1.0" encoding="UTF-8"?><plist version="1.0">${xml(value)}</plist>`,
  );
  await execute('/usr/bin/plutil', ['-convert', 'binary1', path]);
}

async function binaryPlist(
  directory: string,
  value: unknown,
): Promise<Uint8Array> {
  const path = join(directory, `blob-${crypto.randomUUID()}.plist`);
  await writePlist(path, value);
  try {
    return new Uint8Array(await readFile(path));
  } finally {
    await rm(path);
  }
}

// Seconds since 2001-01-01, as Safari's databases store times.
const appleSeconds = (iso: string) =>
  (Date.parse(iso) - Date.UTC(2001, 0, 1)) / 1000;

const int32s = (values: readonly number[]) => {
  const bytes = new Uint8Array(values.length * 4);
  const view = new DataView(bytes.buffer);
  values.forEach((value, index) => {
    view.setInt32(index * 4, value, true);
  });
  return bytes;
};

const bookmarksPlist = {
  Title: '',
  WebBookmarkFileVersion: 1,
  WebBookmarkType: 'WebBookmarkTypeList',
  WebBookmarkUUID: 'ROOT',
  Children: [
    {
      Title: 'History',
      WebBookmarkIdentifier: 'History',
      WebBookmarkType: 'WebBookmarkTypeProxy',
      WebBookmarkUUID: 'PROXY-HISTORY',
    },
    {
      Title: 'BookmarksBar',
      WebBookmarkType: 'WebBookmarkTypeList',
      WebBookmarkUUID: 'BAR',
      Children: [
        {
          URIDictionary: { title: 'Example' },
          URLString: 'https://example.com/',
          WebBookmarkType: 'WebBookmarkTypeLeaf',
          WebBookmarkUUID: 'BM-1',
          dateAdded: new Date('2026-01-02T03:04:05Z'),
          featureText: 'An example page.',
        },
        {
          Title: 'Reading',
          WebBookmarkType: 'WebBookmarkTypeList',
          WebBookmarkUUID: 'FOLDER-1',
          Children: [
            {
              URIDictionary: { title: 'Nested' },
              URLString: 'https://example.org/nested',
              WebBookmarkType: 'WebBookmarkTypeLeaf',
              WebBookmarkUUID: 'BM-2',
            },
          ],
        },
      ],
    },
    {
      Title: 'BookmarksMenu',
      WebBookmarkType: 'WebBookmarkTypeList',
      WebBookmarkUUID: 'MENU',
      Children: [],
    },
    {
      Title: 'com.apple.ReadingList',
      ShouldOmitFromUI: true,
      WebBookmarkType: 'WebBookmarkTypeList',
      WebBookmarkUUID: 'READING-LIST',
      Children: [
        {
          ReadingList: {
            DateAdded: new Date('2026-02-01T10:00:00Z'),
            PreviewText: 'A preview',
          },
          ReadingListNonSync: {
            DateLastFetched: new Date('2026-02-01T10:05:00Z'),
            FetchResult: 1,
            Title: 'Fetched title',
            neverFetchMetadata: false,
          },
          URIDictionary: { title: 'Saved' },
          URLString: 'https://example.net/saved',
          WebBookmarkType: 'WebBookmarkTypeLeaf',
          WebBookmarkUUID: 'RL-1',
          imageURL: 'https://example.net/image.png',
        },
      ],
    },
  ],
} as const;

const distantPast = new Date('0001-01-01T00:00:00Z');

const closedTabsPlist = {
  ClosedTabOrWindowPersistentStatesVersion: '1',
  ClosedTabOrWindowPersistentStates: [
    {
      PersistentStateType: 0,
      PersistentState: {
        TabUUID: 'CT-1',
        WindowUUID: 'W-0',
        ProfileUUID: 'DefaultProfile',
        TabTitle: 'Closed alone',
        TabURL: 'https://example.com/closed',
        DateClosed: new Date('2026-03-01T12:00:00Z'),
        LastVisitTime: distantPast,
        TabIndex: 2,
        TabGroupForTab: 'G-1',
        TabGroupTypeForTabKey: true,
        AncestorTabUUIDsKey: ['CT-0'],
        IsMuted: true,
        IsDisposable: false,
        SafeToLoad: true,
        TabStateVersion: 1,
      },
    },
    {
      PersistentStateType: 1,
      PersistentState: {
        WindowUUID: 'W-1',
        ProfileUUID: 'DefaultProfile',
        DateClosed: new Date('2026-03-02T12:00:00Z'),
        IsPrivateWindow: false,
        IsPopupWindow: false,
        Miniaturized: false,
        TabBarHidden: false,
        FavoritesBarHidden: true,
        PrefersReadingListSidebarVisible: false,
        SelectedTabIndex: 1,
        SelectedPinnedTabIndex: 0,
        WindowUnifiedSidebarMode: 0,
        WindowContentRect: '{{0, 0}, {800, 600}}',
        CustomUnifiedFieldText: 'half typed',
        activeTabGroupUUID: 'G-2',
        UnnamedTabGroupUUIDs: ['G-2'],
        TabGroupsToActiveTabs: { 'G-2': 'CT-3' },
        WindowStateVersion: '1',
        TabStates: [
          {
            TabUUID: 'CT-2',
            WindowUUID: 'W-1',
            ProfileUUID: 'DefaultProfile',
            TabTitle: 'First',
            TabURL: 'https://example.com/first',
            DateClosed: new Date('2026-03-02T12:00:00Z'),
            LastVisitTime: new Date('2026-03-02T11:00:00Z'),
            TabIndex: 0,
            TabGroupForTab: 'G-2',
            TabGroupTypeForTabKey: true,
            IsMuted: false,
            IsDisposable: false,
            SafeToLoad: true,
          },
          {
            TabUUID: 'CT-3',
            WindowUUID: 'W-1',
            ProfileUUID: 'DefaultProfile',
            TabTitle: 'Second',
            TabURL: 'https://example.com/second',
            DateClosed: new Date('2026-03-02T12:00:00Z'),
            LastVisitTime: new Date('2026-03-02T11:30:00Z'),
            TabIndex: 1,
            TabGroupForTab: 'G-2',
            TabGroupTypeForTabKey: true,
            IsMuted: false,
            IsDisposable: false,
            SafeToLoad: true,
          },
        ],
      },
    },
    // The same tab closed earlier, listed again after the window.
    {
      PersistentStateType: 0,
      PersistentState: {
        TabUUID: 'CT-1',
        WindowUUID: 'W-0',
        ProfileUUID: 'DefaultProfile',
        TabTitle: 'Closed earlier',
        TabURL: 'https://example.com/closed',
        DateClosed: new Date('2026-02-01T12:00:00Z'),
        TabIndex: 5,
        TabGroupTypeForTabKey: true,
      },
    },
  ],
} as const;

// A Safari library and container holding a little of everything Safari keeps.
async function safariFixture(root: string) {
  const directory = join(root, 'Safari');
  const container = join(root, 'Container');
  await mkdir(directory, { recursive: true });
  await mkdir(container, { recursive: true });
  const triggers = await binaryPlist(root, ['exa', 'examp']);
  {
    using history = open(join(directory, 'History.db'));
    history.exec(historySchema);
    const item = history.prepare(
      'INSERT INTO history_items VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)',
    );
    item.run(
      1,
      'https://example.com/',
      null,
      2,
      int32s([20, 0]),
      null,
      null,
      0,
      40,
      0,
    );
    item.run(
      2,
      'https://example.org/',
      'www',
      1,
      int32s([0, 20]),
      int32s([80]),
      triggers,
      1,
      20,
      200,
    );
    const visit = history.prepare(
      'INSERT INTO history_visits VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)',
    );
    visit.run(
      10,
      1,
      appleSeconds('2026-01-10T09:00:00Z'),
      'Example',
      1,
      0,
      0,
      null,
      null,
      0,
      7,
      0,
      100,
    );
    visit.run(
      11,
      1,
      appleSeconds('2026-02-10T09:00:00Z'),
      '',
      1,
      1,
      0,
      null,
      null,
      1,
      8,
      2,
      50,
    );
    visit.run(
      12,
      2,
      appleSeconds('2026-02-10T09:00:01Z'),
      'Org',
      0,
      0,
      0,
      11,
      null,
      1,
      8,
      0,
      0,
    );
    history.exec(
      'UPDATE history_visits SET redirect_destination = 12 WHERE id = 11',
    );
    history
      .prepare('INSERT INTO history_tombstones VALUES (?, ?, ?, ?, ?, ?, ?)')
      .run(
        1,
        appleSeconds('2026-01-01T00:00:00Z'),
        appleSeconds('2026-01-02T00:00:00Z'),
        'https://gone.example/',
        5,
        'DEVICE-1',
        0,
      );
    history
      .prepare('INSERT INTO history_tombstones VALUES (?, ?, ?, ?, ?, ?, ?)')
      .run(
        2,
        -63_114_076_800,
        appleSeconds('2026-01-03T00:00:00Z'),
        new Uint8Array([0x42, 0x8f, 0x0a]),
        6,
        'DEVICE-1',
        65793,
      );
    history
      .prepare('INSERT INTO history_tombstones VALUES (?, ?, ?, ?, ?, ?, ?)')
      .run(
        3,
        appleSeconds('2026-01-04T10:00:00Z'),
        appleSeconds('2026-01-04T11:00:00Z'),
        null,
        7,
        'DEVICE-1',
        65793,
      );
    history
      .prepare('INSERT INTO history_tags VALUES (?, ?, ?, ?, ?, ?, ?)')
      .run(1, 1, 200, 'Q2063', 'JSON', appleSeconds('2026-01-11T00:00:00Z'), 0);
    history
      .prepare('INSERT INTO history_items_to_tags VALUES (?, ?, ?)')
      .run(1, 1, appleSeconds('2026-01-11T00:00:00Z'));
  }
  {
    using cloud = open(join(container, 'CloudTabs.db'));
    cloud.exec(cloudTabsSchema);
    const fields = new Uint8Array([0]);
    cloud
      .prepare('INSERT INTO cloud_tab_devices VALUES (?, ?, ?, ?, ?, ?, ?)')
      .run(
        'DEV-1',
        fields,
        'Phone',
        'com.apple.iphone-15-pro-5',
        0,
        0,
        appleSeconds('2026-03-03T00:00:00Z'),
      );
    const position = deflateSync(
      JSON.stringify({
        sortValues: [
          { changeID: 0, sortValue: 1500, deviceIdentifier: 'SORT-DEV' },
        ],
      }),
    );
    cloud
      .prepare(
        'INSERT INTO cloud_tabs VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)',
      )
      .run(
        'TAB-1',
        fields,
        'DEV-1',
        position,
        'Remote',
        'https://example.net/',
        0,
        1,
        null,
        'SCENE-1',
        0,
        null,
      );
    cloud
      .prepare('INSERT INTO cloud_tab_close_requests VALUES (?, ?, ?, ?, ?)')
      .run('CR-1', fields, 'DEV-1', 'https://example.net/', 'TAB-1');
  }
  {
    await mkdir(join(container, 'Profiles', 'SERVER-WORK'), {
      recursive: true,
    });
    using work = open(
      join(container, 'Profiles', 'SERVER-WORK', 'History.db'),
      { journal: new RollbackJournal() },
    );
    work.exec(historySchema);
    work
      .prepare(
        'INSERT INTO history_items VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)',
      )
      .run(
        1,
        'https://work.example/',
        null,
        1,
        int32s([20]),
        null,
        null,
        0,
        20,
        0,
      );
    work
      .prepare(
        'INSERT INTO history_visits (id, history_item, visit_time, title) VALUES (?, ?, ?, ?)',
      )
      .run(1, 1, appleSeconds('2026-02-15T08:00:00Z'), 'Work page');
  }
  await tabsFixture(root, join(container, 'SafariTabs.db'));
  const downloaded = join(root, 'Downloads', 'report.pdf');
  await mkdir(join(root, 'Downloads'), { recursive: true });
  await writeFile(downloaded, 'downloaded bytes');
  await writePlist(join(directory, 'Downloads.plist'), {
    DownloadHistory: [
      {
        DownloadEntryIdentifier: 'DL-1',
        DownloadEntryURL: 'https://example.com/report.pdf',
        DownloadEntryPath: downloaded,
        DownloadEntryProfileUUIDStringKey: 'DefaultProfile',
        DownloadEntryDateAddedKey: new Date('2026-03-04T10:00:00Z'),
        DownloadEntryDateFinishedKey: new Date('2026-03-04T10:00:01Z'),
        DownloadEntryProgressBytesSoFar: 16,
        DownloadEntryProgressTotalToLoad: 16,
        DownloadEntryRemoveWhenDoneKey: false,
        DownloadEntryBookmarkBlob: new Uint8Array([1, 2, 3]),
      },
      {
        DownloadEntryIdentifier: 'DL-2',
        DownloadEntryURL: 'https://example.com/archive.zip',
        DownloadEntryPath: join(
          root,
          'Downloads',
          'archive.zip.download',
          'archive.zip',
        ),
        DownloadEntryPostPath: join(
          root,
          'Downloads',
          'archive.zip.download',
          'archive',
          'README',
        ),
        DownloadEntryProfileUUIDStringKey: 'PROFILE-WORK',
        DownloadEntryDateAddedKey: new Date('2026-03-05T10:00:00Z'),
        DownloadEntryDateFinishedKey: new Date('2026-03-05T10:00:01Z'),
        DownloadEntryProgressBytesSoFar: 351,
        DownloadEntryProgressTotalToLoad: 351,
        DownloadEntryRemoveWhenDoneKey: false,
      },
    ],
  });
  await writePlist(join(directory, 'Bookmarks.plist'), bookmarksPlist);
  await writePlist(
    join(directory, 'RecentlyClosedTabs.plist'),
    closedTabsPlist,
  );
  // Remove history items: Manually, 365000 days, so the fixed visit dates
  // never expire.
  await mkdir(join(root, 'Preferences'));
  await writePlist(join(root, 'Preferences', 'com.apple.Safari.plist'), {
    HistoryAgeInDaysLimit: 365_000,
  });
  return { directory, container };
}

// An NSKeyedArchiver archive of one object, as Safari archives profile colors.
const archived = (
  className: string,
  fields: Record<string, number | string>,
) => {
  const keys = Object.keys(fields);
  return {
    $archiver: 'NSKeyedArchiver',
    $version: 100000,
    $top: { root: { CF$UID: 1 } },
    $objects: [
      '$null',
      {
        $class: { CF$UID: 2 + keys.length },
        ...Object.fromEntries(
          keys.map((key, index) => [key, { CF$UID: 2 + index }]),
        ),
      },
      ...keys.map((key) => fields[key]),
      { $classname: className, $classes: [className, 'NSObject'] },
    ],
  };
};

// SafariTabs.db with two profiles, a named group with a tab and a group
// Favorite, a window's own groups with an ordinary and a pinned tab, and the
// second profile's device folder, unnamed group and tab.
async function tabsFixture(root: string, path: string) {
  const plist = (value: unknown) => binaryPlist(root, value);
  const session = await plist({
    SessionHistory: {
      SessionHistoryCurrentIndex: 1,
      SessionHistoryVersion: 1,
      SessionHistoryEntries: [
        {
          SessionHistoryEntryURL: 'https://example.com/start',
          SessionHistoryEntryOriginalURL: 'http://example.com/start',
          SessionHistoryEntryTitle: 'Start',
          SessionHistoryEntryWasCreatedByJSWithoutUserInteraction: false,
          SessionHistoryEntryData: new Uint8Array([9]),
        },
        {
          SessionHistoryEntryURL: 'https://example.com/research',
          SessionHistoryEntryOriginalURL: 'https://example.com/research',
          SessionHistoryEntryTitle: 'Research',
          SessionHistoryEntryWasCreatedByJSWithoutUserInteraction: true,
          SessionHistoryEntryShouldOpenExternalURLsPolicyKey: 'allow',
        },
      ],
    },
  });
  const sessionState = new Uint8Array(4 + session.length);
  sessionState.set([0, 0, 0, 2]);
  sessionState.set(session, 4);
  const added = {
    'com.apple.Bookmark': { DateAdded: new Date('2026-03-01T09:00:00Z') },
  };
  const color = await plist(
    archived('WBSNamedColorOption', {
      colorName: 'heatherBlue',
      redComponent: 0.62,
      greenComponent: 0.72,
      blueComponent: 0.74,
      alphaComponent: 1,
    }),
  );
  using tabs = open(path);
  tabs.exec(tabsSchema);
  const row = tabs.prepare(
    'INSERT INTO bookmarks (id, parent, type, subtype, special_id, hidden, title, url, order_index, external_uuid, server_id, last_modified, last_selected_child, extra_attributes, local_attributes, topic_title) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)',
  );
  const bookmark = (
    id: number,
    parent: number | null,
    type: number,
    subtype: number,
    fields: {
      special?: number;
      hidden?: number;
      title?: string;
      url?: string;
      order?: number;
      uuid: string;
      server?: string;
      selected?: number;
      extra?: Uint8Array;
      local?: Uint8Array;
      topic?: string;
    },
  ) =>
    row.run(
      id,
      parent,
      type,
      subtype,
      fields.special ?? 0,
      fields.hidden ?? 0,
      fields.title ?? null,
      fields.url ?? null,
      fields.order ?? 0,
      fields.uuid,
      fields.server ?? null,
      appleSeconds('2026-03-02T00:00:00Z'),
      fields.selected ?? null,
      fields.extra ?? null,
      fields.local ?? null,
      fields.topic ?? null,
    );
  bookmark(0, null, 1, 0, { title: 'Root', uuid: 'Root' });
  bookmark(2, null, 1, 0, { hidden: 1, title: 'pinned', uuid: 'pinned' });
  bookmark(6, 0, 1, 2, {
    uuid: 'DefaultProfile',
    server: 'DefaultProfile',
    extra: await plist({ SymbolImageName: 'person.fill' }),
  });
  bookmark(20, 0, 1, 2, {
    title: 'Work',
    order: 1,
    uuid: 'PROFILE-WORK',
    server: 'SERVER-WORK',
    extra: await plist({
      ...added,
      SymbolImageName: 'briefcase.fill',
      CustomFavoritesFolderServerID: 'FAV-WORK',
      StartPageSectionsData: new TextEncoder().encode(
        JSON.stringify({
          Sections: [
            { Identifier: 'favoritesItemIdentifier', IsEnabled: true },
            { Identifier: 'privacyReportIdentifier', IsEnabled: false },
          ],
        }),
      ),
    }),
  });
  bookmark(21, 20, 1, 3, {
    title: 'Mac',
    uuid: 'DEVICE-FOLDER',
    extra: await plist({
      ...added,
      DeviceTypeIdentifier: 'com.apple.macbookpro',
    }),
  });
  bookmark(22, 21, 1, 0, {
    title: 'Unnamed',
    uuid: 'GROUP-WORK',
    extra: await plist({ ...added, IsUnnamed: true }),
  });
  bookmark(30, 0, 1, 0, {
    title: 'Research',
    order: 2,
    uuid: 'GROUP-NAMED',

    topic: 'Science',
    extra: await plist(added),
  });
  bookmark(31, 30, 1, 1, {
    title: 'TopScopedBookmarkList',
    uuid: 'GROUP-FAVORITES',
  });
  bookmark(32, 30, 0, 0, {
    title: 'Research',
    url: 'https://example.com/research',
    uuid: 'TAB-NAMED',
    extra: await plist({
      ...added,
      LocalTitle: 'Research here',
      DateLastViewed: new Date('2026-03-03T09:00:00Z'),
      DeviceIdentifier: 'DEVICE-1',
    }),
    local: await plist({
      WindowUUID: 'WIN-1',
      TabIndex: 0,
      IsMuted: true,
      LastAccessDate: new Date('0001-01-01T00:00:00Z'),
      LastVisitTime: new Date('2026-03-03T09:00:00Z'),
      AncestorTabUUIDsKey: ['TAB-LOCAL'],
      SessionState: sessionState,
      TabPageContextIDKey: {
        profileIdentifier: 'DefaultProfile',
        keywords: ['physics', 'lab'],
        keywordsWeights: [0.9, 0.25],
        pageLanguage: 'en',
        summary: '',
      },
    }),
  });
  bookmark(33, 31, 0, 0, {
    title: 'Pinned favorite',
    url: 'https://example.com/favorite',
    uuid: 'TAB-FAVORITE',
  });
  tabs.exec('UPDATE bookmarks SET last_selected_child = 32 WHERE id = 30');
  bookmark(40, null, 1, 0, { hidden: 1, title: 'Local', uuid: 'GROUP-LOCAL' });
  bookmark(41, null, 1, 0, {
    hidden: 1,
    title: 'Private',
    uuid: 'GROUP-PRIVATE',
  });
  bookmark(42, 40, 0, 0, {
    title: 'Local tab',
    url: 'https://example.com/local',
    uuid: 'TAB-LOCAL',
    local: await plist({ WindowUUID: 'WIN-1', TabIndex: 1 }),
  });
  bookmark(43, 2, 0, 0, {
    title: 'Mail',
    url: 'https://mail.example/inbox',
    uuid: 'TAB-PINNED',
    extra: await plist({
      IsPinned: true,
      PinnedTitle: 'Mail',
      PinnedAddress: 'https://mail.example/',
    }),
    local: await plist({
      WindowUUID: 'WIN-1',
      TabPageContextIDKey: { profileIdentifier: 'DefaultProfile' },
    }),
  });
  bookmark(50, 22, 0, 0, {
    title: 'Work tab',
    url: 'https://work.example/',
    uuid: 'TAB-WORK',
    local: await plist({
      WindowUUID: 'WIN-2',
      TabPageContextIDKey: { profileIdentifier: 'PROFILE-WORK' },
    }),
  });
  const windowState = await plist({
    WindowUUID: 'WIN-1',
    IsPrivateWindow: false,
    IsPopupWindow: false,
    Miniaturized: false,
    SelectedTabIndex: 0,
    SelectedPinnedTabIndex: 9223372036854775807n,
    TabBarHidden: false,
    FavoritesBarHidden: true,
    PrefersReadingListSidebarVisible: false,
    WindowUnifiedSidebarMode: 0,
    WindowContentRect: '{{0, 0}, {800, 600}}',
    UnnamedTabGroupUUIDs: ['GROUP-LOCAL'],
  });
  const window = tabs.prepare(
    'INSERT INTO windows (id, uuid, active_tab_group_id, active_profile_id, local_tab_group_id, private_tab_group_id, is_last_session, extra_attributes) VALUES (?, ?, ?, ?, ?, ?, ?, ?)',
  );
  window.run(1, 'WIN-1', 30, 6, 40, 41, 1, windowState);
  window.run(2, 'WIN-2', 22, 20, null, null, 1, null);
  tabs
    .prepare(
      'INSERT INTO windows_tab_groups (window_id, tab_group_id, active_tab_id) VALUES (?, ?, ?)',
    )
    .run(1, 30, 32);
  tabs
    .prepare(
      'INSERT INTO windows_unnamed_tab_groups (window_id, tab_group_id) VALUES (?, ?)',
    )
    .run(1, 40);
  tabs
    .prepare(
      'INSERT INTO windows_profiles (window_id, profile_id, active_tab_group_id) VALUES (?, ?, ?)',
    )
    .run(1, 6, 30);
  tabs
    .prepare(
      "INSERT INTO settings (key, value, generation, device_identifier, parent, modified, deleted) VALUES ('ProfileColor', ?, 2, 'DEVICE-1', 20, 0, 0)",
    )
    .run(color);
}

const rows = <T extends object>(found: Iterable<T>) =>
  [...found].map((row) => ({ ...row }));

const isRecord = (value: unknown): value is Record<string, unknown> =>
  typeof value === 'object' && value !== null && !Array.isArray(value);

// The records one full-refresh read of a stream yields, in the order Safari
// yields them.
async function readStream(
  source: AppleSafariSource,
  stream: Stream,
): Promise<Record<string, unknown>[]> {
  const messages = await Array.fromAsync(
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
  for (const message of messages)
    if (message instanceof StreamStatus && message.status === 'FAILED')
      throw message.error;
  return messages.flatMap((message) =>
    'data' in message && isRecord(message.data) ? [message.data] : [],
  );
}

// Each stream's primary keys in the order today's source yields them for
// safariFixture, joined by |.
const PRIMARY_KEY_ORDER: Readonly<Record<string, readonly string[]>> = {
  historyItems: ['DefaultProfile|1', 'DefaultProfile|2', 'PROFILE-WORK|1'],
  historyVisits: [
    'DefaultProfile|10',
    'DefaultProfile|11',
    'DefaultProfile|12',
    'PROFILE-WORK|1',
  ],
  historyTombstones: [
    'DefaultProfile|1',
    'DefaultProfile|2',
    'DefaultProfile|3',
  ],
  historyTags: ['DefaultProfile|1'],
  historyItemTags: ['DefaultProfile|1|1'],
  profiles: ['DefaultProfile', 'PROFILE-WORK'],
  profileStartPageSections: ['PROFILE-WORK|0', 'PROFILE-WORK|1'],
  windows: ['WIN-1', 'WIN-2'],
  windowProfiles: ['WIN-1|DefaultProfile'],
  windowTabGroups: ['WIN-1|GROUP-NAMED', 'WIN-1|GROUP-LOCAL'],
  tabGroups: [
    'pinned',
    'DEVICE-FOLDER',
    'GROUP-WORK',
    'GROUP-NAMED',
    'GROUP-FAVORITES',
    'GROUP-LOCAL',
    'GROUP-PRIVATE',
  ],
  tabs: ['TAB-NAMED', 'TAB-FAVORITE', 'TAB-LOCAL', 'TAB-PINNED', 'TAB-WORK'],
  tabHistoryEntries: ['TAB-NAMED|0', 'TAB-NAMED|1'],
  cloudTabDevices: ['DEV-1'],
  cloudTabs: ['TAB-1'],
  cloudTabPositions: ['TAB-1|0'],
  cloudTabCloseRequests: ['CR-1'],
  bookmarks: ['0', '1', '1/0', '1/1', '1/1/0', '2', '3'],
  readingListItems: ['3/0'],
  closedWindows: ['1'],
  closedWindowActiveTabs: ['1|G-2'],
  closedTabs: ['0|0', '1|0', '1|1', '2|0'],
  downloads: ['0', '1'],
};

// The fields of the record whose key field holds the given value.
const fieldsOf = (
  records: readonly Record<string, unknown>[],
  key: string,
  value: unknown,
  fields: readonly string[],
) => {
  const found = records.find((record) => record[key] === value);
  assert.ok(found, `no record with ${key} ${String(value)}`);
  return Object.fromEntries(fields.map((field) => [field, found[field]]));
};

// Gives the dates of a binary property list at the given instant a fraction
// of a second more, as Safari's own NSDates carry: plutil writes whole
// seconds only. A date is the marker 0x33 and a big-endian double of seconds
// since 2001-01-01.
async function addFraction(path: string, at: Date, fraction: number) {
  const bytes = await readFile(path);
  const seconds = (at.getTime() - referenceDate(0).getTime()) / 1000;
  const date = (value: number) => {
    const encoded = Buffer.alloc(9);
    encoded[0] = 0x33;
    encoded.writeDoubleBE(value, 1);
    return encoded;
  };
  const whole = date(seconds);
  const fractional = date(seconds + fraction);
  let found = bytes.indexOf(whole);
  assert.notEqual(found, -1);
  while (found !== -1) {
    fractional.copy(bytes, found);
    found = bytes.indexOf(whole, found + whole.length);
  }
  await writeFile(path, bytes);
}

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

test('Safari reads history, iCloud Tabs, bookmarks and recently closed tabs as documented views', async (t) => {
  await using scratch = await new TemporaryFiles().directory('safari-');
  const location = await safariFixture(scratch.path);
  const safari = await appleImport(
    new AppleSafariSource(location),
    join(scratch.path, 'import'),
    t.signal,
  );

  await safari.load();

  assert.deepEqual(
    (
      await new AppleSafariSource(location).discover({ signal: t.signal })
    ).streams
      .map(({ name }) => snake(name))
      .sort(),
    [
      'bookmarks',
      'closed_tabs',
      'closed_window_active_tabs',
      'closed_windows',
      'cloud_tab_close_requests',
      'cloud_tab_devices',
      'cloud_tab_positions',
      'cloud_tabs',
      'downloads',
      'history_item_tags',
      'history_items',
      'history_tags',
      'history_tombstones',
      'history_visits',
      'profile_start_page_sections',
      'profiles',
      'reading_list_items',
      'tab_groups',
      'tab_history_entries',
      'tabs',
      'window_profiles',
      'window_tab_groups',
      'windows',
    ],
  );
  // Every stream reads through its own view, and every view and column is
  // described.
  assert.deepEqual(
    rows(
      safari.read(`SELECT name FROM catalog WHERE kind = 'view' ORDER BY name`),
    )
      .map(({ name }) => name)
      .filter(
        (name) =>
          name !== readerCatalog.name &&
          !Object.values(syncHistoryRelations).some(
            (relation) => relation.name === name,
          ),
      ),
    (
      await new AppleSafariSource(location).discover({ signal: t.signal })
    ).streams
      .map(({ name }) => snake(name))
      .sort(),
  );
  assert.deepEqual(
    rows(
      safari.read(
        `SELECT kind, name FROM catalog WHERE coalesce(description, '') = ''`,
      ),
    ),
    [],
  );
  assert.deepEqual(
    rows(
      safari.read(`SELECT name, data_type FROM catalog
        WHERE name IN ('history_items.dailyVisitCounts', 'history_items.autocompleteTriggers', 'history_visits.visitedAt', 'closed_tabs.ancestorTabIds')
        ORDER BY name`),
    ),
    [
      { name: 'closed_tabs.ancestorTabIds', data_type: 'text[]' },
      {
        name: 'history_items.autocompleteTriggers',
        data_type: 'text[]',
      },
      { name: 'history_items.dailyVisitCounts', data_type: 'integer[]' },
      {
        name: 'history_visits.visitedAt',
        data_type: 'timestamp',
      },
    ],
  );
  assert.deepEqual(
    rows(
      safari.read(`SELECT id, url, "dailyVisitCounts" AS daily, "weeklyVisitCounts" AS weekly,
        "autocompleteTriggers" AS triggers, "statusCode", "derivedCountsStale"
        FROM history_items WHERE "profileId" = 'DefaultProfile' ORDER BY id`),
    ),
    [
      {
        id: 1,
        url: 'https://example.com/',
        daily: '[20,0]',
        weekly: null,
        triggers: null,
        statusCode: null,
        derivedCountsStale: 0,
      },
      {
        id: 2,
        url: 'https://example.org/',
        daily: '[0,20]',
        weekly: '[80]',
        triggers: '["exa","examp"]',
        statusCode: 200,
        derivedCountsStale: 1,
      },
    ],
  );
  // A redirect joins its two visits; an empty title reads as NULL.
  assert.deepEqual(
    rows(
      safari.read(`SELECT s.id AS source, d.id AS destination, s.title, d."loadSuccessful", s.origin, s."httpNonGet",
        strftime('%Y-%m-%dT%H:%M:%SZ', d."visitedAt") AS at
        FROM history_visits s JOIN history_visits d ON d."profileId" = s."profileId" AND d.id = s."redirectDestinationId"`),
    ),
    [
      {
        source: 11,
        destination: 12,
        title: null,
        loadSuccessful: 0,
        origin: 1,
        httpNonGet: 1,
        at: '2026-02-10T09:00:01Z',
      },
    ],
  );
  assert.deepEqual(
    rows(
      safari.read(`SELECT i.url, t.identifier, t.title FROM history_item_tags l
        JOIN history_items i ON i."profileId" = l."profileId" AND i.id = l."itemId" JOIN history_tags t ON t."profileId" = l."profileId" AND t.id = l."tagId"`),
    ),
    [{ url: 'https://example.com/', identifier: 'Q2063', title: 'JSON' }],
  );
  // Safari 27 stores a deleted URL encrypted, and an unbounded start as year 1.
  assert.deepEqual(
    rows(
      safari.read(`SELECT id, url, "encryptedUrl", "startAt" IS NULL AS unbounded, "deviceId"
        FROM history_tombstones ORDER BY id`),
    ),
    [
      {
        id: 1,
        url: 'https://gone.example/',
        encryptedUrl: null,
        unbounded: 0,
        deviceId: 'DEVICE-1',
      },
      {
        id: 2,
        url: null,
        encryptedUrl: 'Qo8K',
        unbounded: 1,
        deviceId: 'DEVICE-1',
      },
      // Clearing a time range records the range and no URL.
      {
        id: 3,
        url: null,
        encryptedUrl: null,
        unbounded: 0,
        deviceId: 'DEVICE-1',
      },
    ],
  );
  // Every profile keeps its own History.db; its rows carry the profile.
  assert.deepEqual(
    rows(
      safari.read(`SELECT v."profileId", p.title, count(*) AS visits
        FROM history_visits v JOIN profiles p ON p.id = v."profileId"
        GROUP BY 1, 2 ORDER BY 1`),
    ),
    [
      { profileId: 'DefaultProfile', title: null, visits: 3 },
      { profileId: 'PROFILE-WORK', title: 'Work', visits: 1 },
    ],
  );
  assert.deepEqual(
    rows(
      safari.read(`SELECT t.title, d.name, t.pinned, t."lastViewedAt", p."sortValue", r.id AS close_request
        FROM cloud_tabs t JOIN cloud_tab_devices d ON d.id = t."deviceId"
        JOIN cloud_tab_positions p ON p."tabId" = t.id
        JOIN cloud_tab_close_requests r ON r."tabId" = t.id`),
    ),
    [
      {
        title: 'Remote',
        name: 'Phone',
        pinned: 1,
        lastViewedAt: null,
        sortValue: 1500,
        close_request: 'CR-1',
      },
    ],
  );
  // The Reading List folder is a bookmark; its items are their own stream.
  assert.deepEqual(
    rows(
      safari.read(`SELECT b.uuid AS id, p.title AS folder, b.position, b.kind, b.title, b.url, b.hidden
        FROM bookmarks b LEFT JOIN bookmarks p ON p.path = b."parentPath" ORDER BY b.uuid`),
    ),
    [
      {
        id: 'BAR',
        folder: null,
        position: 1,
        kind: 'folder',
        title: 'BookmarksBar',
        url: null,
        hidden: 0,
      },
      {
        id: 'BM-1',
        folder: 'BookmarksBar',
        position: 0,
        kind: 'bookmark',
        title: 'Example',
        url: 'https://example.com/',
        hidden: 0,
      },
      {
        id: 'BM-2',
        folder: 'Reading',
        position: 0,
        kind: 'bookmark',
        title: 'Nested',
        url: 'https://example.org/nested',
        hidden: 0,
      },
      {
        id: 'FOLDER-1',
        folder: 'BookmarksBar',
        position: 1,
        kind: 'folder',
        title: 'Reading',
        url: null,
        hidden: 0,
      },
      {
        id: 'MENU',
        folder: null,
        position: 2,
        kind: 'folder',
        title: 'BookmarksMenu',
        url: null,
        hidden: 0,
      },
      {
        id: 'PROXY-HISTORY',
        folder: null,
        position: 0,
        kind: 'proxy',
        title: 'History',
        url: null,
        hidden: 0,
      },
      {
        id: 'READING-LIST',
        folder: null,
        position: 3,
        kind: 'folder',
        title: 'com.apple.ReadingList',
        url: null,
        hidden: 1,
      },
    ],
  );
  assert.deepEqual(
    rows(
      safari.read(
        `SELECT path, uuid, title, "fetchedTitle", "previewText", "lastViewedAt", "fetchResult" FROM reading_list_items`,
      ),
    ),
    [
      {
        path: '3/0',
        uuid: 'RL-1',
        title: 'Saved',
        fetchedTitle: 'Fetched title',
        previewText: 'A preview',
        lastViewedAt: null,
        fetchResult: 1,
      },
    ],
  );
  // A tab closed on its own keeps no window; year 1 means never visited. A
  // tab closed again is listed again.
  assert.deepEqual(
    rows(
      safari.read(`SELECT t."tabId", t."entryPosition", t.position, w."windowId", t."lastVisitedAt" IS NULL AS never,
        t."ancestorTabIds" AS ancestors, w."addressFieldText", a."tabId" = t."tabId" AS active
        FROM closed_tabs t LEFT JOIN closed_windows w ON w.position = t."entryPosition"
        LEFT JOIN closed_window_active_tabs a ON a."windowPosition" = w.position ORDER BY t."entryPosition", t.position`),
    ),
    [
      {
        tabId: 'CT-1',
        entryPosition: 0,
        position: 0,
        windowId: null,
        never: 1,
        ancestors: '["CT-0"]',
        addressFieldText: null,
        active: null,
      },
      {
        tabId: 'CT-2',
        entryPosition: 1,
        position: 0,
        windowId: 'W-1',
        never: 0,
        ancestors: '[]',
        addressFieldText: 'half typed',
        active: 0,
      },
      {
        tabId: 'CT-3',
        entryPosition: 1,
        position: 1,
        windowId: 'W-1',
        never: 0,
        ancestors: '[]',
        addressFieldText: 'half typed',
        active: 1,
      },
      {
        tabId: 'CT-1',
        entryPosition: 2,
        position: 0,
        windowId: null,
        never: 1,
        ancestors: '[]',
        addressFieldText: null,
        active: null,
      },
    ],
  );
});

test('Safari reads profiles, windows, tab groups, tabs with their back and forward lists, and downloads with their files', async (t) => {
  await using scratch = await new TemporaryFiles().directory('safari-');
  const location = await safariFixture(scratch.path);
  const safari = await appleImport(
    new AppleSafariSource(location),
    join(scratch.path, 'import'),
    t.signal,
  );

  await safari.load();

  assert.deepEqual(
    rows(
      safari.read(`SELECT id, "serverId", title, symbol, "colorName", red, alpha, "favoritesFolderServerId"
        FROM profiles ORDER BY position`),
    ),
    [
      {
        id: 'DefaultProfile',
        serverId: 'DefaultProfile',
        title: null,
        symbol: 'person.fill',
        colorName: null,
        red: null,
        alpha: null,
        favoritesFolderServerId: null,
      },
      {
        id: 'PROFILE-WORK',
        serverId: 'SERVER-WORK',
        title: 'Work',
        symbol: 'briefcase.fill',
        colorName: 'heatherBlue',
        red: 0.62,
        alpha: 1,
        favoritesFolderServerId: 'FAV-WORK',
      },
    ],
  );
  assert.deepEqual(
    rows(
      safari.read(
        `SELECT identifier, enabled FROM profile_start_page_sections WHERE "profileId" = 'PROFILE-WORK' ORDER BY position`,
      ),
    ),
    [
      { identifier: 'favoritesItemIdentifier', enabled: 1 },
      { identifier: 'privacyReportIdentifier', enabled: 0 },
    ],
  );
  assert.deepEqual(
    rows(
      safari.read(`SELECT id, kind, "profileId", "parentId", title, "lastSelectedTabId", "deviceType", topic
        FROM tab_groups ORDER BY id`),
    ),
    [
      {
        id: 'DEVICE-FOLDER',
        kind: 'device',
        profileId: 'PROFILE-WORK',
        parentId: 'PROFILE-WORK',
        title: 'Mac',
        lastSelectedTabId: null,
        deviceType: 'com.apple.macbookpro',
        topic: null,
      },
      {
        id: 'GROUP-FAVORITES',
        kind: 'favorites',
        profileId: 'DefaultProfile',
        parentId: 'GROUP-NAMED',
        title: 'TopScopedBookmarkList',
        lastSelectedTabId: null,
        deviceType: null,
        topic: null,
      },
      {
        id: 'GROUP-LOCAL',
        kind: 'local',
        profileId: 'DefaultProfile',
        parentId: null,
        title: 'Local',
        lastSelectedTabId: null,
        deviceType: null,
        topic: null,
      },
      {
        id: 'GROUP-NAMED',
        kind: 'named',
        profileId: 'DefaultProfile',
        parentId: null,
        title: 'Research',
        lastSelectedTabId: 'TAB-NAMED',
        deviceType: null,
        topic: 'Science',
      },
      {
        id: 'GROUP-PRIVATE',
        kind: 'private',
        profileId: 'DefaultProfile',
        parentId: null,
        title: 'Private',
        lastSelectedTabId: null,
        deviceType: null,
        topic: null,
      },
      {
        id: 'GROUP-WORK',
        kind: 'unnamed',
        profileId: 'PROFILE-WORK',
        parentId: 'DEVICE-FOLDER',
        title: 'Unnamed',
        lastSelectedTabId: null,
        deviceType: null,
        topic: null,
      },
      {
        id: 'pinned',
        kind: 'pinned',
        profileId: null,
        parentId: null,
        title: 'pinned',
        lastSelectedTabId: null,
        deviceType: null,
        topic: null,
      },
    ],
  );
  assert.deepEqual(
    rows(
      safari.read(`SELECT id, kind, "profileId", "tabGroupId", "windowId", pinned, "pinnedUrl", muted,
        "lastAccessedAt", "localTitle", "pageKeywords" AS keywords, "pageKeywordWeights" AS weights,
        "pageSummary", "ancestorTabIds" AS ancestors
        FROM tabs ORDER BY id`),
    ),
    [
      {
        id: 'TAB-FAVORITE',
        kind: 'favorite',
        profileId: 'DefaultProfile',
        tabGroupId: 'GROUP-FAVORITES',
        windowId: null,
        pinned: 0,
        pinnedUrl: null,
        muted: 0,
        lastAccessedAt: null,
        localTitle: null,
        keywords: '[]',
        weights: '[]',
        pageSummary: null,
        ancestors: '[]',
      },
      {
        id: 'TAB-LOCAL',
        kind: 'tab',
        profileId: 'DefaultProfile',
        tabGroupId: 'GROUP-LOCAL',
        windowId: 'WIN-1',
        pinned: 0,
        pinnedUrl: null,
        muted: 0,
        lastAccessedAt: null,
        localTitle: null,
        keywords: '[]',
        weights: '[]',
        pageSummary: null,
        ancestors: '[]',
      },
      {
        id: 'TAB-NAMED',
        kind: 'tab',
        profileId: 'DefaultProfile',
        tabGroupId: 'GROUP-NAMED',
        windowId: 'WIN-1',
        pinned: 0,
        pinnedUrl: null,
        muted: 1,
        lastAccessedAt: null,
        localTitle: 'Research here',
        keywords: '["physics","lab"]',
        weights: '[0.9,0.25]',
        pageSummary: null,
        ancestors: '["TAB-LOCAL"]',
      },
      {
        id: 'TAB-PINNED',
        kind: 'tab',
        profileId: 'DefaultProfile',
        tabGroupId: 'pinned',
        windowId: 'WIN-1',
        pinned: 1,
        pinnedUrl: 'https://mail.example/',
        muted: 0,
        lastAccessedAt: null,
        localTitle: null,
        keywords: '[]',
        weights: '[]',
        pageSummary: null,
        ancestors: '[]',
      },
      {
        id: 'TAB-WORK',
        kind: 'tab',
        profileId: 'PROFILE-WORK',
        tabGroupId: 'GROUP-WORK',
        windowId: 'WIN-2',
        pinned: 0,
        pinnedUrl: null,
        muted: 0,
        lastAccessedAt: null,
        localTitle: null,
        keywords: '[]',
        weights: '[]',
        pageSummary: null,
        ancestors: '[]',
      },
    ],
  );
  assert.deepEqual(
    rows(
      safari.read(`SELECT position, current, url, "originalUrl", "scriptCreated", "externalUrlPolicy"
        FROM tab_history_entries WHERE "tabId" = 'TAB-NAMED' ORDER BY position`),
    ),
    [
      {
        position: 0,
        current: 0,
        url: 'https://example.com/start',
        originalUrl: 'http://example.com/start',
        scriptCreated: 0,
        externalUrlPolicy: null,
      },
      {
        position: 1,
        current: 1,
        url: 'https://example.com/research',
        originalUrl: 'https://example.com/research',
        scriptCreated: 1,
        externalUrlPolicy: 'allow',
      },
    ],
  );
  // A window names its profile, groups and state; NSNotFound reads as NULL.
  assert.deepEqual(
    rows(
      safari.read(`SELECT w.id, w."profileId", w."activeTabGroupId", w."localTabGroupId", w."privateTabGroupId",
        w."selectedPinnedTabIndex", w."favoritesBarHidden", w."unnamedTabGroupIds" AS unnamed,
        g."activeTabId", p."activeTabGroupId" AS profile_group
        FROM windows w
        LEFT JOIN window_tab_groups g ON g."windowId" = w.id AND g."tabGroupId" = w."activeTabGroupId"
        LEFT JOIN window_profiles p ON p."windowId" = w.id ORDER BY w.id`),
    ),
    [
      {
        id: 'WIN-1',
        profileId: 'DefaultProfile',
        activeTabGroupId: 'GROUP-NAMED',
        localTabGroupId: 'GROUP-LOCAL',
        privateTabGroupId: 'GROUP-PRIVATE',
        selectedPinnedTabIndex: null,
        favoritesBarHidden: 1,
        unnamed: '["GROUP-LOCAL"]',
        activeTabId: 'TAB-NAMED',
        profile_group: 'GROUP-NAMED',
      },
      {
        id: 'WIN-2',
        profileId: 'PROFILE-WORK',
        activeTabGroupId: 'GROUP-WORK',
        localTabGroupId: null,
        privateTabGroupId: null,
        selectedPinnedTabIndex: null,
        favoritesBarHidden: 0,
        unnamed: '[]',
        activeTabId: null,
        profile_group: null,
      },
    ],
  );
  assert.deepEqual(
    rows(
      safari.read(
        `SELECT "windowId", "tabGroupId", "activeTabId", unnamed FROM window_tab_groups ORDER BY 2`,
      ),
    ),
    [
      {
        windowId: 'WIN-1',
        tabGroupId: 'GROUP-LOCAL',
        activeTabId: null,
        unnamed: 1,
      },
      {
        windowId: 'WIN-1',
        tabGroupId: 'GROUP-NAMED',
        activeTabId: 'TAB-NAMED',
        unnamed: 0,
      },
    ],
  );
  // A download still on disk is stored; an archive Safari opened is gone.
  const downloads = rows(
    safari.read(`SELECT position, identifier, "profileId", "availableLocally", "openedPath" IS NOT NULL AS opened, "attachmentRef"
      FROM downloads ORDER BY position`),
  );
  assert.deepEqual(
    downloads.map(({ attachmentRef: _, ...download }) => download),
    [
      {
        position: 0,
        identifier: 'DL-1',
        profileId: 'DefaultProfile',
        availableLocally: 1,
        opened: 0,
      },
      {
        position: 1,
        identifier: 'DL-2',
        profileId: 'PROFILE-WORK',
        availableLocally: 0,
        opened: 1,
      },
    ],
  );
  assert.equal(
    await readFile(
      join(
        scratch.path,
        'import',
        'files',
        String(downloads[0]?.attachmentRef),
      ),
      'utf8',
    ),
    'downloaded bytes',
  );
  assert.equal(downloads[1]?.attachmentRef, null);
});

// The streams of the stores Safari syncs from iCloud only while it runs.
const historyStreams = [
  'historyItems',
  'historyVisits',
  'historyTags',
  'historyItemTags',
  'historyTombstones',
];
const cloudTabStreams = [
  'cloudTabs',
  'cloudTabPositions',
  'cloudTabDevices',
  'cloudTabCloseRequests',
];

// A running Safari keeps history and cloud tabs current, so their bound shows
// only while it is closed, as on a Mac whose user browses elsewhere.
const safariRuns = () =>
  spawnSync('/usr/bin/pgrep', ['-x', 'Safari']).status === 0;

// A Safari database as Safari leaves it when it quits: last written then,
// and read later.
async function leftBySafari(path: string, written: string) {
  await utimes(path, new Date('2026-10-22T09:00:00.000Z'), new Date(written));
}

test('while Safari is closed, its history and iCloud Tabs are current only as of its last write to them, and its other streams as of the pass', async (t) => {
  if (safariRuns()) {
    t.skip('Safari runs');
    return;
  }
  await using scratch = await new TemporaryFiles().directory('safari-');
  const location = await safariFixture(scratch.path);
  // Safari wrote iCloud Tabs last, then quit.
  await leftBySafari(
    join(location.directory, 'History.db'),
    '2026-10-20T10:40:00.000Z',
  );
  await leftBySafari(
    join(location.container, 'Profiles', 'SERVER-WORK', 'History.db'),
    '2026-10-20T10:42:21.000Z',
  );
  await leftBySafari(
    join(location.container, 'CloudTabs.db'),
    '2026-10-20T10:42:22.000Z',
  );
  const safari = await appleImport(
    new AppleSafariSource(location),
    join(scratch.path, 'import'),
    t.signal,
  );

  await safari.load();

  const [pass] = safari.read('SELECT started_at FROM sync_attempts');
  const current = Object.fromEntries(
    safari
      .read('SELECT stream, current_as_of FROM stream_status')
      .map(({ stream, current_as_of }) => [String(stream), current_as_of]),
  );
  assert.deepEqual(
    current,
    Object.fromEntries(
      Object.keys(current).map((stream) => [
        stream,
        historyStreams.includes(stream) || cloudTabStreams.includes(stream)
          ? '2026-10-20T10:42:22.000Z'
          : pass?.started_at,
      ]),
    ),
  );
  assert.ok(
    Object.keys(current).length >
      historyStreams.length + cloudTabStreams.length,
  );
});

test('Safari follows each store on its own: a rerun writes nothing, and edits and deletions land', async (t) => {
  await using scratch = await new TemporaryFiles().directory('safari-');
  const location = await safariFixture(scratch.path);
  const safari = await appleImport(
    new AppleSafariSource(location),
    join(scratch.path, 'import'),
    t.signal,
  );
  // What a load committed to the visits and bookmarks it copied.
  const written = (loaded: Awaited<ReturnType<typeof safari.load>>) =>
    Object.fromEntries(
      loaded
        .filter(({ copy }) =>
          ['historyVisits', 'bookmarks'].includes(copy.from.name),
        )
        .map(({ copy, count, deleted }) => [
          copy.from.name,
          { count, deleted },
        ]),
    );
  const first = written(await safari.load());

  const unchanged = written(await safari.load());
  {
    using history = open(join(location.directory, 'History.db'));
    history.exec('DELETE FROM history_visits WHERE id = 10');
    history.exec('UPDATE history_items SET visit_count = 3 WHERE id = 2');
  }
  {
    using cloud = open(join(location.container, 'CloudTabs.db'));
    cloud.exec('DELETE FROM cloud_tab_devices');
  }
  await writePlist(join(location.directory, 'Bookmarks.plist'), {
    ...bookmarksPlist,
    Children: bookmarksPlist.Children.map((folder) =>
      folder.WebBookmarkUUID === 'BAR' && 'Children' in folder
        ? { ...folder, Children: folder.Children.slice(1) }
        : folder,
    ),
  });
  await writePlist(join(location.directory, 'RecentlyClosedTabs.plist'), {
    ...closedTabsPlist,
    ClosedTabOrWindowPersistentStates:
      closedTabsPlist.ClosedTabOrWindowPersistentStates.slice(1, 2),
  });
  await safari.load();

  assert.deepEqual(first, {
    historyVisits: { count: 4, deleted: 0 },
    bookmarks: { count: 7, deleted: 0 },
  });
  assert.deepEqual(unchanged, {
    historyVisits: { count: 0, deleted: 0 },
    bookmarks: { count: 0, deleted: 0 },
  });
  assert.deepEqual(
    safari
      .read(
        `SELECT id FROM history_visits WHERE "profileId" = 'DefaultProfile' ORDER BY id`,
      )
      .map(({ id }) => id),
    [11, 12],
  );
  assert.deepEqual(
    rows(
      safari.read(
        `SELECT id, "visitCount" FROM history_items WHERE "profileId" = 'DefaultProfile' ORDER BY id`,
      ),
    ),
    [
      { id: 1, visitCount: 2 },
      { id: 2, visitCount: 3 },
    ],
  );
  assert.deepEqual(
    rows(
      safari.read(`SELECT (SELECT count(*) FROM cloud_tabs) AS tabs,
        (SELECT count(*) FROM cloud_tab_positions) AS positions,
        (SELECT count(*) FROM cloud_tab_devices) AS devices`),
    ),
    [{ tabs: 0, positions: 0, devices: 0 }],
  );
  assert.deepEqual(
    safari
      .read(`SELECT uuid FROM bookmarks WHERE kind = 'bookmark' ORDER BY uuid`)
      .map(({ uuid }) => uuid),
    ['BM-2'],
  );
  assert.deepEqual(
    safari
      .read(`SELECT "tabId" FROM closed_tabs ORDER BY "tabId"`)
      .map(({ tabId }) => tabId),
    ['CT-2', 'CT-3'],
  );
});

test('Safari history keeps the visits and URLs Safari expires under its history setting, and deletes what was removed within it', async (t) => {
  await using scratch = await new TemporaryFiles().directory('safari-');
  const location = await safariFixture(scratch.path);
  await writePlist(
    join(scratch.path, 'Preferences', 'com.apple.Safari.plist'),
    { HistoryAgeInDaysLimit: 7 },
  );
  const daysAgo = (days: number) =>
    appleSeconds(new Date(Date.now() - days * 86_400_000).toISOString());
  {
    using history = open(join(location.directory, 'History.db'));
    history.exec(`INSERT INTO history_items (id, url, visit_count, daily_visit_counts, should_recompute_derived_visit_counts, visit_count_score)
      VALUES (3, 'https://expired.example/', 1, x'', 0, 0), (4, 'https://removed.example/', 1, x'', 0, 0)`);
    history
      .prepare(
        'INSERT INTO history_visits (id, history_item, visit_time) VALUES (?, ?, ?), (?, ?, ?)',
      )
      .run(30, 3, daysAgo(30), 31, 4, daysAgo(2));
  }
  const safari = await appleImport(
    new AppleSafariSource(location),
    join(scratch.path, 'import'),
    t.signal,
  );
  const history = () =>
    safari
      .read(
        `SELECT 'visit ' || id AS row FROM history_visits WHERE id >= 30
         UNION ALL SELECT 'item ' || id FROM history_items WHERE id >= 3 ORDER BY row`,
      )
      .map(({ row }) => row);
  await safari.load();
  assert.deepEqual(history(), ['item 3', 'item 4', 'visit 30', 'visit 31']);

  // Safari expires the month-old visit with its URL, past its week; the
  // two-day-old visit was removed within it.
  {
    using database = open(join(location.directory, 'History.db'));
    database.exec(
      'DELETE FROM history_visits WHERE id IN (30, 31); DELETE FROM history_items WHERE id IN (3, 4)',
    );
  }
  const loaded = await safari.load();

  assert.deepEqual(
    loaded
      .filter(({ copy }) =>
        ['historyVisits', 'historyItems'].includes(copy.from.name),
      )
      .map(({ copy, deleted }) => [copy.from.name, deleted]),
    [
      ['historyItems', 1],
      ['historyVisits', 1],
    ],
  );
  assert.deepEqual(history(), ['item 3', 'visit 30']);

  // Safari reads a stored limit below 1 as one day, so a two-day-old visit it
  // drops has expired.
  await writePlist(
    join(scratch.path, 'Preferences', 'com.apple.Safari.plist'),
    { HistoryAgeInDaysLimit: 0 },
  );
  {
    using database = open(join(location.directory, 'History.db'));
    database.exec(`INSERT INTO history_items (id, url, visit_count, daily_visit_counts, should_recompute_derived_visit_counts, visit_count_score)
      VALUES (5, 'https://yesterday.example/', 1, x'', 0, 0)`);
    database
      .prepare(
        'INSERT INTO history_visits (id, history_item, visit_time) VALUES (?, ?, ?)',
      )
      .run(32, 5, daysAgo(2));
  }
  await safari.load();
  {
    using database = open(join(location.directory, 'History.db'));
    database.exec(
      'DELETE FROM history_visits WHERE id = 32; DELETE FROM history_items WHERE id = 5',
    );
  }
  const clamped = await safari.load();

  assert.deepEqual(
    clamped
      .filter(({ copy }) =>
        ['historyVisits', 'historyItems'].includes(copy.from.name),
      )
      .map(({ copy, deleted }) => [copy.from.name, deleted]),
    [
      ['historyItems', 0],
      ['historyVisits', 0],
    ],
  );
  assert.deepEqual(history(), ['item 3', 'item 5', 'visit 30', 'visit 32']);
});

test('Safari scope keeps the chosen profiles and visit dates, and leaves unattributed data whole', async (t) => {
  await using scratch = await new TemporaryFiles().directory('safari-');
  const location = await safariFixture(scratch.path);
  // Each selection is its own import, as a host replaces one whose
  // selection changed.
  const counts = async (scope: ImportScope) => {
    const safari = await appleImport(
      new AppleSafariSource({ ...location, scope }),
      (
        await new TemporaryFiles().directory('import-', {
          parent: scratch.path,
        })
      ).path,
      t.signal,
    );
    await safari.load();
    return rows(
      safari.read(`SELECT (SELECT count(*) FROM history_visits) AS visits,
        (SELECT count(*) FROM history_items) AS items,
        (SELECT count(*) FROM history_tags) AS tags,
        (SELECT count(*) FROM history_tombstones) AS tombstones,
        (SELECT count(*) FROM closed_tabs) AS closed,
        (SELECT count(*) FROM tabs) AS tabs,
        (SELECT count(*) FROM tab_groups) AS groups,
        (SELECT count(*) FROM downloads) AS downloads,
        (SELECT count(*) FROM bookmarks) AS bookmarks,
        (SELECT count(*) FROM cloud_tabs) AS cloud`),
    )[0];
  };

  const february = await counts({
    startAt: '2026-02-01T00:00:00.000Z',
    endAt: '2026-03-01T00:00:00.000Z',
  });
  const otherProfile = await counts({ collectionIds: ['ANOTHER-PROFILE'] });
  const defaultProfile = await counts({ collectionIds: ['DefaultProfile'] });
  const work = await counts({ collectionIds: ['PROFILE-WORK'] });

  // Dates select visits, and the items and tags they reach, in every profile.
  assert.deepEqual(february, {
    visits: 3,
    items: 3,
    tags: 1,
    tombstones: 3,
    closed: 4,
    tabs: 5,
    groups: 7,
    downloads: 2,
    bookmarks: 7,
    cloud: 1,
  });
  assert.deepEqual(otherProfile, {
    visits: 0,
    items: 0,
    tags: 0,
    tombstones: 0,
    closed: 0,
    tabs: 0,
    groups: 1,
    downloads: 0,
    bookmarks: 7,
    cloud: 1,
  });
  assert.deepEqual(defaultProfile, {
    visits: 3,
    items: 2,
    tags: 1,
    tombstones: 3,
    closed: 4,
    tabs: 4,
    groups: 5,
    downloads: 1,
    bookmarks: 7,
    cloud: 1,
  });
  assert.deepEqual(work, {
    visits: 1,
    items: 1,
    tags: 0,
    tombstones: 0,
    closed: 0,
    tabs: 1,
    groups: 3,
    downloads: 1,
    bookmarks: 7,
    cloud: 1,
  });
});

test(
  'Safari names Full Disk Access for a Bookmarks.plist it may not read, fails only the bookmark streams, and keeps the rows it had',
  {
    // chmod denies nothing on Windows, and nothing to root.
    skip: process.platform === 'win32' || process.getuid?.() === 0,
  },
  async (t) => {
    await using scratch = await new TemporaryFiles().directory('safari-');
    const location = await safariFixture(scratch.path);
    const source = new AppleSafariSource(location);
    const safari = await appleImport(
      source,
      join(scratch.path, 'import'),
      t.signal,
    );
    await safari.load();
    // chmod stands in for macOS withholding Full Disk Access: the read of the
    // file is refused with EACCES where a privacy denial gives EPERM, and the
    // file is there for both.
    const bookmarks = join(location.directory, 'Bookmarks.plist');
    await using denial = new AsyncDisposableStack();
    await chmod(bookmarks, 0o000);
    denial.defer(() => chmod(bookmarks, 0o644));

    const failure = await safari.load().then(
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
    // The store fails only its own streams.
    assert.deepEqual(Object.keys(failed).sort(), [
      'bookmarks',
      'readingListItems',
    ]);
    assert.match(
      failed.bookmarks ?? '',
      new RegExp(
        `Bookmarks\\.plist cannot be read\\. ${RegExp.escape(fullDiskAccess)}`,
      ),
    );
    assert.deepEqual(failedStreams(failure), {
      config: ['bookmarks', 'readingListItems'],
    });
    assert.deepEqual(
      rows(
        safari.read(`SELECT (SELECT count(*) FROM bookmarks) AS bookmarks,
        (SELECT count(*) FROM history_visits) AS visits,
        (SELECT count(*) FROM cloud_tabs) AS cloud`),
      ),
      [{ bookmarks: 7, visits: 4, cloud: 1 }],
    );
  },
);

test('Safari says Bookmarks.plist is not there, without naming Full Disk Access, fails only the bookmark streams, and keeps the rows it had', async (t) => {
  await using scratch = await new TemporaryFiles().directory('safari-');
  const location = await safariFixture(scratch.path);
  const source = new AppleSafariSource(location);
  const safari = await appleImport(
    source,
    join(scratch.path, 'import'),
    t.signal,
  );
  await safari.load();
  const bookmarks = join(location.directory, 'Bookmarks.plist');
  await rm(bookmarks);

  const failure = await safari.load().then(
    () => null,
    (error: unknown) => error,
  );

  assert.ok(failure instanceof PipelineError);
  const failed = failure.results.filter(({ failures }) => failures.length > 0);
  assert.deepEqual(failed.map(({ copy }) => copy.from.name).sort(), [
    'bookmarks',
    'readingListItems',
  ]);
  assert.deepEqual(
    failed
      .flatMap(({ failures }) => failures)
      .filter(
        ({ error }) =>
          !Error.isError(error) ||
          error.name !== 'StoreUnavailableError' ||
          !error.message.endsWith(`${bookmarks} is not there.`) ||
          error.message.includes('Full Disk Access'),
      ),
    [],
  );
  assert.deepEqual(failedStreams(failure), {
    config: ['bookmarks', 'readingListItems'],
  });
  assert.deepEqual(
    rows(
      safari.read(`SELECT (SELECT count(*) FROM bookmarks) AS bookmarks,
        (SELECT count(*) FROM history_visits) AS visits,
        (SELECT count(*) FROM cloud_tabs) AS cloud`),
    ),
    [{ bookmarks: 7, visits: 4, cloud: 1 }],
  );
});

test('Safari fails the bookmark streams with the file system error itself when a folder is where Bookmarks.plist belongs, and does not call it unavailable', async (t) => {
  await using scratch = await new TemporaryFiles().directory('safari-');
  const location = await safariFixture(scratch.path);
  const bookmarks = join(location.directory, 'Bookmarks.plist');
  await rm(bookmarks);
  await mkdir(bookmarks);
  const safari = await appleImport(
    new AppleSafariSource(location),
    join(scratch.path, 'import'),
    t.signal,
  );

  const failure = await safari.load().then(
    () => null,
    (error: unknown) => error,
  );

  assert.ok(failure instanceof PipelineError);
  assert.deepEqual(
    failure.results
      .toSorted((a, b) => (a.copy.from.name < b.copy.from.name ? -1 : 1))
      .flatMap(({ copy, failures }) =>
        failures.map(({ error }) => [
          copy.from.name,
          error instanceof StoreUnavailableError,
          Error.isError(error) && 'code' in error ? error.code : undefined,
        ]),
      ),
    [
      ['bookmarks', false, 'EISDIR'],
      ['readingListItems', false, 'EISDIR'],
    ],
  );
});

test('Safari refuses a History.db in a layout it does not know, fails only the history streams, and keeps the rows it had', async (t) => {
  await using scratch = await new TemporaryFiles().directory('safari-');
  const location = await safariFixture(scratch.path);
  const source = new AppleSafariSource(location);
  const safari = await appleImport(
    source,
    join(scratch.path, 'import'),
    t.signal,
  );
  await safari.load();
  {
    using history = open(join(location.directory, 'History.db'));
    history.exec('ALTER TABLE history_visits DROP COLUMN score');
  }

  const failure = await safari.load().then(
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
  // The store fails only its own streams.
  assert.deepEqual(Object.keys(failed).sort(), [
    'historyItemTags',
    'historyItems',
    'historyTags',
    'historyTombstones',
    'historyVisits',
  ]);
  assert.match(
    failed.historyVisits ?? '',
    /lacks the columns history_visits\.score/,
  );
  assert.deepEqual(failedStreams(failure), {
    system: [
      'historyItemTags',
      'historyItems',
      'historyTags',
      'historyTombstones',
      'historyVisits',
    ],
  });
  assert.deepEqual(
    rows(
      safari.read(`SELECT (SELECT count(*) FROM bookmarks) AS bookmarks,
        (SELECT count(*) FROM history_visits) AS visits,
        (SELECT count(*) FROM cloud_tabs) AS cloud`),
    ),
    [{ bookmarks: 7, visits: 4, cloud: 1 }],
  );
  const messages = await Array.fromAsync(
    readFromStart(
      source,
      [
        new CopyConfiguration(source.historyVisits, {
          syncMode: 'full_refresh',
          destinationSyncMode: 'overwrite',
        }),
      ],
      { clock: globalThis },
    ),
  );
  const status = messages.find(
    (message) => message instanceof StreamStatus && message.status === 'FAILED',
  );
  assert.ok(status instanceof StreamStatus);
  assert.ok(Error.isError(status.error));
  assert.equal(status.error.name, 'MissingColumnsError');
});

// A watch as the hosts run it: a pipeline over a SQLite import.
function watchSafari(
  source: AppleSafariSource,
  streams: readonly Stream[],
  directory: string,
  signal: AbortSignal,
) {
  mkdirSync(directory, { recursive: true });
  const destination = withWarehouse(
    new SQLiteDestination({
      path: join(directory, 'data.sqlite'),
    }),
  );
  return new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name: 'safari',
        source,
        destination,
        steps: streams.map(
          (stream) => new Copy(stream, destination.table(stream.name)),
        ),
      }),
    ],
    admission: new SemaphoreSlim(1),
  }).watch({ signal });
}

test('a Safari watch wakes only the streams of the store that changed, while Safari keeps its databases open', async (t) => {
  await using scratch = await new TemporaryFiles().directory('safari-');
  const location = await safariFixture(scratch.path);
  const source = new AppleSafariSource(location);
  const streams = [
    source.historyVisits,
    source.tabs,
    source.cloudTabs,
    source.bookmarks,
  ];
  // Safari holds its connections, and so its WALs, open the whole time.
  using history = open(join(location.directory, 'History.db'));
  using work = open(
    join(location.container, 'Profiles', 'SERVER-WORK', 'History.db'),
    { journal: new RollbackJournal() },
  );
  using tabs = open(join(location.container, 'SafariTabs.db'));
  const controller = new AbortController();
  const woken: string[][] = [];

  for await (const event of watchSafari(
    source,
    streams,
    join(scratch.path, 'import'),
    // A pass that never comes ends the watch, so the assertion fails.
    AbortSignal.any([controller.signal, t.signal]),
  )) {
    if (event.kind !== 'pass') continue;
    const { outcomes } = event;
    woken.push(outcomes.map(({ copy }) => copy.from.name));
    if (woken.length === 1)
      history
        .prepare(
          'INSERT INTO history_visits (history_item, visit_time) VALUES (1, ?)',
        )
        .run(appleSeconds('2026-04-01T00:00:00Z'));
    else if (woken.length === 2)
      await writePlist(join(location.directory, 'Bookmarks.plist'), {
        ...bookmarksPlist,
        Children: bookmarksPlist.Children.slice(0, 1),
      });
    else if (woken.length === 3)
      work
        .prepare(
          'INSERT INTO history_visits (history_item, visit_time) VALUES (1, ?)',
        )
        .run(appleSeconds('2026-04-02T00:00:00Z'));
    else if (woken.length === 4)
      tabs.exec("UPDATE bookmarks SET title = 'Renamed' WHERE id = 42");
    else controller.abort();
  }

  assert.deepEqual(woken, [
    ['historyVisits', 'tabs', 'cloudTabs', 'bookmarks'],
    ['historyVisits'],
    ['bookmarks'],
    ['historyVisits'],
    ['tabs'],
  ]);
});

test('Safari reads a value it keeps in two places from either, and a blank one as absent', async () => {
  await using scratch = await new TemporaryFiles().directory('safari-');
  const location = await safariFixture(scratch.path);
  const plist = (value: unknown) => binaryPlist(scratch.path, value);
  const closedHere = new Date('2026-03-04T05:06:07Z');
  {
    using tabs = open(join(location.container, 'SafariTabs.db'));
    const tab = tabs.prepare(
      'INSERT INTO bookmarks (id, parent, type, title, url, order_index, external_uuid, extra_attributes, local_attributes, topic_title, date_closed) VALUES (?, ?, 0, ?, ?, ?, ?, ?, ?, ?, ?)',
    );
    // Pinned only on this Mac, with blank synced values and topic.
    tab.run(
      60,
      2,
      'Locally pinned',
      'https://local.example/page',
      3,
      'TAB-LOCAL-PIN',
      await plist({ PinnedTitle: '', PinnedAddress: '' }),
      await plist({
        WindowUUID: 'WIN-1',
        IsPinned: true,
        PinnedPageTitle: 'Local pin',
        PinnedPageURL: 'https://local.example/',
        TabPageContextIDKey: {
          profileIdentifier: 'DefaultProfile',
          topicID: 'Gardening',
        },
      }),
      '',
      null,
    );
    // Closed, as only this Mac records it.
    tab.run(
      61,
      40,
      'Closed here',
      'https://example.com/closed-here',
      4,
      'TAB-CLOSED-LOCAL',
      null,
      await plist({ WindowUUID: 'WIN-1', DateClosed: closedHere }),
      null,
      null,
    );
    // Closed in both places: the database's time wins.
    tab.run(
      62,
      40,
      'Closed twice',
      'https://example.com/closed-twice',
      5,
      'TAB-CLOSED-BOTH',
      null,
      await plist({ WindowUUID: 'WIN-1', DateClosed: closedHere }),
      null,
      appleSeconds('2026-03-05T06:07:08Z'),
    );
    const window = tabs.prepare(
      'INSERT INTO windows (id, uuid, active_profile_id, date_closed, extra_attributes) VALUES (?, ?, 6, ?, ?)',
    );
    window.run(
      3,
      'WIN-CLOSED-BOTH',
      appleSeconds('2026-03-06T00:00:00Z'),
      await plist({ DateClosed: new Date('2026-03-01T00:00:00Z') }),
    );
    window.run(
      4,
      'WIN-CLOSED-STATE',
      null,
      await plist({ DateClosed: new Date('2026-03-02T00:00:00Z') }),
    );
  }
  await writePlist(join(location.directory, 'Bookmarks.plist'), {
    ...bookmarksPlist,
    Children: bookmarksPlist.Children.map((folder) => {
      if (folder.WebBookmarkUUID === 'BAR' && 'Children' in folder)
        return {
          ...folder,
          Children: [
            ...folder.Children,
            {
              Title: '',
              URIDictionary: { title: 'From the page' },
              URLString: 'https://example.com/untitled',
              WebBookmarkType: 'WebBookmarkTypeLeaf',
              WebBookmarkUUID: 'BM-UNTITLED',
            },
          ],
        };
      if (folder.WebBookmarkUUID === 'READING-LIST' && 'Children' in folder)
        return {
          ...folder,
          Children: [
            ...folder.Children,
            {
              ReadingList: { DateAdded: new Date('2026-02-02T10:00:00Z') },
              URIDictionary: { title: 'Saved later' },
              URLString: 'https://example.net/later',
              WebBookmarkType: 'WebBookmarkTypeLeaf',
              WebBookmarkUUID: 'RL-2',
              previewText: 'From the bookmark',
            },
          ],
        };
      return folder;
    }),
  });
  const source = new AppleSafariSource(location);

  const tabs = await readStream(source, source.tabs);
  const windows = await readStream(source, source.windows);
  const bookmarks = await readStream(source, source.bookmarks);
  const readingList = await readStream(source, source.readingListItems);

  assert.deepEqual(
    fieldsOf(tabs, 'id', 'TAB-LOCAL-PIN', [
      'pinned',
      'pinnedTitle',
      'pinnedUrl',
      'topic',
    ]),
    {
      pinned: true,
      pinnedTitle: 'Local pin',
      pinnedUrl: 'https://local.example/',
      topic: 'Gardening',
    },
  );
  assert.deepEqual(fieldsOf(tabs, 'id', 'TAB-CLOSED-LOCAL', ['closedAt']), {
    closedAt: '2026-03-04T05:06:07.000Z',
  });
  assert.deepEqual(fieldsOf(tabs, 'id', 'TAB-CLOSED-BOTH', ['closedAt']), {
    closedAt: '2026-03-05T06:07:08.000Z',
  });
  assert.deepEqual(fieldsOf(windows, 'id', 'WIN-CLOSED-BOTH', ['closedAt']), {
    closedAt: '2026-03-06T00:00:00.000Z',
  });
  assert.deepEqual(fieldsOf(windows, 'id', 'WIN-CLOSED-STATE', ['closedAt']), {
    closedAt: '2026-03-02T00:00:00.000Z',
  });
  assert.deepEqual(fieldsOf(bookmarks, 'uuid', 'BM-UNTITLED', ['title']), {
    title: 'From the page',
  });
  assert.deepEqual(fieldsOf(readingList, 'uuid', 'RL-2', ['previewText']), {
    previewText: 'From the bookmark',
  });
});

test('Safari keeps each time as stored: database times round to the millisecond, property list dates truncate, and its sentinels read as none', async () => {
  await using scratch = await new TemporaryFiles().directory('safari-');
  const location = await safariFixture(scratch.path);
  {
    using history = open(join(location.directory, 'History.db'));
    // Safari writes REAL seconds, here 0.6 ms past a whole second.
    history
      .prepare(
        'INSERT INTO history_visits (id, history_item, visit_time) VALUES (?, ?, ?)',
      )
      .run(20, 2, appleSeconds('2026-01-20T09:00:00Z') + 0.0006);
    // An unbounded end: NSDate's distantFuture.
    history
      .prepare('INSERT INTO history_tombstones VALUES (?, ?, ?, ?, ?, ?, ?)')
      .run(
        4,
        appleSeconds('2026-01-05T00:00:00Z'),
        63_113_904_000,
        'https://forever.example/',
        8,
        'DEVICE-1',
        0,
      );
    history.exec('UPDATE history_items SET status_code = 404 WHERE id = 2');
  }
  {
    using cloud = open(join(location.container, 'CloudTabs.db'));
    cloud
      .prepare('UPDATE cloud_tabs SET last_viewed_time = ? WHERE tab_uuid = ?')
      .run(appleSeconds('2026-03-03T10:00:00Z'), 'TAB-1');
  }
  const closedTabs = join(location.directory, 'RecentlyClosedTabs.plist');
  await writePlist(closedTabs, {
    ...closedTabsPlist,
    ClosedTabOrWindowPersistentStates:
      closedTabsPlist.ClosedTabOrWindowPersistentStates.map((entry) =>
        entry.PersistentStateType === 1
          ? {
              ...entry,
              PersistentState: {
                ...entry.PersistentState,
                // NSDate's distantFuture year, which means never.
                TabStates: entry.PersistentState.TabStates.map((tab) =>
                  tab.TabUUID === 'CT-2'
                    ? {
                        ...tab,
                        LastVisitTime: new Date('4001-01-01T00:00:00Z'),
                      }
                    : tab,
                ),
              },
            }
          : entry,
      ),
  });
  await addFraction(closedTabs, new Date('2026-03-01T12:00:00Z'), 0.0006);
  const source = new AppleSafariSource(location);

  const visits = await readStream(source, source.historyVisits);
  const tombstones = await readStream(source, source.historyTombstones);
  const items = await readStream(source, source.historyItems);
  const cloudTabs = await readStream(source, source.cloudTabs);
  const closed = await readStream(source, source.closedTabs);

  assert.deepEqual(fieldsOf(visits, 'id', 20, ['visitedAt']), {
    visitedAt: '2026-01-20T09:00:00.001Z',
  });
  assert.deepEqual(fieldsOf(closed, 'tabId', 'CT-1', ['closedAt']), {
    closedAt: '2026-03-01T12:00:00.000Z',
  });
  assert.deepEqual(fieldsOf(closed, 'tabId', 'CT-2', ['lastVisitedAt']), {
    lastVisitedAt: null,
  });
  assert.deepEqual(fieldsOf(tombstones, 'id', 4, ['startAt', 'endAt']), {
    startAt: '2026-01-05T00:00:00.000Z',
    endAt: null,
  });
  assert.deepEqual(
    items
      .filter((item) => item.profileId === 'DefaultProfile')
      .map(({ id, statusCode }) => ({ id, statusCode })),
    [
      { id: 1, statusCode: null },
      { id: 2, statusCode: 404 },
    ],
  );
  assert.deepEqual(fieldsOf(cloudTabs, 'id', 'TAB-1', ['lastViewedAt']), {
    lastViewedAt: '2026-03-03T10:00:00.000Z',
  });
});

test('Safari reads its folders, window groups, tag links and closed tabs as it structures them', async () => {
  await using scratch = await new TemporaryFiles().directory('safari-');
  const location = await safariFixture(scratch.path);
  {
    using tabs = open(join(location.container, 'SafariTabs.db'));
    // A window's group that is also one of its unnamed groups.
    tabs
      .prepare(
        'INSERT INTO windows_unnamed_tab_groups (window_id, tab_group_id) VALUES (?, ?)',
      )
      .run(1, 30);
    // Built-in folders: one by its special id, two Safari names by uuid.
    const folder = tabs.prepare(
      'INSERT INTO bookmarks (id, parent, type, special_id, title, order_index, external_uuid) VALUES (?, ?, 1, ?, ?, ?, ?)',
    );
    folder.run(70, 0, 6, 'Recovered', 3, 'SPECIAL-FOLDER');
    folder.run(71, null, 0, 'privatePinned', 0, 'privatePinned');
    folder.run(72, null, 0, 'recentlyClosed', 0, 'recentlyClosed');
  }
  {
    // A tag link whose history item is gone, which a connection without
    // foreign keys, as Safari's can be, leaves behind.
    using history = open(join(location.directory, 'History.db'), {
      enableForeignKeyConstraints: false,
    });
    history
      .prepare('INSERT INTO history_items_to_tags VALUES (?, ?, ?)')
      .run(99, 1, appleSeconds('2026-01-12T00:00:00Z'));
  }
  // The same tab closed under two profiles: Work first, then the default.
  await writePlist(join(location.directory, 'RecentlyClosedTabs.plist'), {
    ...closedTabsPlist,
    ClosedTabOrWindowPersistentStates: [
      ...closedTabsPlist.ClosedTabOrWindowPersistentStates,
      {
        PersistentStateType: 0,
        PersistentState: {
          TabUUID: 'CT-9',
          WindowUUID: 'W-9',
          ProfileUUID: 'PROFILE-WORK',
          TabTitle: 'Closed at work',
          TabURL: 'https://work.example/closed',
          DateClosed: new Date('2026-03-05T12:00:00Z'),
        },
      },
      {
        PersistentStateType: 0,
        PersistentState: {
          TabUUID: 'CT-9',
          WindowUUID: 'W-9',
          ProfileUUID: 'DefaultProfile',
          TabTitle: 'Closed at home',
          TabURL: 'https://example.com/closed-home',
          DateClosed: new Date('2026-03-06T12:00:00Z'),
        },
      },
    ],
  });
  const source = new AppleSafariSource(location);
  const work = new AppleSafariSource({
    ...location,
    scope: { collectionIds: ['PROFILE-WORK'] },
  });

  const windowGroups = await readStream(source, source.windowTabGroups);
  const groups = await readStream(source, source.tabGroups);
  const itemTags = await readStream(source, source.historyItemTags);
  const closed = await readStream(source, source.closedTabs);
  const closedAtWork = await readStream(work, work.closedTabs);

  // The window's own row comes first and keeps its active tab.
  assert.deepEqual(windowGroups, [
    {
      windowId: 'WIN-1',
      tabGroupId: 'GROUP-NAMED',
      activeTabId: 'TAB-NAMED',
      unnamed: true,
    },
    {
      windowId: 'WIN-1',
      tabGroupId: 'GROUP-LOCAL',
      activeTabId: null,
      unnamed: true,
    },
  ]);
  assert.deepEqual(
    Object.fromEntries(
      groups
        .filter(({ id }) =>
          [
            'SPECIAL-FOLDER',
            'privatePinned',
            'recentlyClosed',
            'GROUP-WORK',
          ].includes(String(id)),
        )
        .map(({ id, kind }) => [String(id), kind]),
    ),
    {
      'SPECIAL-FOLDER': 'special',
      privatePinned: 'privatePinned',
      recentlyClosed: 'recentlyClosed',
      'GROUP-WORK': 'unnamed',
    },
  );
  assert.deepEqual(
    itemTags.map(({ profileId, itemId, tagId }) => ({
      profileId,
      itemId,
      tagId,
    })),
    [{ profileId: 'DefaultProfile', itemId: 1, tagId: 1 }],
  );
  // Unscoped, each close is listed at its place; scoped to Work, only its own
  // close is listed, at the same place.
  const ninth = (records: typeof closed) =>
    records
      .filter(({ tabId }) => tabId === 'CT-9')
      .map(({ entryPosition, profileId, title }) => ({
        entryPosition,
        profileId,
        title,
      }));
  assert.deepEqual(ninth(closed), [
    { entryPosition: 3, profileId: 'PROFILE-WORK', title: 'Closed at work' },
    { entryPosition: 4, profileId: 'DefaultProfile', title: 'Closed at home' },
  ]);
  assert.deepEqual(ninth(closedAtWork), [
    { entryPosition: 3, profileId: 'PROFILE-WORK', title: 'Closed at work' },
  ]);
});

// The titles a view holds, sorted, with one entry for each row.
const titles = (
  safari: Awaited<ReturnType<typeof appleImport>>,
  view: string,
  column = 'title',
) =>
  safari
    .read(`SELECT "${column}" AS title FROM ${view}`)
    .map(({ title }) => String(title))
    .sort();

test('Safari loads each entry of Recently Closed, a window and a tab that the list repeats included', async (t) => {
  await using scratch = await new TemporaryFiles().directory('safari-');
  const location = await safariFixture(scratch.path);
  const [, window] = closedTabsPlist.ClosedTabOrWindowPersistentStates;
  // Safari lists window W-1 again, with the same tab UUIDs, after it was
  // reopened and closed again.
  await writePlist(join(location.directory, 'RecentlyClosedTabs.plist'), {
    ...closedTabsPlist,
    ClosedTabOrWindowPersistentStates: [
      ...closedTabsPlist.ClosedTabOrWindowPersistentStates,
      {
        ...window,
        PersistentState: {
          ...window.PersistentState,
          DateClosed: new Date('2026-03-03T12:00:00Z'),
          CustomUnifiedFieldText: 'typed again',
          TabStates: window.PersistentState.TabStates.map((tab) => ({
            ...tab,
            TabTitle: `${tab.TabTitle} again`,
          })),
        },
      },
    ],
  });
  const safari = await appleImport(
    new AppleSafariSource(location),
    join(scratch.path, 'import'),
    t.signal,
  );

  await safari.load();

  assert.deepEqual(titles(safari, 'closed_windows', 'addressFieldText'), [
    'half typed',
    'typed again',
  ]);
  assert.deepEqual(titles(safari, 'closed_tabs'), [
    'Closed alone',
    'Closed earlier',
    'First',
    'First again',
    'Second',
    'Second again',
  ]);
  assert.deepEqual(
    rows(safari.read('SELECT count(*) AS n FROM closed_window_active_tabs')),
    [{ n: 2 }],
  );
});

test('Safari loads each node of Bookmarks.plist, a bookmark and a Reading List item that the file repeats included', async (t) => {
  await using scratch = await new TemporaryFiles().directory('safari-');
  const location = await safariFixture(scratch.path);
  const [proxy, bar, menu, readingList] = bookmarksPlist.Children;
  const [bookmark] = bar.Children;
  const [item] = readingList.Children;
  // A synced copy of BM-1 in the Bookmarks menu, and RL-1 saved twice.
  await writePlist(join(location.directory, 'Bookmarks.plist'), {
    ...bookmarksPlist,
    Children: [
      proxy,
      bar,
      {
        ...menu,
        Children: [{ ...bookmark, URIDictionary: { title: 'Copy' } }],
      },
      {
        ...readingList,
        Children: [item, { ...item, URIDictionary: { title: 'Saved again' } }],
      },
    ],
  });
  const safari = await appleImport(
    new AppleSafariSource(location),
    join(scratch.path, 'import'),
    t.signal,
  );

  await safari.load();

  assert.deepEqual(
    titles(safari, `bookmarks WHERE kind = 'bookmark' AND title IS NOT NULL`),
    ['Copy', 'Example', 'Nested'],
  );
  assert.deepEqual(titles(safari, 'reading_list_items'), [
    'Saved',
    'Saved again',
  ]);
});

test('Safari loads each entry of its Downloads list, a download that the list repeats included', async (t) => {
  await using scratch = await new TemporaryFiles().directory('safari-');
  const location = await safariFixture(scratch.path);
  // A file downloaded twice: Safari lists DL-1 again for the second copy.
  const entry = (url: string, file: string) => ({
    DownloadEntryIdentifier: 'DL-1',
    DownloadEntryURL: url,
    DownloadEntryPath: join(scratch.path, 'Downloads', file),
    DownloadEntryProfileUUIDStringKey: 'DefaultProfile',
  });
  await writePlist(join(location.directory, 'Downloads.plist'), {
    DownloadHistory: [
      entry('https://example.com/report.pdf', 'report.pdf'),
      entry('https://example.com/report.pdf', 'report-2.pdf'),
    ],
  });
  const safari = await appleImport(
    new AppleSafariSource(location),
    join(scratch.path, 'import'),
    t.signal,
  );

  await safari.load();

  assert.deepEqual(titles(safari, 'downloads', 'path'), [
    join(scratch.path, 'Downloads', 'report-2.pdf'),
    join(scratch.path, 'Downloads', 'report.pdf'),
  ]);
});

test('Safari writes every stream with its fields in schema order and its rows in store order', async (t) => {
  await using scratch = await new TemporaryFiles().directory('safari-');
  const location = await safariFixture(scratch.path);
  const source = new AppleSafariSource(location);
  const { streams } = await source.discover({ signal: t.signal });

  const read = await Promise.all(
    streams.map(async (stream) => ({
      stream,
      records: await readStream(source, stream),
    })),
  );

  assert.deepEqual(
    read.map(({ stream, records }) => [
      stream.name,
      records.map((record) => Object.keys(record)),
    ]),
    read.map(({ stream, records }) => [
      stream.name,
      records.map(() => Object.keys(stream.jsonSchema.properties ?? {})),
    ]),
  );
  assert.deepEqual(
    Object.fromEntries(
      read.map(({ stream, records }) => [
        stream.name,
        records.map((record) =>
          stream.primaryKey.map((key) => record[key]).join('|'),
        ),
      ]),
    ),
    PRIMARY_KEY_ORDER,
  );
});

test('a malformed or missing Safari value fails only the streams that read it', async (t) => {
  await using scratch = await new TemporaryFiles().directory('safari-');
  // The streams one load fails after a change to a fresh library.
  const failedAfter = async (
    name: string,
    change: (location: {
      readonly directory: string;
      readonly container: string;
    }) => Promise<void>,
  ) => {
    const root = join(scratch.path, name);
    const location = await safariFixture(root);
    await change(location);
    const safari = await appleImport(
      new AppleSafariSource(location),
      join(root, 'import'),
      t.signal,
    );
    const failure = await safari.load().then(
      () => null,
      (error: unknown) => error,
    );
    if (failure === null) return [];
    assert.ok(failure instanceof PipelineError);
    return failure.results
      .filter(({ failures }) => failures.length > 0)
      .map(({ copy }) => copy.from.name)
      .sort();
  };
  const history = [
    'historyItemTags',
    'historyItems',
    'historyTags',
    'historyTombstones',
    'historyVisits',
  ];
  const tabsStore = [
    'profileStartPageSections',
    'profiles',
    'tabGroups',
    'tabHistoryEntries',
    'tabs',
    'windowProfiles',
    'windowTabGroups',
    'windows',
  ];

  const counts = await failedAfter('counts', async ({ directory }) => {
    using database = open(join(directory, 'History.db'));
    database.exec(
      "UPDATE history_items SET daily_visit_counts = x'010203' WHERE id = 1",
    );
  });
  const position = await failedAfter('position', async ({ container }) => {
    using database = open(join(container, 'CloudTabs.db'));
    database.exec("UPDATE cloud_tabs SET position = x'00'");
  });
  const session = await failedAfter('session', async ({ container }) => {
    const local = await binaryPlist(join(scratch.path, 'session'), {
      WindowUUID: 'WIN-1',
      SessionState: new Uint8Array([0, 0, 0, 2, 1, 2, 3]),
      TabPageContextIDKey: { profileIdentifier: 'DefaultProfile' },
    });
    using database = open(join(container, 'SafariTabs.db'));
    database
      .prepare('UPDATE bookmarks SET local_attributes = ? WHERE id = 32')
      .run(local);
  });
  const layout = await failedAfter('layout', async ({ container }) => {
    using database = open(join(container, 'SafariTabs.db'));
    database.exec('ALTER TABLE windows DROP COLUMN scene_id');
  });
  const profile = await failedAfter('profile', async ({ container }) => {
    await rm(join(container, 'Profiles', 'SERVER-WORK', 'History.db'));
  });
  const limit = await failedAfter('limit', async () => {
    await writePlist(
      join(scratch.path, 'limit', 'Preferences', 'com.apple.Safari.plist'),
      { HistoryAgeInDaysLimit: 'a week' },
    );
  });

  assert.deepEqual(counts, ['historyItems']);
  assert.deepEqual(position, ['cloudTabPositions']);
  assert.deepEqual(session, ['tabHistoryEntries']);
  // History lists its profiles from SafariTabs.db, so it fails with it.
  assert.deepEqual(layout, [...history, ...tabsStore].sort());
  assert.deepEqual(profile, history);
  assert.deepEqual(limit, history);
});

test('Safari reads preferences on a path through a file as none written, and loads its history', async (t) => {
  await using scratch = await new TemporaryFiles().directory('safari-');
  const location = await safariFixture(scratch.path);
  // A file where the Preferences folder belongs: the read fails with ENOTDIR,
  // a folder on the path that is not there.
  await rm(join(scratch.path, 'Preferences'), { recursive: true });
  await writeFile(join(scratch.path, 'Preferences'), '');
  const safari = await appleImport(
    new AppleSafariSource(location),
    join(scratch.path, 'import'),
    t.signal,
  );

  await safari.load();

  assert.deepEqual(
    rows(safari.read('SELECT count(*) AS visits FROM history_visits')),
    [{ visits: 4 }],
  );
});

test(
  'Safari fails the history streams, and does not read the preferences as none written, when it may not read com.apple.Safari.plist',
  {
    // chmod denies nothing on Windows, and nothing to root.
    skip: process.platform === 'win32' || process.getuid?.() === 0,
  },
  async (t) => {
    await using scratch = await new TemporaryFiles().directory('safari-');
    const location = await safariFixture(scratch.path);
    // chmod stands in for macOS withholding Full Disk Access: the file is
    // there, and its read is refused.
    const preferences = join(
      scratch.path,
      'Preferences',
      'com.apple.Safari.plist',
    );
    await using denial = new AsyncDisposableStack();
    await chmod(preferences, 0o000);
    denial.defer(() => chmod(preferences, 0o644));
    const safari = await appleImport(
      new AppleSafariSource(location),
      join(scratch.path, 'import'),
      t.signal,
    );

    const failure = await safari.load().then(
      () => null,
      (error: unknown) => error,
    );

    assert.ok(failure instanceof PipelineError);
    const failed = failure.results.filter(
      ({ failures }) => failures.length > 0,
    );
    assert.deepEqual(failed.map(({ copy }) => copy.from.name).sort(), [
      'historyItemTags',
      'historyItems',
      'historyTags',
      'historyTombstones',
      'historyVisits',
    ]);
    assert.deepEqual(
      failed
        .flatMap(({ failures }) => failures)
        .filter(
          ({ error }) =>
            !(error instanceof StoreUnavailableError) ||
            error.missing ||
            !error.message.includes(
              `com.apple.Safari.plist cannot be read. ${fullDiskAccess}`,
            ),
        ),
      [],
    );
  },
);

test('Safari keeps a year of history when it has written no preferences', async (t) => {
  await using scratch = await new TemporaryFiles().directory('safari-');
  const location = await safariFixture(scratch.path);
  await rm(join(scratch.path, 'Preferences', 'com.apple.Safari.plist'));
  const daysAgo = (days: number) =>
    appleSeconds(new Date(Date.now() - days * 86_400_000).toISOString());
  {
    using history = open(join(location.directory, 'History.db'));
    history.exec(`INSERT INTO history_items (id, url, visit_count, daily_visit_counts, should_recompute_derived_visit_counts, visit_count_score)
      VALUES (3, 'https://older.example/', 1, x'', 0, 0), (4, 'https://newer.example/', 1, x'', 0, 0)`);
    history
      .prepare(
        'INSERT INTO history_visits (id, history_item, visit_time) VALUES (?, ?, ?), (?, ?, ?)',
      )
      .run(30, 3, daysAgo(400), 31, 4, daysAgo(100));
  }
  const safari = await appleImport(
    new AppleSafariSource(location),
    join(scratch.path, 'import'),
    t.signal,
  );
  await safari.load();
  {
    using database = open(join(location.directory, 'History.db'));
    database.exec(
      'DELETE FROM history_visits WHERE id IN (30, 31); DELETE FROM history_items WHERE id IN (3, 4)',
    );
  }

  const loaded = await safari.load();

  // The visit past a year expired with Safari's default limit and stays; the
  // one within it was removed.
  assert.deepEqual(
    loaded
      .filter(({ copy }) => copy.from.name === 'historyVisits')
      .map(({ deleted }) => deleted),
    [1],
  );
  assert.deepEqual(
    safari
      .read('SELECT id FROM history_visits WHERE id >= 30')
      .map(({ id }) => id),
    [30],
  );
});

test('a Safari watch wakes history when a profile History.db appears, and a property list’s streams when it goes and comes back', async (t) => {
  await using scratch = await new TemporaryFiles().directory('safari-');
  const location = await safariFixture(scratch.path);
  const source = new AppleSafariSource(location);
  const bookmarks = join(location.directory, 'Bookmarks.plist');
  const controller = new AbortController();
  const woken: string[][] = [];

  for await (const event of watchSafari(
    source,
    [source.historyVisits, source.bookmarks],
    join(scratch.path, 'import'),
    // A pass that never comes ends the watch, so the assertion fails.
    AbortSignal.any([controller.signal, t.signal]),
  )) {
    if (event.kind !== 'pass') continue;
    const { outcomes } = event;
    woken.push(outcomes.map(({ copy }) => copy.from.name));
    if (woken.length === 1) {
      const profile = join(location.container, 'Profiles', 'SERVER-NEW');
      await mkdir(profile);
      using created = open(join(profile, 'History.db'), {
        journal: new RollbackJournal(),
      });
      created.exec(historySchema);
    } else if (woken.length === 2) await rm(bookmarks);
    else if (woken.length === 3) await writePlist(bookmarks, bookmarksPlist);
    else controller.abort();
  }

  assert.deepEqual(woken, [
    ['historyVisits', 'bookmarks'],
    ['historyVisits'],
    ['bookmarks'],
    ['bookmarks'],
  ]);
});

test('each Safari store answers its change check while other work of the process holds every thread of the pool', async (t) => {
  await using scratch = await new TemporaryFiles().directory('safari-');
  const location = await safariFixture(scratch.path);
  const source = new AppleSafariSource(location);
  const { streams } = await source.discover({ signal: t.signal });
  const gauges = [...source.changeSignals(streams)].map(({ gauge }) => gauge);
  // An open of a FIFO for reading holds its thread until a writer opens it,
  // and 16 of them are more than the pool has.
  const fifo = join(scratch.path, 'held');
  await execute('/usr/bin/mkfifo', [fifo]);
  const held = Array.from({ length: 16 }, () => openFile(fifo, 'r'));
  const checks = new ChangeWatcher(gauges, {
    interval: 5,
    timeout: 1000,
    clock: globalThis,
  }).watch(t.signal);
  let states: (string | undefined)[];
  try {
    const { value } = await checks.next();
    states = gauges.map((gauge) => value?.get(gauge)?.state);
  } finally {
    await checks.return();
    const writer = openSync(fifo, 'r+');
    for (const file of await Promise.all(held)) await file.close();
    closeSync(writer);
  }

  assert.deepEqual(
    states,
    gauges.map(() => 'changed'),
  );
});

test('Safari reads this Mac’s stores into SQLite', async (t) => {
  if (process.platform !== 'darwin') {
    t.skip('Safari requires macOS');
    return;
  }
  await using scratch = await new TemporaryFiles().directory('safari-live-');
  const home = homedir();
  const source = new AppleSafariSource({
    directory: safariDirectory(home),
    container: safariContainer(home),
  });
  const destination = withWarehouse(
    new SQLiteDestination({
      path: join(scratch.path, 'safari.sqlite'),
    }),
  );
  const { streams } = await source.discover({ signal: t.signal });
  const syncHistory = new SQLiteSyncHistory();
  const pipeline = new Pipeline({
    clock: globalThis,
    history: syncHistory,
    connections: [
      new Connection({
        name: 'live',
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

  const outcome = await pipeline.run().then(
    (results) => results,
    (error: unknown) => error,
  );
  if (
    outcome instanceof PipelineError &&
    JSON.stringify(outcome, Object.getOwnPropertyNames(outcome)).includes(
      'StoreUnavailableError',
    )
  ) {
    t.skip('no Full Disk Access to Safari');
    return;
  }
  assert.ok(Array.isArray(outcome), String(outcome));

  using database = open(destination.path, { readOnly: true });
  const count = (table: string) =>
    Number(database.prepare(`SELECT count(*) AS n FROM "${table}"`).get()?.n);
  // History comes from this Mac's own History.db: when it holds items, so
  // does the import.
  using history = open(join(safariDirectory(home), 'History.db'), {
    readOnly: true,
  });
  const native = history
    .prepare('SELECT count(*) AS n FROM history_items')
    .get()?.n;
  const nothingImported = Number(native) > 0 && count('historyItems') === 0;
  assert.equal(nothingImported, false);
  assert.ok(count('historyVisits') >= count('historyItems'));
  assert.equal(
    count('bookmarks') > 0,
    true,
    'Safari always has its top-level bookmark folders',
  );
});

test('while Safari is closed, a Safari watch makes no pass while its stores hold still, and keeps history and iCloud Tabs current only as of Safari’s last write to them, every other stream as of each check', async (t) => {
  if (safariRuns()) {
    t.skip('Safari runs');
    return;
  }
  await using dir = await new TemporaryFiles().directory('safari-current-');
  const location = await safariFixture(dir.path);
  // Safari wrote these stores, then quit.
  const written = '2026-10-20T10:42:21.000Z';
  for (const path of [
    join(location.directory, 'History.db'),
    join(location.container, 'Profiles', 'SERVER-WORK', 'History.db'),
    join(location.container, 'CloudTabs.db'),
  ])
    await leftBySafari(path, written);
  const source = new AppleSafariSource(location);
  const data = join(dir.path, 'out.sqlite');
  const destination = withWarehouse(new SQLiteDestination({ path: data }));
  const history = new SQLiteSyncHistory();
  const { streams } = await source.discover({ signal: t.signal });
  // The pipeline's clock reads after Safari's last write.
  const clock = createClock(Date.parse('2026-10-22T00:00:00.000Z'));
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
    // The pass recorded what the source answers too, so from here a row is of
    // a check.
    {
      using database = open(data);
      database.exec('DELETE FROM _elt_stream_upstreams');
    }
    using out = open(data, { readOnly: true });
    // A pass that a check starts would come here.
    const after = watching.next();
    // The check is due once the watch waits for its next poll.
    await waitFor(() => assert.ok(clock.countTimers() > 0), {
      signal: t.signal,
      interval: 1,
    });
    await clock.tickAsync(1000);
    // Waits for a check the watch recorded, as its sync history keeps it.
    await waitFor(
      () => {
        assert.notEqual(
          out.prepare('SELECT count(*) AS n FROM _elt_stream_upstreams').get()
            ?.n,
          0,
          'the watch recorded no check',
        );
      },
      { signal: t.signal, interval: 100 },
    );
    const [pass] = out
      .prepare('SELECT started_at, completed_at FROM sync_attempts')
      .all();

    assert.equal(
      out.prepare('SELECT count(*) AS n FROM sync_attempts').get()?.n,
      1,
    );
    const status = out
      .prepare(
        'SELECT stream, status, last_successful_sync_at, current_as_of FROM stream_status',
      )
      .all();
    assert.ok(status.length > historyStreams.length + cloudTabStreams.length);
    assert.deepEqual(
      status.filter(
        (row) =>
          row.status !== 'succeeded' ||
          row.last_successful_sync_at !== pass?.completed_at,
      ),
      [],
    );
    const asOfLastWrite = [...historyStreams, ...cloudTabStreams];
    assert.deepEqual(
      status.filter(({ stream, current_as_of }) =>
        asOfLastWrite.includes(String(stream))
          ? current_as_of !== written
          : String(current_as_of) <= String(pass?.started_at),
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

test('a Safari pass over a large History.db holds one visit at a time, so it loads in a small heap', async () => {
  await using scratch = await new TemporaryFiles().directory('safari-large-');
  const location = await safariFixture(scratch.path);
  {
    using history = open(join(location.directory, 'History.db'));
    history.exec(
      `WITH RECURSIVE visit(n) AS (
         SELECT 1 UNION ALL SELECT n + 1 FROM visit WHERE n < 60000
       )
       INSERT INTO history_visits (id, history_item, visit_time, title)
         SELECT 1000 + n, 1 + n % 2, ${appleSeconds(new Date().toISOString())} - n,
                'visit ' || n || ' ' || hex(randomblob(600))
         FROM visit;`,
    );
  }
  // The import as a host runs it, in a process whose heap is far smaller
  // than the store: a pass that holds every visit, or every record it keeps,
  // at once runs out of it. Each visit carries a 1.2 KB title so the whole
  // set is heavy. Measured old-generation needs: one visit at a time, about
  // 34 MB; validating the whole set at once in SafariStream.read, about
  // 108 MB; the SDK reading every visit into memory before the pass,
  // about 150 MB. The 70 MB cap sits well clear of both sides. The process
  // loads the built source from this package's folder, where its
  // dependencies resolve.
  const pass = `
    const { SemaphoreSlim } = await import('@zukhruf/async');
    const { Connection, Copy, Pipeline } = await import('@eltjs/elt');
    const { SQLiteDestination, SQLiteSyncHistory, warehouse } = await import('@eltjs/elt-sqlite');
    const { open } = await import('@zukhruf/sqlite-open');
    const { AppleSafariSource } = await import(process.env.SOURCE);
    const source = new AppleSafariSource({ directory: process.env.DIRECTORY, container: process.env.CONTAINER });
    const destination = new SQLiteDestination({ path: process.env.OUT + '/data.sqlite' });
    { using database = open(destination.path); warehouse.apply(database, { rows: 'keep' }); }
    const { streams } = await source.discover({ signal: AbortSignal.timeout(60_000) });
    const history = new SQLiteSyncHistory();
    await new Pipeline({ admission: new SemaphoreSlim(1), clock: globalThis,
      history,
      connections: [
        new Connection({
          name: 'safari',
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
          join(import.meta.dirname, 'apple-safari-source.ts'),
        ).href,
        DIRECTORY: location.directory,
        CONTAINER: location.container,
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
        .prepare('SELECT count(*) AS n FROM historyVisits WHERE id > 1000')
        .get(),
    },
    { n: 60_000 },
  );
});

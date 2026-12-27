import assert from 'node:assert/strict';
import { AsyncLocalStorage } from 'node:async_hooks';
import { spawnSync } from 'node:child_process';
import { subscribe, unsubscribe } from 'node:diagnostics_channel';
import { mkdirSync } from 'node:fs';
import {
  chmod,
  mkdir,
  rename,
  rm,
  symlink,
  utimes,
  writeFile,
} from 'node:fs/promises';
import { homedir, hostname } from 'node:os';
import { join } from 'node:path';
import type { DatabaseSync } from 'node:sqlite';
import { test } from 'node:test';
import { pathToFileURL } from 'node:url';

import {
  ChangeWatcher,
  type Check,
  Gauge,
  SemaphoreSlim,
} from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { RollbackJournal, UnchangedJournal, open } from '@zukhruf/sqlite-open';
import { waitFor } from '@zukhruf/testing/async';

import {
  type ChangeSignal,
  Connection,
  Copy,
  Pipeline,
  PipelineError,
  type Source,
  type Stream,
} from '@eltjs/elt';
import {
  SQLiteDestination,
  SQLiteSyncHistory,
  warehouse,
} from '@eltjs/elt-sqlite';
import {
  type ChromiumBrowser,
  chrome,
  chromiumBrowsers,
  dia,
} from '@eltjs/sdk-chromium-browser';
import type { ImportScope } from '@eltjs/source-apple-macos/import-scope';

import { ChromiumSource } from './chromium-source.ts';

// The destination, with the warehouse declaration applied to its file, as a
// host applies it before the first load.
function withWarehouse(destination: SQLiteDestination): SQLiteDestination {
  using database = open(destination.path);
  warehouse.apply(database, { rows: 'keep' });
  return destination;
}

const snake = (name: string) =>
  name.replaceAll(/[A-Z]/g, (letter) => `_${letter.toLowerCase()}`);

// One browser loaded as the hosts load it: every stream incrementally into
// the reader view <snake_stream> of one SQLite file.
async function chromiumImport(
  source: Source,
  directory: string,
  signal: AbortSignal,
) {
  mkdirSync(directory, { recursive: true });
  const path = join(directory, 'data.sqlite');
  const destination = withWarehouse(new SQLiteDestination({ path }));
  const { streams } = await source.discover({ signal });
  const connection = new Connection({
    name: 'chromium',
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
  });
  const history = new SQLiteSyncHistory();
  const pipeline = () =>
    new Pipeline({
      clock: globalThis,
      history,
      connections: [connection],
      admission: new SemaphoreSlim(1),
    });
  return {
    load: () => pipeline().run(),
    watch: (signal: AbortSignal) => pipeline().watch({ signal }),
    read: (sql: string) => {
      using database = open(path, { readOnly: true });
      const statement = database.prepare(sql);
      // An int64 column holds integers past what a JavaScript number holds;
      // such a value reads as its decimal text, as the stream declares it.
      statement.setReadBigInts(true);
      // A reader view adds loaded_at, when the load wrote the row, which
      // does not say what the row holds.
      return statement
        .all()
        .map(({ loaded_at: _loaded, ...row }) =>
          Object.fromEntries(
            Object.entries(row).map(([field, value]) => [
              field,
              typeof value !== 'bigint'
                ? value
                : Number.isSafeInteger(Number(value))
                  ? Number(value)
                  : String(value),
            ]),
          ),
        );
    },
  };
}

// The streams that failed, by failure type.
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

const historyStreams = [
  'downloads',
  'historyItems',
  'historyVisits',
  'searchTerms',
];

// Chromium's time: microseconds since 1601-01-01 UTC.
const chromiumMicros = (iso: string, micros = 0) =>
  (BigInt(Date.parse(iso)) + 11_644_473_600_000n) * 1000n + BigInt(micros);
const daysAgo = (days: number) =>
  chromiumMicros(new Date(Date.now() - days * 86_400_000).toISOString());

// History version 70 as Chrome, Dia, Arc and Edge declare the tables the
// source reads, on 2026-11-02.
const historySchema = `
CREATE TABLE meta(key LONGVARCHAR NOT NULL UNIQUE PRIMARY KEY, value LONGVARCHAR);
INSERT INTO meta VALUES ('version', '70'), ('last_compatible_version', '69');
CREATE TABLE urls(id INTEGER PRIMARY KEY AUTOINCREMENT,url LONGVARCHAR,title LONGVARCHAR,visit_count INTEGER DEFAULT 0 NOT NULL,typed_count INTEGER DEFAULT 0 NOT NULL,last_visit_time INTEGER NOT NULL,hidden INTEGER DEFAULT 0 NOT NULL);
CREATE TABLE visits(id INTEGER PRIMARY KEY AUTOINCREMENT,url INTEGER NOT NULL,visit_time INTEGER NOT NULL,from_visit INTEGER,external_referrer_url TEXT,transition INTEGER DEFAULT 0 NOT NULL,segment_id INTEGER,visit_duration INTEGER DEFAULT 0 NOT NULL,incremented_omnibox_typed_score BOOLEAN DEFAULT FALSE NOT NULL,opener_visit INTEGER,originator_cache_guid TEXT,originator_visit_id INTEGER,originator_from_visit INTEGER,originator_opener_visit INTEGER,is_known_to_sync BOOLEAN DEFAULT FALSE NOT NULL,consider_for_ntp_most_visited BOOLEAN DEFAULT FALSE NOT NULL,visited_link_id INTEGER DEFAULT 0 NOT NULL,app_id TEXT);
CREATE TABLE visit_source(id INTEGER PRIMARY KEY,source INTEGER NOT NULL);
CREATE TABLE context_annotations(visit_id INTEGER PRIMARY KEY,context_annotation_flags INTEGER NOT NULL,duration_since_last_visit INTEGER,page_end_reason INTEGER,total_foreground_duration INTEGER,browser_type INTEGER DEFAULT 0 NOT NULL,window_id INTEGER DEFAULT -1 NOT NULL,tab_id INTEGER DEFAULT -1 NOT NULL,task_id INTEGER DEFAULT -1 NOT NULL,root_task_id INTEGER DEFAULT -1 NOT NULL,parent_task_id INTEGER DEFAULT -1 NOT NULL,response_code INTEGER DEFAULT 0 NOT NULL);
CREATE TABLE keyword_search_terms (keyword_id INTEGER NOT NULL,url_id INTEGER NOT NULL,term LONGVARCHAR NOT NULL,normalized_term LONGVARCHAR NOT NULL);
CREATE TABLE downloads (id INTEGER PRIMARY KEY,guid VARCHAR NOT NULL,current_path LONGVARCHAR NOT NULL,target_path LONGVARCHAR NOT NULL,start_time INTEGER NOT NULL,received_bytes INTEGER NOT NULL,total_bytes INTEGER NOT NULL,state INTEGER NOT NULL,danger_type INTEGER NOT NULL,interrupt_reason INTEGER NOT NULL,hash BLOB NOT NULL,end_time INTEGER NOT NULL,opened INTEGER NOT NULL,last_access_time INTEGER NOT NULL,transient INTEGER NOT NULL,referrer VARCHAR NOT NULL,site_url VARCHAR NOT NULL,embedder_download_data VARCHAR NOT NULL,tab_url VARCHAR NOT NULL,tab_referrer_url VARCHAR NOT NULL,http_method VARCHAR NOT NULL,by_ext_id VARCHAR NOT NULL,by_ext_name VARCHAR NOT NULL,by_web_app_id VARCHAR NOT NULL,etag VARCHAR NOT NULL,last_modified VARCHAR NOT NULL,mime_type VARCHAR(255) NOT NULL,original_mime_type VARCHAR(255) NOT NULL);
CREATE TABLE downloads_url_chains (id INTEGER NOT NULL,chain_index INTEGER NOT NULL,url LONGVARCHAR NOT NULL, PRIMARY KEY (id, chain_index) );
`;

// A History as Chromium writes it: a rollback journal.
function createHistory(path: string): DatabaseSync {
  const database = open(path, { journal: new RollbackJournal() });
  database.exec(historySchema);
  return database;
}

function addUrl(
  database: DatabaseSync,
  id: number,
  url: string,
  lastVisit: bigint,
): void {
  database
    .prepare(
      'INSERT INTO urls (id, url, title, visit_count, typed_count, last_visit_time) VALUES (?, ?, ?, 1, 0, ?)',
    )
    .run(id, url, `Title ${id}`, lastVisit);
}

function addVisit(
  database: DatabaseSync,
  id: number,
  url: number,
  time: bigint,
  transition = 0,
): void {
  database
    .prepare(
      'INSERT INTO visits (id, url, visit_time, transition) VALUES (?, ?, ?, ?)',
    )
    .run(id, url, time, transition);
}

const t1 = chromiumMicros('2026-10-01T08:00:00.123Z', 456);
const t2 = chromiumMicros('2026-10-01T09:30:00.000Z', 789);

// The Default profile's History: a typed visit with what the browser noted
// as it happened, a server redirect it led to that Dia imported from Arc
// (source 6), a search, and a download through a redirect.
function defaultHistory(path: string): void {
  using database = createHistory(path);
  database
    .prepare(
      'INSERT INTO urls (id, url, title, visit_count, typed_count, last_visit_time, hidden) VALUES (?, ?, ?, ?, ?, ?, ?)',
    )
    .run(1, 'https://example.com/', 'Example', 2, 1, t1, 0);
  database
    .prepare(
      'INSERT INTO urls (id, url, title, visit_count, typed_count, last_visit_time, hidden) VALUES (?, ?, ?, ?, ?, ?, ?)',
    )
    .run(2, 'https://search.example/?q=elt', '', 1, 0, t2, 1);
  database
    .prepare(
      `INSERT INTO visits (id, url, visit_time, from_visit, external_referrer_url, transition, segment_id, visit_duration,
         incremented_omnibox_typed_score, opener_visit, originator_cache_guid, originator_visit_id, originator_from_visit,
         originator_opener_visit, is_known_to_sync, consider_for_ntp_most_visited, visited_link_id, app_id)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
    )
    .run(
      10,
      1,
      t1,
      0,
      '',
      0x3000_0001,
      4,
      2_500_000,
      1,
      0,
      '',
      0,
      0,
      0,
      1,
      1,
      7,
      '',
    );
  database
    .prepare(
      `INSERT INTO visits (id, url, visit_time, from_visit, external_referrer_url, transition, segment_id, visit_duration,
         incremented_omnibox_typed_score, opener_visit, originator_cache_guid, originator_visit_id, originator_from_visit,
         originator_opener_visit, is_known_to_sync, consider_for_ntp_most_visited, visited_link_id, app_id)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
    )
    .run(
      11,
      2,
      t2,
      10,
      'https://app.example/',
      -0x8000_0000,
      0,
      0,
      0,
      10,
      'DEVICE',
      77,
      76,
      75,
      0,
      0,
      0,
      'web-app',
    );
  database
    .prepare('INSERT INTO visit_source (id, source) VALUES (?, ?)')
    .run(11, 6);
  database
    .prepare(
      `INSERT INTO context_annotations (visit_id, context_annotation_flags, duration_since_last_visit, page_end_reason,
         total_foreground_duration, browser_type, window_id, tab_id, task_id, root_task_id, parent_task_id, response_code)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
    )
    .run(
      10,
      3,
      -1_000_000,
      4,
      1_500_000,
      1,
      12,
      34,
      9_007_199_254_740_993n,
      -1,
      6_917_529_027_641_081_857n,
      200,
    );
  database
    .prepare(
      'INSERT INTO keyword_search_terms (keyword_id, url_id, term, normalized_term) VALUES (?, ?, ?, ?)',
    )
    .run(2, 2, 'ELT  Pipelines', 'elt pipelines');
  database
    .prepare(
      `INSERT INTO downloads VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
    )
    .run(
      1,
      'D0WNL0AD-GUID',
      '/Users/u/Downloads/a.pdf',
      '/Users/u/Downloads/a.pdf',
      t1,
      2048,
      4096,
      1,
      0,
      0,
      new Uint8Array([0xab, 0xcd]),
      t2,
      1,
      0,
      0,
      'https://example.com/',
      'https://example.com/',
      '',
      'https://example.com/files',
      '',
      'GET',
      '',
      '',
      '',
      '"etag"',
      'Wed, 01 Oct 2026 08:00:00 GMT',
      'application/pdf',
      'application/pdf',
    );
  database
    .prepare('INSERT INTO downloads_url_chains VALUES (?, ?, ?)')
    .run(1, 1, 'https://cdn.example/a.pdf');
  database
    .prepare('INSERT INTO downloads_url_chains VALUES (?, ?, ?)')
    .run(1, 0, 'https://example.com/a');
}

// A Bookmarks file as BookmarkCodec writes it.
const bookmarksFile = (children: readonly unknown[]) => ({
  checksum: '0',
  roots: {
    bookmark_bar: {
      children,
      date_added: String(chromiumMicros('2026-01-01T00:00:00.000Z')),
      date_modified: String(chromiumMicros('2026-10-01T00:00:00.000Z', 1)),
      guid: '0bc5d13f-2cba-5d74-951f-3f233fe6c908',
      id: '1',
      name: 'Bookmarks bar',
      type: 'folder',
    },
    other: {
      children: [],
      date_added: '0',
      date_modified: '0',
      guid: '82b081ec-3dd3-529c-8475-ab6c344590dd',
      id: '2',
      name: 'Other bookmarks',
      type: 'folder',
    },
    synced: {
      children: [],
      date_added: '0',
      guid: '4cf2e351-0e85-532b-bb37-df045d8f8d0f',
      id: '3',
      name: 'Mobile bookmarks',
      type: 'folder',
    },
  },
  version: 1,
});

const work = {
  date_added: '0',
  date_last_used: '0',
  date_modified: '0',
  guid: 'f1d0c0de-0000-4000-8000-000000000001',
  id: '5',
  name: 'Work',
  type: 'folder',
  children: [
    {
      date_added: String(chromiumMicros('2026-03-04T05:06:07.000Z', 8)),
      date_last_used: String(chromiumMicros('2026-10-02T00:00:00.000Z')),
      guid: 'f1d0c0de-0000-4000-8000-000000000002',
      id: '6',
      meta_info: { last_visited_desktop: '13405693115177284' },
      name: 'Example',
      type: 'url',
      url: 'https://example.com/',
    },
  ],
};

const imported = {
  date_added: '0',
  guid: 'f1d0c0de-0000-4000-8000-000000000003',
  id: '7',
  name: 'Imported',
  type: 'url',
  url: 'https://imported.example/',
};

async function writeJson(path: string, value: unknown): Promise<void> {
  await writeFile(path, JSON.stringify(value));
}

// A browser's data folder as Chromium leaves it: Local State names Default
// and Profile 1; Default has History and Bookmarks, Profile 1 only History,
// Profile 2 only Bookmarks and no entry in Local State, and Profile 3 a
// History with no tables, as a profile that never kept history.
async function browserFixture(home: string, browser: ChromiumBrowser) {
  const root = browser.root(home);
  const profile = (folder: string) => join(root, folder);
  for (const folder of ['Default', 'Profile 1', 'Profile 2', 'Profile 3'])
    await mkdir(profile(folder), { recursive: true });
  await writeJson(join(root, 'Local State'), {
    profile: {
      info_cache: {
        Default: { name: 'Personal' },
        'Profile 1': { name: 'Work' },
        'Profile 3': { name: 'Empty' },
      },
    },
  });
  defaultHistory(join(profile('Default'), 'History'));
  await writeJson(
    join(profile('Default'), 'Bookmarks'),
    bookmarksFile([work, imported]),
  );
  {
    using database = createHistory(join(profile('Profile 1'), 'History'));
    addUrl(database, 1, 'https://work.example/', t1);
    addVisit(database, 1, 1, t1);
  }
  await writeJson(join(profile('Profile 2'), 'Bookmarks'), bookmarksFile([]));
  open(join(profile('Profile 3'), 'History'), {
    journal: new RollbackJournal(),
  }).close();
  return { root, profile };
}

test('a Chromium History that the browser holds in exclusive locking mode loads as the browser last committed it', async (t) => {
  await using scratch = await new TemporaryFiles().directory('chromium-');
  const { profile } = await browserFixture(scratch.path, dia);
  // A running browser keeps History open in exclusive locking mode, so no
  // other connection can read it, and has a transaction open.
  using browser = open(join(profile('Default'), 'History'), {
    journal: new UnchangedJournal(),
  });
  browser.exec('PRAGMA locking_mode = EXCLUSIVE');
  browser.exec("UPDATE urls SET title = 'Committed' WHERE id = 1");
  browser.exec('BEGIN');
  browser.exec("UPDATE urls SET title = 'Pending' WHERE id = 1");
  addVisit(browser, 12, 1, t2);
  {
    // timeout 0 fails at once, where open() waits 5 s for the lock.
    using reader = open(join(profile('Default'), 'History'), {
      readOnly: true,
      timeout: 0,
    });
    assert.throws(
      () => reader.prepare('SELECT count(*) FROM urls').get(),
      /database is locked/,
    );
  }
  const chromium = await chromiumImport(
    new ChromiumSource({ browser: dia, home: scratch.path }),
    join(scratch.path, 'import'),
    t.signal,
  );

  await chromium.load();

  assert.deepEqual(
    chromium.read(
      "SELECT id, title FROM history_items WHERE profileId = 'Default' ORDER BY id",
    ),
    [
      { id: 1, title: 'Committed' },
      { id: 2, title: '' },
    ],
  );
  assert.deepEqual(
    chromium.read(
      "SELECT id FROM history_visits WHERE profileId = 'Default' ORDER BY id",
    ),
    [{ id: 10 }, { id: 11 }],
  );
  browser.exec('ROLLBACK');
});

test('a Chromium browser loads each profile’s history, downloads, searches and bookmarks, and names its profiles', async (t) => {
  await using scratch = await new TemporaryFiles().directory('chromium-');
  await browserFixture(scratch.path, dia);
  const source = new ChromiumSource({ browser: dia, home: scratch.path });
  const chromium = await chromiumImport(
    source,
    join(scratch.path, 'import'),
    t.signal,
  );

  await chromium.load();

  assert.equal(source.identity, 'chromium:dia');
  assert.deepEqual(chromium.read('SELECT * FROM profiles ORDER BY id'), [
    { id: 'Default', name: 'Personal' },
    { id: 'Profile 1', name: 'Work' },
    { id: 'Profile 2', name: null },
    { id: 'Profile 3', name: 'Empty' },
  ]);
  // Each profile numbers its own rows: the same id in two profiles is two
  // rows. Profile 3's History has no tables, so it adds none.
  assert.deepEqual(
    chromium.read(
      'SELECT profileId, id, url, title, visitCount, typedCount, lastVisitedAt, hidden FROM history_items ORDER BY profileId, id',
    ),
    [
      {
        profileId: 'Default',
        id: 1,
        url: 'https://example.com/',
        title: 'Example',
        visitCount: 2,
        typedCount: 1,
        lastVisitedAt: '2026-10-01T08:00:00.123456Z',
        hidden: 0,
      },
      {
        profileId: 'Default',
        id: 2,
        url: 'https://search.example/?q=elt',
        title: '',
        visitCount: 1,
        typedCount: 0,
        lastVisitedAt: '2026-10-01T09:30:00.000789Z',
        hidden: 1,
      },
      {
        profileId: 'Profile 1',
        id: 1,
        url: 'https://work.example/',
        title: 'Title 1',
        visitCount: 1,
        typedCount: 0,
        lastVisitedAt: '2026-10-01T08:00:00.123456Z',
        hidden: 0,
      },
    ],
  );
  assert.deepEqual(
    chromium.read(
      "SELECT * FROM history_visits WHERE profileId = 'Default' ORDER BY id",
    ),
    [
      {
        profileId: 'Default',
        id: 10,
        urlId: 1,
        visitedAt: '2026-10-01T08:00:00.123456Z',
        fromVisitId: null,
        externalReferrerUrl: null,
        transition: 0x3000_0001,
        transitionType: 'typed',
        transitionQualifiers: '["chain_start","chain_end"]',
        segmentId: 4,
        durationMicros: 2_500_000,
        incrementedOmniboxTypedScore: 1,
        openerVisitId: null,
        originatorCacheGuid: null,
        originatorVisitId: null,
        originatorFromVisitId: null,
        originatorOpenerVisitId: null,
        knownToSync: 1,
        considerForNtpMostVisited: 1,
        visitedLinkId: 7,
        appId: null,
        source: 1,
        contextFlags: 3,
        contextDurationSinceLastVisitMicros: -1_000_000,
        contextPageEndReason: 4,
        contextTotalForegroundDurationMicros: 1_500_000,
        contextBrowserType: 1,
        contextWindowId: 12,
        contextTabId: 34,
        contextTaskId: '9007199254740993',
        contextRootTaskId: -1,
        contextParentTaskId: '6917529027641081857',
        contextResponseCode: 200,
      },
      {
        profileId: 'Default',
        id: 11,
        urlId: 2,
        visitedAt: '2026-10-01T09:30:00.000789Z',
        fromVisitId: 10,
        externalReferrerUrl: 'https://app.example/',
        transition: -0x8000_0000,
        transitionType: 'link',
        transitionQualifiers: '["server_redirect"]',
        segmentId: null,
        durationMicros: 0,
        incrementedOmniboxTypedScore: 0,
        openerVisitId: 10,
        originatorCacheGuid: 'DEVICE',
        originatorVisitId: 77,
        originatorFromVisitId: 76,
        originatorOpenerVisitId: 75,
        knownToSync: 0,
        considerForNtpMostVisited: 0,
        visitedLinkId: null,
        appId: 'web-app',
        source: 6,
        contextFlags: null,
        contextDurationSinceLastVisitMicros: null,
        contextPageEndReason: null,
        contextTotalForegroundDurationMicros: null,
        contextBrowserType: null,
        contextWindowId: null,
        contextTabId: null,
        contextTaskId: null,
        contextRootTaskId: null,
        contextParentTaskId: null,
        contextResponseCode: null,
      },
    ],
  );
  assert.deepEqual(
    chromium.read(
      "SELECT profileId, id FROM history_visits WHERE profileId != 'Default'",
    ),
    [{ profileId: 'Profile 1', id: 1 }],
  );
  assert.deepEqual(chromium.read('SELECT * FROM search_terms'), [
    {
      profileId: 'Default',
      id: 1,
      keywordId: 2,
      urlId: 2,
      term: 'ELT  Pipelines',
      normalizedTerm: 'elt pipelines',
    },
  ]);
  assert.deepEqual(chromium.read('SELECT * FROM downloads'), [
    {
      profileId: 'Default',
      id: 1,
      guid: 'D0WNL0AD-GUID',
      currentPath: '/Users/u/Downloads/a.pdf',
      targetPath: '/Users/u/Downloads/a.pdf',
      startedAt: '2026-10-01T08:00:00.123456Z',
      endedAt: '2026-10-01T09:30:00.000789Z',
      receivedBytes: 2048,
      totalBytes: 4096,
      state: 1,
      dangerType: 0,
      interruptReason: 0,
      hash: 'abcd',
      opened: 1,
      lastAccessedAt: null,
      transient: 0,
      referrer: 'https://example.com/',
      siteUrl: 'https://example.com/',
      embedderDownloadData: null,
      tabUrl: 'https://example.com/files',
      tabReferrerUrl: null,
      httpMethod: 'GET',
      byExtensionId: null,
      byExtensionName: null,
      byWebAppId: null,
      etag: '"etag"',
      lastModified: 'Wed, 01 Oct 2026 08:00:00 GMT',
      mimeType: 'application/pdf',
      originalMimeType: 'application/pdf',
      urlChain: '["https://example.com/a","https://cdn.example/a.pdf"]',
    },
  ]);
  assert.deepEqual(
    chromium.read(
      "SELECT * FROM bookmarks WHERE profileId = 'Default' ORDER BY id",
    ),
    [
      {
        profileId: 'Default',
        guid: '0bc5d13f-2cba-5d74-951f-3f233fe6c908',
        id: '1',
        parentGuid: null,
        root: 'bookmark_bar',
        position: 0,
        type: 'folder',
        name: 'Bookmarks bar',
        url: null,
        addedAt: '2026-01-01T00:00:00.000000Z',
        lastUsedAt: null,
        modifiedAt: '2026-10-01T00:00:00.000001Z',
        metaInfo: '[]',
      },
      {
        profileId: 'Default',
        guid: '82b081ec-3dd3-529c-8475-ab6c344590dd',
        id: '2',
        parentGuid: null,
        root: 'other',
        position: 0,
        type: 'folder',
        name: 'Other bookmarks',
        url: null,
        addedAt: null,
        lastUsedAt: null,
        modifiedAt: null,
        metaInfo: '[]',
      },
      {
        profileId: 'Default',
        guid: '4cf2e351-0e85-532b-bb37-df045d8f8d0f',
        id: '3',
        parentGuid: null,
        root: 'synced',
        position: 0,
        type: 'folder',
        name: 'Mobile bookmarks',
        url: null,
        addedAt: null,
        lastUsedAt: null,
        modifiedAt: null,
        metaInfo: '[]',
      },
      {
        profileId: 'Default',
        guid: 'f1d0c0de-0000-4000-8000-000000000001',
        id: '5',
        parentGuid: '0bc5d13f-2cba-5d74-951f-3f233fe6c908',
        root: 'bookmark_bar',
        position: 0,
        type: 'folder',
        name: 'Work',
        url: null,
        addedAt: null,
        lastUsedAt: null,
        modifiedAt: null,
        metaInfo: '[]',
      },
      {
        profileId: 'Default',
        guid: 'f1d0c0de-0000-4000-8000-000000000002',
        id: '6',
        parentGuid: 'f1d0c0de-0000-4000-8000-000000000001',
        root: 'bookmark_bar',
        position: 0,
        type: 'url',
        name: 'Example',
        url: 'https://example.com/',
        addedAt: '2026-03-04T05:06:07.000008Z',
        lastUsedAt: '2026-10-02T00:00:00.000000Z',
        modifiedAt: null,
        metaInfo:
          '[{"key":"last_visited_desktop","value":"13405693115177284"}]',
      },
      {
        profileId: 'Default',
        guid: 'f1d0c0de-0000-4000-8000-000000000003',
        id: '7',
        parentGuid: '0bc5d13f-2cba-5d74-951f-3f233fe6c908',
        root: 'bookmark_bar',
        position: 1,
        type: 'url',
        name: 'Imported',
        url: 'https://imported.example/',
        addedAt: null,
        lastUsedAt: null,
        modifiedAt: null,
        metaInfo: '[]',
      },
    ],
  );
  assert.deepEqual(
    chromium.read(
      "SELECT count(*) AS n FROM bookmarks WHERE profileId = 'Profile 2'",
    ),
    [{ n: 3 }],
  );
});

// What each load committed to each stream.
const written = (
  loaded: readonly {
    readonly copy: { readonly from: { readonly name: string } };
    readonly count: number;
    readonly deleted: number;
  }[],
) =>
  Object.fromEntries(
    loaded.map(({ copy, count, deleted }) => [
      copy.from.name,
      { count, deleted },
    ]),
  );

test('a Chromium download loads the data its embedder wrote as bytes, NUL bytes included, and an empty one as null', async (t) => {
  await using scratch = await new TemporaryFiles().directory('chromium-');
  const { profile } = await browserFixture(scratch.path, chrome);
  {
    // Chromium writes a protobuf into this VARCHAR column, so SQLite holds
    // text with NUL bytes in it: the bytes Arc, Dia and Chrome hold.
    using database = open(join(profile('Default'), 'History'), {
      journal: new RollbackJournal(),
    });
    database.exec(
      `INSERT INTO downloads SELECT 2, 'PROTO', current_path, target_path, start_time, received_bytes, total_bytes, state,
         danger_type, interrupt_reason, hash, end_time, opened, last_access_time, transient, referrer, site_url,
         CAST(x'0a080a00120018002000' AS TEXT), tab_url, tab_referrer_url, http_method, by_ext_id, by_ext_name,
         by_web_app_id, etag, last_modified, mime_type, original_mime_type FROM downloads WHERE id = 1`,
    );
  }
  const chromium = await chromiumImport(
    new ChromiumSource({ browser: chrome, home: scratch.path }),
    join(scratch.path, 'import'),
    t.signal,
  );

  await chromium.load();

  assert.deepEqual(
    chromium.read('SELECT id, embedderDownloadData FROM downloads ORDER BY id'),
    [
      { id: 1, embedderDownloadData: null },
      {
        id: 2,
        embedderDownloadData: new Uint8Array([
          0x0a, 0x08, 0x0a, 0x00, 0x12, 0x00, 0x18, 0x00, 0x20, 0x00,
        ]),
      },
    ],
  );
});

// keyword_search_terms declares no key, so its rowid is the only identity
// History keeps (ADR 0022); Chromium's code, not a constraint, keeps
// (keyword_id, url_id) unique.
test('a Chromium browser loads each search term row by its rowid, also two rows with one search engine and results page', async (t) => {
  await using scratch = await new TemporaryFiles().directory('chromium-');
  const folder = join(dia.root(scratch.path), 'Default');
  await mkdir(folder, { recursive: true });
  {
    using database = createHistory(join(folder, 'History'));
    addUrl(database, 1, 'https://search.example/?q=elt', t1);
    database.exec(`INSERT INTO keyword_search_terms (keyword_id, url_id, term, normalized_term)
      VALUES (2, 1, 'ELT', 'elt'), (2, 1, 'Elt', 'elt')`);
  }
  const chromium = await chromiumImport(
    new ChromiumSource({ browser: dia, home: scratch.path }),
    join(scratch.path, 'import'),
    t.signal,
  );

  await chromium.load();

  assert.deepEqual(
    chromium.read(
      'SELECT profileId, id, keywordId, urlId, term FROM search_terms ORDER BY id',
    ),
    [
      { profileId: 'Default', id: 1, keywordId: 2, urlId: 1, term: 'ELT' },
      { profileId: 'Default', id: 2, keywordId: 2, urlId: 1, term: 'Elt' },
    ],
  );
});

test('a Chromium rerun writes nothing, and edits and deletions in each store land', async (t) => {
  await using scratch = await new TemporaryFiles().directory('chromium-');
  const { root, profile } = await browserFixture(scratch.path, dia);
  const chromium = await chromiumImport(
    new ChromiumSource({ browser: dia, home: scratch.path }),
    join(scratch.path, 'import'),
    t.signal,
  );
  const first = written(await chromium.load());
  const unchanged = written(await chromium.load());
  {
    using database = open(join(profile('Default'), 'History'), {
      journal: new RollbackJournal(),
    });
    database.exec(`DELETE FROM visits WHERE id = 11;
      UPDATE urls SET title = 'Renamed' WHERE id = 1;
      DELETE FROM downloads; DELETE FROM downloads_url_chains;
      DELETE FROM keyword_search_terms;`);
  }
  await writeJson(
    join(profile('Default'), 'Bookmarks'),
    bookmarksFile([
      {
        ...work,
        children: work.children.map((child) => ({
          ...child,
          name: 'Renamed',
        })),
      },
    ]),
  );
  await rm(profile('Profile 1'), { recursive: true });
  await rm(profile('Profile 2'), { recursive: true });
  await writeJson(join(root, 'Local State'), {
    profile: { info_cache: { Default: { name: 'Home' } } },
  });

  const edited = written(await chromium.load());

  assert.deepEqual(first, {
    profiles: { count: 4, deleted: 0 },
    historyItems: { count: 3, deleted: 0 },
    historyVisits: { count: 3, deleted: 0 },
    downloads: { count: 1, deleted: 0 },
    searchTerms: { count: 1, deleted: 0 },
    bookmarks: { count: 9, deleted: 0 },
  });
  assert.deepEqual(
    unchanged,
    Object.fromEntries(
      Object.keys(first).map((stream) => [stream, { count: 0, deleted: 0 }]),
    ),
  );
  assert.deepEqual(edited, {
    profiles: { count: 2, deleted: 2 },
    historyItems: { count: 1, deleted: 1 },
    historyVisits: { count: 0, deleted: 2 },
    downloads: { count: 0, deleted: 1 },
    searchTerms: { count: 0, deleted: 1 },
    bookmarks: { count: 1, deleted: 4 },
  });
  assert.deepEqual(chromium.read('SELECT id, name FROM profiles ORDER BY id'), [
    { id: 'Default', name: 'Home' },
    { id: 'Profile 3', name: null },
  ]);
  assert.deepEqual(
    chromium.read(
      'SELECT profileId, id, title FROM history_items ORDER BY profileId, id',
    ),
    [
      { profileId: 'Default', id: 1, title: 'Renamed' },
      { profileId: 'Default', id: 2, title: '' },
    ],
  );
  assert.deepEqual(chromium.read('SELECT profileId, id FROM history_visits'), [
    { profileId: 'Default', id: 10 },
  ]);
  assert.deepEqual(
    chromium.read(
      "SELECT name FROM bookmarks WHERE type = 'url' ORDER BY name",
    ),
    [{ name: 'Renamed' }],
  );
});

// A browser's Default profile whose History holds one URL and one visit for
// each age given, in days, by URL id.
async function agedHistory(
  home: string,
  browser: ChromiumBrowser,
  visits: readonly { id: number; days: number; transition?: number }[],
) {
  const folder = join(browser.root(home), 'Default');
  await mkdir(folder, { recursive: true });
  using database = createHistory(join(folder, 'History'));
  for (const { id, days, transition } of visits) {
    addUrl(database, id, `https://${id}.example/`, daysAgo(days));
    addVisit(database, id, id, daysAgo(days), transition);
    database
      .prepare(
        'INSERT INTO keyword_search_terms (keyword_id, url_id, term, normalized_term) VALUES (1, ?, ?, ?)',
      )
      .run(id, `term ${id}`, `term ${id}`);
  }
  database.exec(
    `INSERT INTO downloads (id, guid, current_path, target_path, start_time, received_bytes, total_bytes, state, danger_type,
       interrupt_reason, hash, end_time, opened, last_access_time, transient, referrer, site_url, embedder_download_data, tab_url,
       tab_referrer_url, http_method, by_ext_id, by_ext_name, by_web_app_id, etag, last_modified, mime_type, original_mime_type)
     VALUES (1, 'OLD', '', '', ${daysAgo(200)}, 0, 0, 1, 0, 0, x'', 0, 0, 0, 0, '', '', '', '', '', '', '', '', '', '', '', '', '')`,
  );
  return join(folder, 'History');
}

const autoSubframe = 3;

test('a Chromium browser that removes old history keeps what it expired after 90 days, or 87 for a frame and a URL, and deletes what was removed before', async (t) => {
  await using scratch = await new TemporaryFiles().directory('chromium-');
  const path = await agedHistory(scratch.path, chrome, [
    { id: 20, days: 91 },
    { id: 21, days: 88, transition: autoSubframe },
    { id: 22, days: 10 },
    { id: 23, days: 88 },
    { id: 24, days: 86, transition: autoSubframe },
  ]);
  const chromium = await chromiumImport(
    new ChromiumSource({ browser: chrome, home: scratch.path }),
    join(scratch.path, 'import'),
    t.signal,
  );
  await chromium.load();
  const [visit] = chromium.read(
    'SELECT visitedAt, expiresAt FROM history_visits WHERE id = 22',
  );
  {
    using database = open(path, { journal: new RollbackJournal() });
    database.exec(
      'DELETE FROM visits; DELETE FROM urls; DELETE FROM keyword_search_terms; DELETE FROM downloads',
    );
  }

  const loaded = written(await chromium.load());

  // A visit expires 90 days after it, to the millisecond.
  assert.equal(
    visit?.expiresAt,
    new Date(
      Date.parse(String(visit?.visitedAt)) + 90 * 86_400_000,
    ).toISOString(),
  );
  assert.deepEqual(loaded, {
    profiles: { count: 0, deleted: 0 },
    historyItems: { count: 0, deleted: 2 },
    historyVisits: { count: 0, deleted: 3 },
    downloads: { count: 0, deleted: 1 },
    searchTerms: { count: 0, deleted: 2 },
    bookmarks: { count: 0, deleted: 0 },
  });
  assert.deepEqual(
    chromium.read(`SELECT 'visit ' || id AS row FROM history_visits
      UNION ALL SELECT 'url ' || id FROM history_items
      UNION ALL SELECT 'term ' || urlId FROM search_terms ORDER BY row`),
    [
      { row: 'term 20' },
      { row: 'term 21' },
      { row: 'term 23' },
      { row: 'url 20' },
      { row: 'url 21' },
      { row: 'url 23' },
      { row: 'visit 20' },
      { row: 'visit 21' },
    ],
  );
});

test('a Chromium browser that keeps its history deletes an old visit that is gone, and its streams have no expiry', async (t) => {
  await using scratch = await new TemporaryFiles().directory('chromium-');
  const path = await agedHistory(scratch.path, dia, [
    { id: 20, days: 400 },
    { id: 21, days: 2 },
  ]);
  const source = new ChromiumSource({ browser: dia, home: scratch.path });
  const chromium = await chromiumImport(
    source,
    join(scratch.path, 'import'),
    t.signal,
  );
  await chromium.load();
  {
    using database = open(path, { journal: new RollbackJournal() });
    database.exec(
      'DELETE FROM visits WHERE id = 20; DELETE FROM urls WHERE id = 20; DELETE FROM keyword_search_terms WHERE url_id = 20',
    );
  }

  const loaded = written(await chromium.load());

  assert.deepEqual(loaded.historyVisits, { count: 0, deleted: 1 });
  assert.deepEqual(loaded.historyItems, { count: 0, deleted: 1 });
  assert.deepEqual(loaded.searchTerms, { count: 0, deleted: 1 });
  const { streams } = await source.discover({ signal: t.signal });
  assert.deepEqual(
    streams.filter(
      (stream) =>
        stream.expiresBy !== undefined ||
        'expiresAt' in (stream.jsonSchema.properties ?? {}),
    ),
    [],
  );
});

test('a Chromium History change loads in the id range it is in: an appended visit, an old visit the browser updated, and old visits that are gone', async (t) => {
  await using scratch = await new TemporaryFiles().directory('chromium-');
  // Visits in three ranges of 1,000 ids: 1 and 2, 1500, and 2500.
  const path = await agedHistory(scratch.path, dia, [
    { id: 1, days: 30 },
    { id: 2, days: 29 },
    { id: 1500, days: 20 },
    { id: 2500, days: 10 },
  ]);
  const chromium = await chromiumImport(
    new ChromiumSource({ browser: dia, home: scratch.path }),
    join(scratch.path, 'import'),
    t.signal,
  );
  await chromium.load();
  {
    using database = open(path, { journal: new RollbackJournal() });
    addVisit(database, 3001, 2500, daysAgo(1));
    database.exec(`UPDATE visits SET visit_duration = 4000000 WHERE id = 1;
      DELETE FROM visits WHERE id IN (2, 1500);`);
  }

  const loaded = written(await chromium.load());

  assert.deepEqual(loaded.historyVisits, { count: 2, deleted: 2 });
  assert.deepEqual(
    chromium.read(
      'SELECT id, urlId, durationMicros FROM history_visits ORDER BY id',
    ),
    [
      { id: 1, urlId: 1, durationMicros: 4_000_000 },
      { id: 2500, urlId: 2500, durationMicros: 0 },
      { id: 3001, urlId: 2500, durationMicros: 0 },
    ],
  );
});

test('a Chromium browser that removes old history keeps an expired visit of an old id range, and deletes one it removed before its expiry', async (t) => {
  await using scratch = await new TemporaryFiles().directory('chromium-');
  const path = await agedHistory(scratch.path, chrome, [
    { id: 5, days: 91 },
    { id: 1200, days: 10 },
    { id: 2400, days: 10 },
  ]);
  const chromium = await chromiumImport(
    new ChromiumSource({ browser: chrome, home: scratch.path }),
    join(scratch.path, 'import'),
    t.signal,
  );
  await chromium.load();
  {
    using database = open(path, { journal: new RollbackJournal() });
    database.exec('DELETE FROM visits WHERE id IN (5, 1200)');
  }

  const loaded = written(await chromium.load());

  assert.deepEqual(loaded.historyVisits, { count: 0, deleted: 1 });
  assert.deepEqual(chromium.read('SELECT id FROM history_visits ORDER BY id'), [
    { id: 5 },
    { id: 2400 },
  ]);
});

test('a Chromium History that the user cleared, whose new visits reuse the old ids, deletes the old visits and loads the new ones', async (t) => {
  await using scratch = await new TemporaryFiles().directory('chromium-');
  const path = await agedHistory(scratch.path, dia, [
    { id: 1, days: 5 },
    { id: 2, days: 4 },
    { id: 3, days: 3 },
  ]);
  const chromium = await chromiumImport(
    new ChromiumSource({ browser: dia, home: scratch.path }),
    join(scratch.path, 'import'),
    t.signal,
  );
  await chromium.load();
  {
    // Clear all history drops the visits table and creates it again, so
    // its ids start at 1 again.
    using database = open(path, { journal: new RollbackJournal() });
    const sql = database
      .prepare("SELECT sql FROM sqlite_schema WHERE name = 'visits'")
      .get()?.sql;
    assert.strictEqual(typeof sql, 'string');
    database.exec(`DROP TABLE visits; ${String(sql)}`);
    addVisit(database, 1, 3, daysAgo(0));
    addVisit(database, 2, 3, daysAgo(0));
  }

  const loaded = written(await chromium.load());

  assert.deepEqual(loaded.historyVisits, { count: 2, deleted: 1 });
  assert.deepEqual(
    chromium.read('SELECT id, urlId FROM history_visits ORDER BY id'),
    [
      { id: 1, urlId: 3 },
      { id: 2, urlId: 3 },
    ],
  );
});

test('a Chromium pass with no History change reads no id range of visits again, and a pass after a change in every range reads each one', async (t) => {
  await using scratch = await new TemporaryFiles().directory('chromium-');
  const path = await agedHistory(scratch.path, dia, [
    { id: 1, days: 30 },
    { id: 1500, days: 20 },
    { id: 2500, days: 10 },
  ]);
  const chromium = await chromiumImport(
    new ChromiumSource({ browser: dia, home: scratch.path }),
    join(scratch.path, 'import'),
    t.signal,
  );
  await chromium.load();
  // Node.js publishes each statement that a connection finished, with its
  // bound values, in the async context that ran it, so a load hears none of
  // the tests that run beside this one. Every read of the visits table
  // counts, whatever its form; the one for the digests of the ranges reads
  // every row.
  const context = new AsyncLocalStorage<string[]>();
  const finished = (message: unknown) => {
    const reads = context.getStore();
    if (reads === undefined) return;
    if (typeof message !== 'object' || message === null) return;
    if (!('sql' in message) || typeof message.sql !== 'string') return;
    if (!/\b(?:FROM|JOIN) visits\b/.test(message.sql)) return;
    const range = /BETWEEN \S+ AND \S+/.exec(message.sql)?.[0];
    // node:sqlite binds a number as a REAL, which SQLite writes as 999.0.
    reads.push(range?.replaceAll('.0', '') ?? 'every row');
  };
  const observed = async () => {
    const reads: string[] = [];
    subscribe('sqlite.db.query', finished);
    try {
      const { historyVisits } = written(
        await context.run(reads, () => chromium.load()),
      );
      return { historyVisits, reads };
    } finally {
      unsubscribe('sqlite.db.query', finished);
    }
  };

  const unchanged = await observed();
  {
    // Chromium writes 0 or NULL for no visit: the stored rows change in
    // every range, and the records stay the same.
    using database = open(path, { journal: new RollbackJournal() });
    database.exec('UPDATE visits SET from_visit = 0');
  }
  const reread = await observed();

  assert.deepEqual(unchanged, {
    historyVisits: { count: 0, deleted: 0 },
    reads: ['every row'],
  });
  assert.deepEqual(reread, {
    historyVisits: { count: 0, deleted: 0 },
    reads: [
      'every row',
      'BETWEEN 0 AND 999',
      'BETWEEN 1000 AND 1999',
      'BETWEEN 2000 AND 2999',
    ],
  });
});

test('a Chromium import scope selects profiles for every stream, and dates for visits only', async (t) => {
  await using scratch = await new TemporaryFiles().directory('chromium-');
  const { profile } = await browserFixture(scratch.path, dia);
  {
    // A download long before the dates, which select visits only.
    using database = open(join(profile('Default'), 'History'), {
      journal: new RollbackJournal(),
    });
    database.exec(
      `INSERT INTO downloads SELECT 2, 'OLD', current_path, target_path, ${daysAgo(400)}, received_bytes, total_bytes, state,
         danger_type, interrupt_reason, hash, ${daysAgo(400)}, opened, last_access_time, transient, referrer, site_url,
         embedder_download_data, tab_url, tab_referrer_url, http_method, by_ext_id, by_ext_name, by_web_app_id, etag,
         last_modified, mime_type, original_mime_type FROM downloads WHERE id = 1`,
    );
  }
  const scope: ImportScope = {
    collectionIds: ['Default'],
    // Visit 10 is at 08:00:00.123456, visit 11 at 09:30:00.000789.
    startAt: '2026-10-01T08:00:00.123Z',
    endAt: '2026-10-01T09:30:00.000Z',
  };
  const chromium = await chromiumImport(
    new ChromiumSource({ browser: dia, home: scratch.path, scope }),
    join(scratch.path, 'import'),
    t.signal,
  );

  await chromium.load();

  assert.deepEqual(
    chromium.read(`SELECT 'profile ' || id AS row FROM profiles
      UNION ALL SELECT 'url ' || profileId || ' ' || id FROM history_items
      UNION ALL SELECT 'visit ' || profileId || ' ' || id FROM history_visits
      UNION ALL SELECT 'download ' || profileId || ' ' || id FROM downloads
      UNION ALL SELECT 'term ' || profileId || ' ' || urlId FROM search_terms
      UNION ALL SELECT 'bookmarks ' || profileId || ' ' || count(*) FROM bookmarks GROUP BY profileId
      ORDER BY row`),
    [
      { row: 'bookmarks Default 6' },
      { row: 'download Default 1' },
      { row: 'download Default 2' },
      { row: 'profile Default' },
      { row: 'term Default 2' },
      { row: 'url Default 1' },
      { row: 'url Default 2' },
      { row: 'visit Default 10' },
    ],
  );
});

test('a Chromium store that cannot be read fails only its streams, as config when access is denied, and keeps their rows', async (t) => {
  if (process.getuid?.() === 0) {
    t.skip('chmod denies nothing to root');
    return;
  }
  await using scratch = await new TemporaryFiles().directory('chromium-');
  const { profile } = await browserFixture(scratch.path, dia);
  const chromium = await chromiumImport(
    new ChromiumSource({ browser: dia, home: scratch.path }),
    join(scratch.path, 'import'),
    t.signal,
  );
  await chromium.load();
  const counts = () =>
    chromium.read(`SELECT (SELECT count(*) FROM history_visits) AS visits,
      (SELECT count(*) FROM bookmarks) AS bookmarks,
      (SELECT count(*) FROM profiles) AS profiles`);
  const failure = async () => {
    const error = await chromium.load().then(
      () => null,
      (caught: unknown) => caught,
    );
    assert.ok(error instanceof PipelineError, String(error));
    return failedStreams(error);
  };
  const denied = [
    join(profile('Profile 1'), 'History'),
    join(profile('Profile 2'), 'Bookmarks'),
  ];
  try {
    for (const path of denied) await chmod(path, 0o000);
    const unavailable = await failure();
    for (const path of denied) await chmod(path, 0o644);
    await writeFile(join(profile('Default'), 'Bookmarks'), '{');
    {
      using database = open(join(profile('Profile 1'), 'History'), {
        journal: new RollbackJournal(),
      });
      database.exec('ALTER TABLE visits DROP COLUMN app_id');
    }
    const broken = await failure();

    assert.deepEqual(unavailable, {
      config: [...historyStreams, 'bookmarks'].sort(),
    });
    assert.deepEqual(broken, {
      system: [...historyStreams, 'bookmarks'].sort(),
    });
    assert.deepEqual(counts(), [{ visits: 3, bookmarks: 9, profiles: 4 }]);
  } finally {
    for (const path of denied) await chmod(path, 0o644);
  }
});

// Reads what gauge reads, and tells each check that reads it.
class ToldGauge extends Gauge<string> implements Disposable {
  readonly #gauge: ChangeSignal['gauge'];
  readonly #told: () => void;

  constructor(gauge: ChangeSignal['gauge'], told: () => void) {
    super();
    this.#gauge = gauge;
    this.#told = told;
  }

  protected override async read(check: Check): Promise<string> {
    this.#told();
    return String(await this.#gauge.value(check));
  }

  [Symbol.dispose](): void {
    if (isDisposable(this.#gauge)) this.#gauge[Symbol.dispose]();
  }
}

test('a Chromium watch loads only the streams of the store that changed, while the browser holds its History', async (t) => {
  await using scratch = await new TemporaryFiles().directory('chromium-');
  const { root, profile } = await browserFixture(scratch.path, dia);
  // The browser runs: its lock names this process on this host.
  await symlink(`${hostname()}-${process.pid}`, join(root, 'SingletonLock'));
  // How many checks of the watch have read History.
  let historyChecks = 0;
  const source = new (class extends ChromiumSource {
    override changeSignals(streams: readonly Stream[]): ChangeSignal[] {
      return [...super.changeSignals(streams)].map((signal) =>
        signal.streams.some(({ name }) => name === 'historyVisits')
          ? {
              ...signal,
              gauge: new ToldGauge(signal.gauge, () => {
                historyChecks += 1;
              }),
            }
          : signal,
      );
    }
  })({ browser: dia, home: scratch.path });
  const { streams } = await source.discover({ signal: t.signal });
  const chromium = await chromiumImport(
    source,
    join(scratch.path, 'import'),
    t.signal,
  );
  // The browser holds History in exclusive locking mode while it runs.
  using browser = open(join(profile('Default'), 'History'), {
    journal: new UnchangedJournal(),
  });
  browser.exec('PRAGMA locking_mode = EXCLUSIVE');
  browser.exec('SELECT count(*) FROM urls');
  const controller = new AbortController();
  const woken: string[][] = [];
  // The visit comes after two checks found History unchanged, while the
  // watch goes on: a change that the first pass's own read made is a pass of
  // its own, before the visit. The history records the first such check at
  // once. The watch starts a check only after the one before it, so once two
  // more started, the second one ended.
  const visit = async () => {
    await waitFor(
      () =>
        assert.equal(
          chromium.read(
            `SELECT stream FROM stream_status WHERE stream = 'historyVisits' AND current_as_of > started_at`,
          ).length,
          1,
        ),
      { signal: t.signal, interval: 5 },
    );
    const recorded = historyChecks;
    await waitFor(() => assert.ok(historyChecks >= recorded + 2), {
      signal: t.signal,
      interval: 5,
    });
    addVisit(browser, 12, 1, t2);
  };
  const visiting: Promise<void>[] = [];

  for await (const event of chromium.watch(
    // A pass that never comes ends the watch, so the assertion fails.
    AbortSignal.any([controller.signal, t.signal]),
  )) {
    if (event.kind !== 'pass') continue;
    const { outcomes } = event;
    woken.push(outcomes.map(({ copy }) => copy.from.name));
    // A check that changes nothing makes no pass.
    if (woken.length === 1) visiting.push(visit());
    else if (woken.length === 2)
      await writeJson(
        join(profile('Default'), 'Bookmarks'),
        bookmarksFile([work]),
      );
    else if (woken.length === 3)
      await writeJson(join(root, 'Local State'), {
        profile: { info_cache: { Default: { name: 'Home' } } },
      });
    else if (woken.length === 4) {
      await mkdir(profile('Profile 4'));
      using _database = createHistory(join(profile('Profile 4'), 'History'));
    } else if (woken.length === 5) controller.abort();
  }
  await Promise.all(visiting);

  assert.deepEqual(woken, [
    streams.map((stream) => stream.name),
    ['historyItems', 'historyVisits', 'downloads', 'searchTerms'],
    ['bookmarks'],
    ['profiles'],
    ['profiles', 'historyItems', 'historyVisits', 'downloads', 'searchTerms'],
  ]);
});

// The change signals of every stream of source, checked one at a time as the
// test asks, as a watch checks them each second. A check gives the state of
// each signal, by the first stream that it wakes.
function storeChecks(source: ChromiumSource, signal: AbortSignal) {
  const signals = [
    ...source.changeSignals([
      source.profiles,
      source.historyItems,
      source.historyVisits,
      source.downloads,
      source.searchTerms,
      source.bookmarks,
    ]),
  ];
  const checks = new ChangeWatcher(
    signals.map(({ gauge }) => gauge),
    { interval: 1, timeout: 5_000, clock: globalThis },
  ).watch(signal);
  return {
    async check(): Promise<Record<string, string>> {
      const { value } = await checks.next();
      assert.ok(value, 'the watch ended');
      return Object.fromEntries(
        signals.map(({ gauge, streams: [first] }) => {
          const outcome = value.get(gauge);
          assert.ok(first);
          assert.ok(outcome);
          return [
            first.name,
            outcome.state === 'failed' ? String(outcome.error) : outcome.state,
          ];
        }),
      );
    },
    [Symbol.dispose](): void {
      for (const { gauge } of signals)
        if (isDisposable(gauge)) gauge[Symbol.dispose]();
    },
  };
}

const isDisposable = (value: object): value is Disposable =>
  Symbol.dispose in value;

// Local State as the browser writes it: a new file that replaces the old one.
async function replaceLocalState(
  root: string,
  names: Record<string, string>,
): Promise<void> {
  const next = join(root, 'Local State.next');
  await writeJson(next, {
    profile: {
      info_cache: Object.fromEntries(
        Object.entries(names).map(([folder, name]) => [folder, { name }]),
      ),
    },
  });
  await rename(next, join(root, 'Local State'));
}

const everyStore = (state: string) => ({
  profiles: state,
  historyItems: state,
  bookmarks: state,
});

test('a Chromium change check that finds nothing changed does not list the data folder again', async (t) => {
  await using scratch = await new TemporaryFiles().directory('chromium-');
  const { root } = await browserFixture(scratch.path, dia);
  using stores = storeChecks(
    new ChromiumSource({ browser: dia, home: scratch.path }),
    t.signal,
  );
  const first = await stores.check();

  // A data folder that this process may enter but not list: a check that
  // lists it fails.
  await chmod(root, 0o300);
  let second: Record<string, string>;
  try {
    second = await stores.check();
  } finally {
    await chmod(root, 0o700);
  }

  assert.deepEqual(
    [first, second],
    [everyStore('changed'), everyStore('unchanged')],
  );
});

test('a Chromium profile that the browser adds or removes is seen at the next check', async (t) => {
  await using scratch = await new TemporaryFiles().directory('chromium-');
  const { root, profile } = await browserFixture(scratch.path, dia);
  using stores = storeChecks(
    new ChromiumSource({ browser: dia, home: scratch.path }),
    t.signal,
  );
  await stores.check();

  await mkdir(profile('Profile 4'));
  createHistory(join(profile('Profile 4'), 'History')).close();
  await replaceLocalState(root, {
    Default: 'Personal',
    'Profile 1': 'Work',
    'Profile 3': 'Empty',
    'Profile 4': 'Travel',
  });
  const added = await stores.check();
  await rm(profile('Profile 1'), { recursive: true });
  await replaceLocalState(root, {
    Default: 'Personal',
    'Profile 3': 'Empty',
    'Profile 4': 'Travel',
  });
  const removed = await stores.check();

  const historyAndProfiles = {
    profiles: 'changed',
    historyItems: 'changed',
    bookmarks: 'unchanged',
  };
  assert.deepEqual([added, removed], [historyAndProfiles, historyAndProfiles]);
});

test('a Chromium folder that gains a History after the watch began, with no entry in Local State, is a profile at the next check', async (t) => {
  await using scratch = await new TemporaryFiles().directory('chromium-');
  const { profile } = await browserFixture(scratch.path, dia);
  await mkdir(profile('Guest Profile'));
  using stores = storeChecks(
    new ChromiumSource({ browser: dia, home: scratch.path }),
    t.signal,
  );
  await stores.check();

  createHistory(join(profile('Guest Profile'), 'History')).close();
  const gained = await stores.check();

  assert.deepEqual(gained, {
    profiles: 'changed',
    historyItems: 'changed',
    bookmarks: 'unchanged',
  });
});

test('a Chromium write to the History or Bookmarks of a profile is seen at the next check, and wakes only its store', async (t) => {
  await using scratch = await new TemporaryFiles().directory('chromium-');
  const { profile } = await browserFixture(scratch.path, dia);
  using stores = storeChecks(
    new ChromiumSource({ browser: dia, home: scratch.path }),
    t.signal,
  );
  await stores.check();

  await writeJson(
    join(profile('Profile 2'), 'Bookmarks'),
    bookmarksFile([work]),
  );
  const bookmarked = await stores.check();
  {
    using history = open(join(profile('Profile 1'), 'History'), {
      journal: new UnchangedJournal(),
    });
    addVisit(history, 2, 1, t2);
  }
  const visited = await stores.check();

  assert.deepEqual(
    [bookmarked, visited],
    [
      {
        profiles: 'unchanged',
        historyItems: 'unchanged',
        bookmarks: 'changed',
      },
      {
        profiles: 'unchanged',
        historyItems: 'changed',
        bookmarks: 'unchanged',
      },
    ],
  );
});

test('a Chromium Bookmarks file that goes away and comes back is a change each time, and wakes only its store', async (t) => {
  await using scratch = await new TemporaryFiles().directory('chromium-');
  const { profile } = await browserFixture(scratch.path, dia);
  const bookmarks = join(profile('Default'), 'Bookmarks');
  using stores = storeChecks(
    new ChromiumSource({ browser: dia, home: scratch.path }),
    t.signal,
  );
  await stores.check();

  await rename(bookmarks, join(scratch.path, 'Bookmarks'));
  const away = await stores.check();
  const stillAway = await stores.check();
  await rename(join(scratch.path, 'Bookmarks'), bookmarks);
  const back = await stores.check();

  assert.deepEqual(
    [away, stillAway, back].map(({ historyItems, bookmarks }) => ({
      historyItems,
      bookmarks,
    })),
    [
      { historyItems: 'unchanged', bookmarks: 'changed' },
      { historyItems: 'unchanged', bookmarks: 'unchanged' },
      { historyItems: 'unchanged', bookmarks: 'changed' },
    ],
  );
});

test('a Chromium write to the Bookmarks of one profile is seen while those of another are kept from this process', async (t) => {
  if (process.getuid?.() === 0) {
    t.skip('chmod denies nothing to root');
    return;
  }
  await using scratch = await new TemporaryFiles().directory('chromium-');
  const { profile } = await browserFixture(scratch.path, dia);
  using stores = storeChecks(
    new ChromiumSource({ browser: dia, home: scratch.path }),
    t.signal,
  );
  await stores.check();

  const states: (string | undefined)[] = [];
  await chmod(profile('Profile 2'), 0o000);
  try {
    states.push((await stores.check()).bookmarks);
    states.push((await stores.check()).bookmarks);
    await writeJson(
      join(profile('Default'), 'Bookmarks'),
      bookmarksFile([work]),
    );
    states.push((await stores.check()).bookmarks);
  } finally {
    await chmod(profile('Profile 2'), 0o700);
  }
  states.push((await stores.check()).bookmarks);

  assert.deepEqual(states, ['changed', 'unchanged', 'changed', 'changed']);
});

// The times of a closed browser's files, as it left them when it quit.
async function leftByBrowser(path: string, written: string): Promise<void> {
  await utimes(path, new Date('2026-10-22T09:00:00.000Z'), new Date(written));
}

test('while a Chromium browser is closed, its history and bookmarks are current as of its last write to any of its stores; while it runs, as of the pass', async (t) => {
  await using scratch = await new TemporaryFiles().directory('chromium-');
  const { root, profile } = await browserFixture(scratch.path, dia);
  await leftByBrowser(join(root, 'Local State'), '2026-10-20T10:41:00.000Z');
  await leftByBrowser(
    join(profile('Default'), 'History'),
    '2026-10-20T10:40:00.000Z',
  );
  await leftByBrowser(
    join(profile('Profile 1'), 'History'),
    '2026-10-20T10:42:21.000Z',
  );
  await leftByBrowser(
    join(profile('Profile 3'), 'History'),
    '2026-10-20T10:00:00.000Z',
  );
  await leftByBrowser(
    join(profile('Default'), 'Bookmarks'),
    '2026-10-20T10:42:22.000Z',
  );
  await leftByBrowser(
    join(profile('Profile 2'), 'Bookmarks'),
    '2026-10-20T10:30:00.000Z',
  );
  // A browser that crashed leaves its lock behind, naming a process that
  // no longer runs.
  const ended = spawnSync(process.execPath, ['-e', '']).pid;
  await symlink(`${hostname()}-${ended}`, join(root, 'SingletonLock'));
  const chromium = await chromiumImport(
    new ChromiumSource({ browser: dia, home: scratch.path }),
    join(scratch.path, 'import'),
    t.signal,
  );
  const currentAsOf = () =>
    Object.fromEntries(
      chromium
        .read('SELECT stream, current_as_of FROM stream_status')
        .map(({ stream, current_as_of }) => [String(stream), current_as_of]),
    );
  const startedAt = () =>
    chromium
      .read('SELECT started_at FROM sync_attempts ORDER BY started_at DESC')
      .at(0)?.started_at;

  await chromium.load();
  const closed = currentAsOf();
  const closedPass = startedAt();
  // The browser runs: its lock names this process on this host.
  await rm(join(root, 'SingletonLock'));
  await symlink(`${hostname()}-${process.pid}`, join(root, 'SingletonLock'));
  await chromium.load();
  const running = currentAsOf();
  const runningPass = startedAt();

  assert.deepEqual(closed, {
    profiles: closedPass,
    historyItems: '2026-10-20T10:42:22.000Z',
    historyVisits: '2026-10-20T10:42:22.000Z',
    downloads: '2026-10-20T10:42:22.000Z',
    searchTerms: '2026-10-20T10:42:22.000Z',
    bookmarks: '2026-10-20T10:42:22.000Z',
  });
  assert.deepEqual(
    running,
    Object.fromEntries(
      Object.keys(closed).map((stream) => [stream, runningPass]),
    ),
  );
});

test('a Chromium browser whose SingletonLock names another host is closed here, and one whose process another user owns runs', async (t) => {
  if (process.getuid?.() === 0) {
    t.skip('root may signal every process');
    return;
  }
  await using scratch = await new TemporaryFiles().directory('chromium-');
  const { root, profile } = await browserFixture(scratch.path, dia);
  await leftByBrowser(join(root, 'Local State'), '2026-10-20T10:41:00.000Z');
  for (const folder of ['Default', 'Profile 1', 'Profile 3'])
    await leftByBrowser(
      join(profile(folder), 'History'),
      '2026-10-20T10:42:21.000Z',
    );
  for (const folder of ['Default', 'Profile 2'])
    await leftByBrowser(
      join(profile(folder), 'Bookmarks'),
      '2026-10-20T10:42:22.000Z',
    );
  const chromium = await chromiumImport(
    new ChromiumSource({ browser: dia, home: scratch.path }),
    join(scratch.path, 'import'),
    t.signal,
  );
  // What the last pass recorded: whether the history was current as of the
  // pass, or as of the browser's last write.
  const historyCurrentAsOf = async (lock: string) => {
    await rm(join(root, 'SingletonLock'), { force: true });
    await symlink(lock, join(root, 'SingletonLock'));
    await chromium.load();
    const [pass] = chromium.read(
      'SELECT started_at FROM sync_attempts ORDER BY started_at DESC LIMIT 1',
    );
    const [status] = chromium.read(
      "SELECT current_as_of FROM stream_status WHERE stream = 'historyVisits'",
    );
    return status?.current_as_of === pass?.started_at
      ? 'pass'
      : status?.current_as_of;
  };

  // A browser on another Mac that shares the folder, with this process's id.
  const otherHost = await historyCurrentAsOf(`another-mac-${process.pid}`);
  // launchd, pid 1, lives and belongs to root: a signal check is refused
  // with EPERM, not ESRCH.
  const otherUser = await historyCurrentAsOf(`${hostname()}-1`);

  assert.equal(otherHost, '2026-10-20T10:42:22.000Z');
  assert.equal(otherUser, 'pass');
});

test('a Chromium pass over a large History holds one visit at a time, so it loads in a small heap', async () => {
  await using scratch = await new TemporaryFiles().directory('chromium-large-');
  const folder = join(dia.root(scratch.path), 'Default');
  await mkdir(folder, { recursive: true });
  {
    using database = createHistory(join(folder, 'History'));
    addUrl(database, 1, 'https://example.com/', t1);
    database.exec(
      `WITH RECURSIVE visit(n) AS (
         SELECT 1 UNION ALL SELECT n + 1 FROM visit WHERE n < 60000
       )
       INSERT INTO visits (id, url, visit_time, external_referrer_url)
         SELECT n, 1, ${t1} - n, 'https://referrer.example/' || hex(randomblob(500))
         FROM visit;`,
    );
  }
  // The import as a host runs it, in a process whose heap is far smaller
  // than the store: a pass that holds every visit at once runs out of it.
  // Each visit carries a 1 KB referrer so the whole set is heavy. The process
  // loads the source from this package's folder, where its dependencies
  // resolve.
  const pass = `
    const { SemaphoreSlim } = await import('@zukhruf/async');
    const { Connection, Copy, Pipeline } = await import('@eltjs/elt');
    const { SQLiteDestination, SQLiteSyncHistory, warehouse } = await import('@eltjs/elt-sqlite');
    const { open } = await import('@zukhruf/sqlite-open');
    const { dia } = await import('@eltjs/sdk-chromium-browser');
    const { ChromiumSource } = await import(process.env.SOURCE);
    const source = new ChromiumSource({ browser: dia, home: process.env.HOME_FOLDER });
    const destination = new SQLiteDestination({ path: process.env.OUT + '/data.sqlite' });
    { using database = open(destination.path); warehouse.apply(database, { rows: 'keep' }); }
    await new Pipeline({ admission: new SemaphoreSlim(1), clock: globalThis,
      history: new SQLiteSyncHistory(),
      connections: [
        new Connection({
          name: 'chromium',
          source,
          destination,
          steps: [new Copy(source.historyVisits, destination.table('historyVisits'), {
            id: 'historyVisits',
            syncMode: 'incremental',
            destinationSyncMode: 'append_dedup',
          })],
        }),
      ],
    }).run();
  `;

  const run = spawnSync(
    process.execPath,
    ['--max-old-space-size=70', '--input-type=module', '-e', pass],
    {
      cwd: join(import.meta.dirname, '..'),
      env: {
        ...process.env,
        SOURCE: pathToFileURL(join(import.meta.dirname, 'chromium-source.ts'))
          .href,
        HOME_FOLDER: scratch.path,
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
      ...imported.prepare('SELECT count(*) AS n FROM historyVisits').get(),
    },
    { n: 60_000 },
  );
});

test('each installed Chromium browser loads this Mac’s profiles into SQLite', async (t) => {
  const home = homedir();
  const installed = chromiumBrowsers.filter(
    (browser) =>
      browser.profiles(home, 'History').length > 0 ||
      browser.profiles(home, 'Bookmarks').length > 0,
  );
  if (installed.length === 0) {
    t.skip('no Chromium browser installed');
    return;
  }
  for (const browser of installed)
    await t.test(browser.name, async (t) => {
      await using scratch = await new TemporaryFiles().directory(
        'chromium-live-',
      );
      const chromium = await chromiumImport(
        new ChromiumSource({ browser, home }),
        scratch.path,
        t.signal,
      );

      const first = written(await chromium.load());

      const profiles = new Set([
        ...browser.profiles(home, 'History').map(({ folder }) => folder),
        ...browser.profiles(home, 'Bookmarks').map(({ folder }) => folder),
      ]);
      assert.equal(first.profiles?.count, profiles.size);
      const count = (view: string) =>
        Number(chromium.read(`SELECT count(*) AS n FROM ${view}`)[0]?.n);
      assert.equal(count('history_items'), first.historyItems?.count);
      assert.equal(count('history_visits'), first.historyVisits?.count);
      assert.equal(count('bookmarks'), first.bookmarks?.count);
      // Each browser installed here holds history or bookmarks in some
      // profile.
      assert.ok(count('history_visits') + count('bookmarks') > 0);
    });
});

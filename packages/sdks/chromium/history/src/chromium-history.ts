import { hash } from 'node:crypto';
import type { SQLOutputValue } from 'node:sqlite';

import type { Snapshot } from '@zukhruf/sqlite-snapshot';

import { chromiumInstant } from '@eltjs/codec-chromium-time';
import type { AppDatabaseVersion } from '@eltjs/sdk-macos-app-database';

import { appDatabase } from './app-database.ts';
import { historyColumns } from './history-columns.ts';
import {
  type TransitionQualifier,
  type TransitionType,
  transitionQualifiers,
  transitionType,
} from './page-transition.ts';

type Row = Record<string, SQLOutputValue>;

const microsPerDay = 86_400_000_000n;
// Chromium removes a visit 90 days after it happened (kExpireDaysThreshold in
// history_backend.h), and the visit of a frame that loaded on its own 3 days
// sooner (kEarlyExpirationAdvanceDays in expire_history_backend.cc). A URL
// goes with its last visit.
const keptDays = 90n;
const earlyDays = 3n;

export type HistoryUrl = {
  readonly id: number;
  readonly url: string;
  readonly title: string;
  readonly visitCount: number;
  readonly typedCount: number;
  readonly lastVisitedAt: string | null;
  readonly hidden: boolean;
  readonly expiresAt: string | null;
};

export type HistoryVisit = {
  readonly id: number;
  readonly urlId: number;
  readonly visitedAt: string | null;
  readonly fromVisitId: number | null;
  readonly externalReferrerUrl: string | null;
  readonly transition: number;
  readonly transitionType: TransitionType | null;
  readonly transitionQualifiers: readonly TransitionQualifier[];
  readonly segmentId: number | null;
  readonly durationMicros: number;
  readonly incrementedOmniboxTypedScore: boolean;
  readonly openerVisitId: number | null;
  readonly originatorCacheGuid: string | null;
  readonly originatorVisitId: number | null;
  readonly originatorFromVisitId: number | null;
  readonly originatorOpenerVisitId: number | null;
  readonly knownToSync: boolean;
  readonly considerForNtpMostVisited: boolean;
  readonly visitedLinkId: number | null;
  readonly appId: string | null;
  readonly source: number;
  readonly context: VisitContext | null;
  readonly expiresAt: string | null;
};

// What the browser noted about a visit as it happened, in
// context_annotations. Chromium keeps it for some visits only.
export type VisitContext = {
  readonly flags: number;
  readonly durationSinceLastVisitMicros: number;
  readonly pageEndReason: number;
  readonly totalForegroundDurationMicros: number;
  readonly browserType: number;
  readonly windowId: number;
  readonly tabId: number;
  // Random 64-bit ids, past what a JavaScript number holds, as decimal text;
  // -1 is none.
  readonly taskId: string;
  readonly rootTaskId: string;
  readonly parentTaskId: string;
  readonly responseCode: number;
};

export type HistoryDownload = {
  readonly id: number;
  readonly guid: string;
  readonly currentPath: string;
  readonly targetPath: string;
  readonly startedAt: string | null;
  readonly endedAt: string | null;
  readonly receivedBytes: number;
  readonly totalBytes: number;
  readonly state: number;
  readonly dangerType: number;
  readonly interruptReason: number;
  readonly hash: string | null;
  readonly opened: boolean;
  readonly lastAccessedAt: string | null;
  readonly transient: boolean;
  readonly referrer: string | null;
  readonly siteUrl: string | null;
  readonly embedderDownloadData: Uint8Array | null;
  readonly tabUrl: string | null;
  readonly tabReferrerUrl: string | null;
  readonly httpMethod: string | null;
  readonly byExtensionId: string | null;
  readonly byExtensionName: string | null;
  readonly byWebAppId: string | null;
  readonly etag: string | null;
  readonly lastModified: string | null;
  readonly mimeType: string | null;
  readonly originalMimeType: string | null;
  // Each URL the download went through, redirects first, the file last.
  readonly urlChain: readonly string[];
};

export type HistorySearchTerm = {
  // The row's rowid: keyword_search_terms declares no key, so this is the
  // only identity History keeps; a VACUUM can renumber it.
  readonly id: number;
  readonly keywordId: number;
  readonly urlId: number;
  readonly term: string;
  readonly normalizedTerm: string;
  readonly expiresAt: string | null;
};

// The ids from first to last, both included.
export type IdRange = { readonly first: number; readonly last: number };

// One range of a table's ids that holds rows, and a SHA-256 of every column
// that the range's read gives, of each row in id order: it changes when a row
// of the range is added, changed or removed, as pt-table-checksum's chunk
// checksum does.
export type IdRangeDigest = IdRange & { readonly digest: string };

// One profile's History, at the last commit of the browser. The browser holds
// the database with SQLite's exclusive locking mode while it runs, so the
// reader reads a checked copy. Each read gives its rows one at a time.
// urlRanges and visitRanges split their table into ranges of size ids, the
// first at a multiple of size, so that a reader reads only the ranges whose
// digest changed.
export interface ChromiumHistory extends Disposable {
  urlRanges(size: number): readonly IdRangeDigest[];
  urls(range: IdRange): IteratorObject<HistoryUrl, undefined>;
  visitRanges(size: number): readonly IdRangeDigest[];
  visits(range: IdRange): IteratorObject<HistoryVisit, undefined>;
  downloads(): IteratorObject<HistoryDownload, undefined>;
  searchTerms(): IteratorObject<HistorySearchTerm, undefined>;
}

// expires: whether the browser removes old history as Chromium does; then
// each visit, URL and search term says when it goes.
export async function openChromiumHistory(
  path: string,
  { expires }: { expires: boolean },
): Promise<ChromiumHistory> {
  const snapshot = await appDatabase.snapshotOfExclusiveOwner(path);
  // A profile that never kept history has a History with no tables.
  if (snapshot.all('SELECT name FROM sqlite_schema LIMIT 1').length === 0) {
    snapshot[Symbol.dispose]();
    return new EmptyHistory();
  }
  snapshot.requireColumns(historyColumns);
  return new StoredHistory(snapshot, expires);
}

// Changes with each commit of the browser to a profile's History.
export function chromiumHistoryVersion(path: string): AppDatabaseVersion {
  return appDatabase.versionOfExclusiveOwner(path);
}

// When the browser last committed to a profile's History.
export function chromiumHistoryLastWrite(path: string): Date {
  return appDatabase.lastWrite(path);
}

class EmptyHistory implements ChromiumHistory {
  urlRanges() {
    return [];
  }
  urls() {
    return Iterator.from<HistoryUrl>([]);
  }
  visitRanges() {
    return [];
  }
  visits() {
    return Iterator.from<HistoryVisit>([]);
  }
  downloads() {
    return Iterator.from<HistoryDownload>([]);
  }
  searchTerms() {
    return Iterator.from<HistorySearchTerm>([]);
  }
  [Symbol.dispose](): void {}
}

class StoredHistory implements ChromiumHistory {
  readonly #snapshot: Snapshot;
  readonly #expires: boolean;

  constructor(snapshot: Snapshot, expires: boolean) {
    this.#snapshot = snapshot;
    this.#expires = expires;
  }

  urlRanges(size: number): readonly IdRangeDigest[] {
    return this.#ranges(urlRead, size);
  }

  urls(range: IdRange) {
    return this.#rows(urlRead, range).map((row): HistoryUrl => ({
      id: integer(row.id),
      url: text(row.url),
      title: text(row.title),
      visitCount: integer(row.visit_count),
      typedCount: integer(row.typed_count),
      lastVisitedAt: instant(row.last_visit_time),
      hidden: flag(row.hidden),
      // A URL goes with its last visit, 87 days after it at the soonest.
      expiresAt: this.#expiry(row.last_visit_time, keptDays - earlyDays),
    }));
  }

  visitRanges(size: number): readonly IdRangeDigest[] {
    return this.#ranges(visitRead, size);
  }

  visits(range: IdRange) {
    return this.#rows(visitRead, range).map((row): HistoryVisit => {
      const transition = integer(row.transition);
      const type = transitionType(transition);
      return {
        id: integer(row.id),
        urlId: integer(row.url),
        visitedAt: instant(row.visit_time),
        fromVisitId: reference(row.from_visit),
        externalReferrerUrl: optionalText(row.external_referrer_url),
        transition,
        transitionType: type,
        transitionQualifiers: transitionQualifiers(transition),
        segmentId: reference(row.segment_id),
        durationMicros: integer(row.visit_duration),
        incrementedOmniboxTypedScore: flag(row.incremented_omnibox_typed_score),
        openerVisitId: reference(row.opener_visit),
        originatorCacheGuid: optionalText(row.originator_cache_guid),
        originatorVisitId: reference(row.originator_visit_id),
        originatorFromVisitId: reference(row.originator_from_visit),
        originatorOpenerVisitId: reference(row.originator_opener_visit),
        knownToSync: flag(row.is_known_to_sync),
        considerForNtpMostVisited: flag(row.consider_for_ntp_most_visited),
        visitedLinkId: reference(row.visited_link_id),
        appId: optionalText(row.app_id),
        // Chromium writes a source only for a visit the user did not
        // browse to on this device; a visit with none was browsed (1).
        source: row.source === null ? 1 : integer(row.source),
        context: row.context_visit_id === null ? null : context(row),
        expiresAt: this.#expiry(
          row.visit_time,
          type === 'auto_subframe' ? keptDays - earlyDays : keptDays,
        ),
      };
    });
  }

  downloads() {
    const chains = new Map<number, string[]>();
    for (const row of this.#snapshot.iterate(
      'SELECT id, url FROM downloads_url_chains ORDER BY id, chain_index',
    )) {
      const id = integer(row.id);
      chains.set(id, [...(chains.get(id) ?? []), text(row.url)]);
    }
    return this.#snapshot
      .iterate(
        `SELECT id, guid, current_path, target_path,
           CAST(start_time AS TEXT) AS start_time,
           CAST(end_time AS TEXT) AS end_time, received_bytes, total_bytes,
           state, danger_type, interrupt_reason, hash, opened,
           CAST(last_access_time AS TEXT) AS last_access_time, transient,
           referrer, site_url,
           CAST(embedder_download_data AS BLOB) AS embedder_download_data,
           tab_url,
           tab_referrer_url, http_method, by_ext_id, by_ext_name,
           by_web_app_id, etag, last_modified, mime_type, original_mime_type
         FROM downloads ORDER BY id`,
      )
      .map((row): HistoryDownload => ({
        id: integer(row.id),
        guid: text(row.guid),
        currentPath: text(row.current_path),
        targetPath: text(row.target_path),
        startedAt: instant(row.start_time),
        endedAt: instant(row.end_time),
        receivedBytes: integer(row.received_bytes),
        totalBytes: integer(row.total_bytes),
        state: integer(row.state),
        dangerType: integer(row.danger_type),
        interruptReason: integer(row.interrupt_reason),
        hash:
          row.hash instanceof Uint8Array && row.hash.length > 0
            ? row.hash.toHex()
            : null,
        opened: flag(row.opened),
        lastAccessedAt: instant(row.last_access_time),
        transient: flag(row.transient),
        referrer: optionalText(row.referrer),
        siteUrl: optionalText(row.site_url),
        embedderDownloadData: optionalBytes(row.embedder_download_data),
        tabUrl: optionalText(row.tab_url),
        tabReferrerUrl: optionalText(row.tab_referrer_url),
        httpMethod: optionalText(row.http_method),
        byExtensionId: optionalText(row.by_ext_id),
        byExtensionName: optionalText(row.by_ext_name),
        byWebAppId: optionalText(row.by_web_app_id),
        etag: optionalText(row.etag),
        lastModified: optionalText(row.last_modified),
        mimeType: optionalText(row.mime_type),
        originalMimeType: optionalText(row.original_mime_type),
        urlChain: chains.get(integer(row.id)) ?? [],
      }));
  }

  searchTerms() {
    return this.#snapshot
      .iterate(
        `SELECT k.rowid, k.keyword_id, k.url_id, k.term, k.normalized_term,
           CAST(u.last_visit_time AS TEXT) AS last_visit_time
         FROM keyword_search_terms k LEFT JOIN urls u ON u.id = k.url_id
         ORDER BY k.rowid`,
      )
      .map((row): HistorySearchTerm => ({
        id: integer(row.rowid),
        keywordId: integer(row.keyword_id),
        urlId: integer(row.url_id),
        term: text(row.term),
        normalizedTerm: text(row.normalized_term),
        // A search term goes with its URL.
        expiresAt: this.#expiry(row.last_visit_time, keptDays - earlyDays),
      }));
  }

  // The rows of the ids from first to last, in id order.
  #rows({ columns, source }: IdRangeRead, { first, last }: IdRange) {
    return this.#snapshot.iterate(
      `SELECT ${Object.entries(columns)
        .map(([name, value]) => `${value} AS ${name}`)
        .join(', ')}
       ${source} WHERE ${columns.id} BETWEEN ? AND ? ORDER BY ${columns.id}`,
      first,
      last,
    );
  }

  // quote() keeps NULL, a number and its text apart in the digest.
  #ranges({ columns, source }: IdRangeRead, size: number): IdRangeDigest[] {
    if (!Number.isSafeInteger(size) || size < 1)
      throw new RangeError(
        `A History range holds a positive whole number of ids, not ${size}`,
      );
    return this.#snapshot
      .iterate(
        `SELECT ${columns.id} / ? AS bucket,
           group_concat(concat_ws(char(31), ${Object.values(columns)
             .map((value) => `quote(${value})`)
             .join(', ')}), char(30) ORDER BY ${columns.id}) AS rows
         ${source} GROUP BY 1 ORDER BY 1`,
        // node:sqlite binds a number as a REAL, whose division keeps the
        // fraction; a bigint binds as an INTEGER.
        BigInt(size),
      )
      .map(({ bucket, rows }) => {
        const first = integer(bucket) * size;
        return {
          first,
          last: first + size - 1,
          digest: hash('sha256', text(rows), 'base64url'),
        };
      })
      .toArray();
  }

  // When Chromium removes a row, days after time, to the millisecond; null
  // when the browser keeps every row. A row with no time, such as a search
  // term whose URL is gone, is past its removal time.
  #expiry(time: unknown, days: bigint): string | null {
    if (!this.#expires) return null;
    const micros = typeof time === 'string' ? BigInt(time) : 0n;
    const instant = chromiumInstant(micros + days * microsPerDay);
    return instant === null ? null : `${instant.slice(0, 23)}Z`;
  }

  [Symbol.dispose](): void {
    this.#snapshot[Symbol.dispose]();
  }
}

// A read by id range: each column it gives by name with the SQL that gives
// it, id the row's id, and the FROM clause with its joins. A range's digest
// covers the same columns, so a change that the read can see changes the
// digest.
type IdRangeRead = {
  readonly columns: { readonly id: string } & Readonly<Record<string, string>>;
  readonly source: string;
};

const urlRead: IdRangeRead = {
  columns: {
    id: 'id',
    url: 'url',
    title: 'title',
    visit_count: 'visit_count',
    typed_count: 'typed_count',
    last_visit_time: 'CAST(last_visit_time AS TEXT)',
    hidden: 'hidden',
  },
  source: 'FROM urls',
};

const visitRead: IdRangeRead = {
  columns: {
    id: 'v.id',
    url: 'v.url',
    visit_time: 'CAST(v.visit_time AS TEXT)',
    from_visit: 'v.from_visit',
    external_referrer_url: 'v.external_referrer_url',
    transition: 'v.transition',
    segment_id: 'v.segment_id',
    visit_duration: 'v.visit_duration',
    incremented_omnibox_typed_score: 'v.incremented_omnibox_typed_score',
    opener_visit: 'v.opener_visit',
    originator_cache_guid: 'v.originator_cache_guid',
    originator_visit_id: 'v.originator_visit_id',
    originator_from_visit: 'v.originator_from_visit',
    originator_opener_visit: 'v.originator_opener_visit',
    is_known_to_sync: 'v.is_known_to_sync',
    consider_for_ntp_most_visited: 'v.consider_for_ntp_most_visited',
    visited_link_id: 'v.visited_link_id',
    app_id: 'v.app_id',
    source: 's.source',
    context_visit_id: 'c.visit_id',
    context_annotation_flags: 'c.context_annotation_flags',
    duration_since_last_visit: 'c.duration_since_last_visit',
    page_end_reason: 'c.page_end_reason',
    total_foreground_duration: 'c.total_foreground_duration',
    browser_type: 'c.browser_type',
    window_id: 'c.window_id',
    tab_id: 'c.tab_id',
    task_id: 'CAST(c.task_id AS TEXT)',
    root_task_id: 'CAST(c.root_task_id AS TEXT)',
    parent_task_id: 'CAST(c.parent_task_id AS TEXT)',
    response_code: 'c.response_code',
  },
  source: `FROM visits v
    LEFT JOIN visit_source s ON s.id = v.id
    LEFT JOIN context_annotations c ON c.visit_id = v.id`,
};

function context(row: Row): VisitContext {
  return {
    flags: integer(row.context_annotation_flags),
    durationSinceLastVisitMicros: integer(row.duration_since_last_visit),
    pageEndReason: integer(row.page_end_reason),
    totalForegroundDurationMicros: integer(row.total_foreground_duration),
    browserType: integer(row.browser_type),
    windowId: integer(row.window_id),
    tabId: integer(row.tab_id),
    taskId: text(row.task_id),
    rootTaskId: text(row.root_task_id),
    parentTaskId: text(row.parent_task_id),
    responseCode: integer(row.response_code),
  };
}

function integer(value: unknown): number {
  if (typeof value !== 'number')
    throw new TypeError(`History holds ${String(value)} for a number`);
  return value;
}

function text(value: unknown): string {
  if (typeof value !== 'string')
    throw new TypeError(`History holds ${String(value)} for a text`);
  return value;
}

// Chromium writes an empty text for none.
function optionalText(value: unknown): string | null {
  return value === null || value === '' ? null : text(value);
}

// Bytes Chromium writes into a VARCHAR column, read as a BLOB, since the text
// can hold NUL bytes; an empty value is none.
function optionalBytes(value: unknown): Uint8Array | null {
  if (!(value instanceof Uint8Array))
    throw new TypeError(`History holds ${String(value)} for bytes`);
  return value.length === 0 ? null : value;
}

// Chromium's ids start at 1, and it writes 0 for none.
function reference(value: unknown): number | null {
  return value === null || value === 0 ? null : integer(value);
}

function flag(value: unknown): boolean {
  return integer(value) !== 0;
}

function instant(value: unknown): string | null {
  return value === null ? null : chromiumInstant(BigInt(text(value)));
}

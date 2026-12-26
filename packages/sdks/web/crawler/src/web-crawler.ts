import { hash } from 'node:crypto';

import { type Got, HTTPError, RequestError, type Response } from 'got';
import { z } from 'zod';

import {
  type Answered,
  CrawlDisallowed,
  CrawlEnded,
  CrawlHandedOff,
  CrawlRequested,
  CrawlStarted,
  type Errored,
  crawlChannels,
} from './crawl-channels.ts';
import {
  type CrawlErrorReason,
  requestErrorReason,
} from './crawl-error-reason.ts';
import { OriginLane } from './origin-lane.ts';
import type {
  CrawlClock,
  OriginRecords,
  Unreachable,
} from './origin-records.ts';
import {
  type CrawlRequest,
  type Finding,
  type PageLocation,
  type Priority,
  type Reader,
  type Route,
  isHtml,
  priorities,
} from './reader.ts';
import {
  type Change,
  type Outcome,
  type RevisitPolicy,
  type Schedule,
} from './revisit-policy.ts';
import { RobotsRules } from './robots-rules.ts';
import { httpUrl, webUrl } from './web-url.ts';

// The entry being handed out, the page handed back, and the visit's schedule,
// added to #handed and the URLs once the next entry is requested.
type Turn = {
  readonly current: Entry | null;
  readonly hand: string | null;
  readonly visit: {
    readonly before: KnownUrl | undefined;
    readonly after: KnownUrl;
  } | null;
};

const idle: Turn = { current: null, hand: null, visit: null };

export class CrawlError extends Error {
  override readonly name = 'CrawlError';
  readonly url: string;
  /** The URL is a page the crawl would have handed back, not a starting URL or a document such as a sitemap. */
  readonly page: boolean;
  /** Why the crawl could not read the URL. */
  readonly reason: CrawlErrorReason;

  constructor(
    url: string,
    cause: unknown,
    page: boolean,
    reason: CrawlErrorReason,
  ) {
    super(
      `Crawl could not read ${url}: ${Error.isError(cause) ? cause.message : String(cause)}`,
      { cause },
    );
    this.url = url;
    this.page = page;
    this.reason = reason;
  }
}

/**
 * What one read named: the URL that a response came from and each URL in the
 * crawl's scope that the response names, whether the crawl already knows it
 * or not. A request that was redirected names the URL it was redirected to.
 */
export type ListingRoutes = {
  readonly listingUrl: string;
  /**
   * What each reader named in the response, at the reader's position among
   * the crawl's readers: each URL at every place that the reader finds it.
   * Null for a reader that skipped the response or could not read it, so the
   * response names more than this read gives. A redirect, which no reader
   * reads, names nothing to any reader.
   */
  readonly readers: readonly (readonly Route[] | null)[];
  /** The URL that the response redirects to; null when it does not redirect. */
  readonly redirect: string | null;
};

export type CrawledPage = PageLocation & {
  readonly response: Response;
  readonly change: Change;
  /** What this read of the page named. */
  readonly routes: readonly ListingRoutes[];
};
export type CrawlFailure = PageLocation & { readonly error: CrawlError };
/** A URL the crawl downloaded for its readers without handing it back: a moment to take a snapshot. */
export type CrawlProgress = {
  readonly progress: string;
  /** What this read of the URL named; none when no reader read it. */
  readonly routes: readonly ListingRoutes[];
};
/** A known page the crawl did not request, whose last download succeeded: it still exists, unchanged as far as the crawl knows. */
export type CrawlDeferral = { readonly deferred: PageLocation };
/**
 * A page the crawl would hand back whose visit is gone: it answered 404 or
 * 410, or failed a third visit in a row (ADR 0008). It is an answer, not a
 * failure, as Nutch's STATUS_FETCH_GONE is a status (ADR 0010).
 */
export type CrawlGone = {
  readonly gone: PageLocation;
  /** What this read of the URL named; none when no reader read it. */
  readonly routes: readonly ListingRoutes[];
};

// What a response tells of its request: Got times each request it sends.
function answered(response: Response): Answered {
  return {
    status: response.statusCode,
    bytes: response.rawBody.byteLength,
    timings: response.timings ?? null,
  };
}

// Smooth weighted round-robin weights (nginx's deterministic form of the
// biased front-queue selector, Introduction to Information Retrieval §20.2.3).
const weights = { page: 4, link: 2, backfill: 1 } as const;

const entrySchema = z.object({
  url: z.string(),
  listingUrl: z.string(),
  lastModified: z.string().nullable(),
  published: z.string().nullable(),
  // The language copies that the listing declares for this URL.
  localizedVersions: z
    .array(z.object({ language: z.string(), url: z.string() }))
    .readonly(),
  hops: z.number().int().nonnegative(),
  // The starting URL that this request is, or that a redirect of it led here; null for any other URL.
  start: z.string().nullable(),
  page: z.boolean(),
  // Some reader reads it as a document.
  document: z.boolean(),
  // Some reader found it as a list of pages.
  list: z.boolean(),
  // How readers expand it: 'origin' for a starting URL, 'step' for a page that a list hands back on an origin that no starting URL names.
  expand: z.enum(['origin', 'step']).nullable(),
  // A one-step expansion found it, directly or through what it found, such as the sitemaps of its robots.txt: the crawl keeps only its findings that match the expand patterns, and expands none.
  within: z.boolean(),
  priority: z.enum(priorities),
  // Its provenance came from a link, so a listing's provenance replaces it.
  linked: z.boolean(),
  // The page's own URLs, when every finding of the URL says that it is a
  // second address of a page. No key for a URL that is a page of its own: a
  // host's store refuses an undefined value.
  secondAddressOf: z.array(z.string()).readonly().optional(),
  tolerate: z.union([z.array(z.number().int()).readonly(), z.literal('any')]),
  notes: z.array(z.unknown()),
  // The request that a redirect of another request makes, which continues
  // it: its redirects so far, the readers that admitted the first request,
  // whether include selected that request's page, and the Got context of the
  // request that redirected, as Got carries a request's options to each hop.
  // Null for a URL that a reader found.
  redirect: z
    .object({
      hops: z.number().int().positive(),
      wanted: z.array(z.boolean()),
      included: z.boolean(),
      context: z.record(z.string(), z.json()),
    })
    .nullable(),
});
type Entry = z.infer<typeof entrySchema>;

// The SHA-256 of the last body that a download got, or null when no
// download got one since the URL was found or last redirected.
const digestSchema = z.string().nullable();

const lastSchema = z.discriminatedUnion('kind', [
  // A body, or a 304 answer, which keeps the body before it, as Nutch's
  // CrawlDbReducer keeps the old signature for STATUS_FETCH_NOTMODIFIED.
  z.object({ kind: z.literal('fetched'), digest: digestSchema }),
  z.object({
    kind: z.literal('redirect'),
    target: z.string(),
    // 301 or 308 (RFC 9110 §15.4.2, §15.4.9).
    permanent: z.boolean(),
  }),
  // No answer to keep. It keeps the body digest before it, as Nutch's
  // CrawlDbReducer keeps the old signature for STATUS_FETCH_RETRY and
  // _GONE, and counts the visits since the last one that succeeded: the
  // failed ones, as CrawlDatum's retriesSinceFetch, and the gone ones.
  z.object({
    kind: z.literal('failed'),
    digest: digestSchema,
    failures: z.number().int().nonnegative(),
    gone: z.number().int().nonnegative(),
    // The last visit was a gone visit: a 404 or a 410, or a third failed
    // visit in a row (ADR 0008).
    goneVisit: z.boolean(),
  }),
]);
type Last = z.infer<typeof lastSchema>;

const knownUrlSchema = z.object({
  // The URL as the crawl last requested it.
  entry: entrySchema,
  // What its last visit got, as Nutch's CrawlDatum keeps a fetched page's
  // signature apart from its redirect statuses: a body with its SHA-256, a
  // redirect with its target, or a failure.
  last: lastSchema,
  due: z.number().nullable(),
  history: z.unknown(),
});
type KnownUrl = z.infer<typeof knownUrlSchema>;

// A URL that waits in the frontier, with its place in the order found, as
// Crawlee's request records keep an orderNo: a resumed crawl requests an
// origin's URLs in this order.
const pendingUrlSchema = z.object({
  entry: entrySchema,
  order: z.number().int().nonnegative(),
});
type PendingUrl = z.infer<typeof pendingUrlSchema>;

// One record for each URL, as Nutch keeps a CrawlDatum and StormCrawler a row
// for each URL: what its last visit got, its place in the frontier, or both.
const crawlUrlSchema = z.union([
  z.object({ known: knownUrlSchema, pending: pendingUrlSchema.nullable() }),
  z.object({ known: z.null(), pending: pendingUrlSchema }),
]);
export type CrawlUrl = z.infer<typeof crawlUrlSchema>;

const mementoSchema = z.object({
  // The unfinished crawl, or null once it is complete.
  crawl: z
    .object({
      states: z.array(z.unknown()),
      // Origins of the starting URLs: a list's page on another origin is expanded one step.
      origins: z.array(z.string()),
    })
    .nullable(),
  // Each starting URL that answered with an HTML or Markdown page, across
  // crawls, with the origin that answered: LinkReader follows links there
  // also in a crawl that does not read the starting page.
  pages: z.record(z.string(), z.string()),
  // The scope that the URL records were read under: a SHA-256 of the include
  // and expand patterns. A memento written before the crawl kept its scope has
  // none, and its scope counts as another (#3541).
  scope: z.string().optional(),
});
export type CrawlMemento = z.infer<typeof mementoSchema>;

// The scope of a crawl as one value: a URL that a listing names is kept or
// dropped by the include and expand patterns, each pattern by its parts, in
// any order.
function scopeOf({ include, expand }: CrawlOptions): string {
  const patterns = (list: readonly URLPattern[] | undefined) =>
    list
      ?.map((pattern) =>
        JSON.stringify([
          pattern.protocol,
          pattern.username,
          pattern.password,
          pattern.hostname,
          pattern.port,
          pattern.pathname,
          pattern.search,
          pattern.hash,
        ]),
      )
      .toSorted() ?? null;
  return hash(
    'sha256',
    JSON.stringify({ include: patterns(include), expand: patterns(expand) }),
  );
}

/**
 * What changed since the last snapshot: the memento, which is small, and the
 * records of the URLs that changed, by URL, to put, and of those that left
 * the crawl, to remove. A host keeps every URL record it was given and
 * applies each snapshot's changes in order.
 */
export type CrawlSnapshot = {
  readonly memento: CrawlMemento;
  readonly urls: {
    readonly put: ReadonlyMap<string, CrawlUrl>;
    readonly remove: ReadonlySet<string>;
  };
};

/**
 * What a crawl resumes from: the last snapshot's memento and every URL record
 * that the snapshots so far left, by URL. A host's store gives them back as
 * unknown values, which the crawl checks; `applySnapshot` gives them typed.
 */
export type SavedCrawl<Memento = unknown, Url = unknown> = {
  readonly memento: Memento;
  readonly urls: ReadonlyMap<string, Url>;
};

/**
 * Applies a snapshot to what a host keeps, as a store applies each save: it
 * removes the URLs of `urls.remove`, then puts the records of `urls.put`, and
 * the snapshot's memento replaces the last. A null saved crawl knows no URL.
 * It gives a new value, which `crawl()` resumes from, and changes neither
 * argument, as immer's `applyPatches` and Automerge's `applyChanges` apply
 * the changes that their producers give.
 */
export function applySnapshot<Url = CrawlUrl>(
  saved: SavedCrawl<unknown, Url> | null,
  { memento, urls }: CrawlSnapshot,
): SavedCrawl<CrawlMemento, Url | CrawlUrl> {
  const records = new Map<string, Url | CrawlUrl>(saved?.urls);
  for (const url of urls.remove) records.delete(url);
  for (const [url, record] of urls.put) records.set(url, record);
  return { memento, urls: records };
}

export type CrawlOptions = {
  readonly signal: AbortSignal;
  /** Pages to hand back; other pages are downloaded only when a reader wants them. */
  readonly include?: readonly [URLPattern, ...URLPattern[]];
  /**
   * URLs to keep from a one-step expansion. A page that a list hands back on
   * an origin that no starting URL names is expanded one step: readers find
   * its links on every origin and the sitemaps of its origin's robots.txt, and
   * the crawl keeps only the pages and lists that match a pattern. Omitted,
   * the crawl expands only the starting origins.
   */
  readonly expand?: readonly [URLPattern, ...URLPattern[]];
};

export interface Crawl extends AsyncIterable<
  CrawledPage | CrawlFailure | CrawlProgress | CrawlDeferral | CrawlGone
> {
  /**
   * What changed in the crawl since the last snapshot, as plain data. The
   * entry handed out last stays unfinished until the next is requested.
   */
  snapshot(): CrawlSnapshot;
  /** The crawl requested every URL it had, so a crawl resumed from it starts a new one. */
  readonly complete: boolean;
  /** The caller could not use a page it was handed back, so the page is due again as a failed one. */
  fail(url: string): void;
  /**
   * The caller could not finish the run for a reason that is not one page's,
   * such as a full disk, so the next crawl is due when its starting URLs are
   * due again as failed ones: a host's schedule outlives a failed run.
   */
  abandon(): void;
  /** When the next crawl has a known URL due, starting URLs included; null when none ever is. */
  nextDue(): number | null;
  /**
   * The pages whose last visit failed, which the crawl would hand back: its
   * dead letters, sorted. A page leaves once a visit of it succeeds; a
   * document that failed, such as a sitemap, is none.
   */
  failures(): readonly string[];
}

export class WebCrawler {
  readonly #http: Got;
  readonly #origins: OriginRecords;
  readonly #readers: readonly Reader<unknown, unknown>[];
  readonly #revisit: RevisitPolicy<unknown>;
  readonly #clock: CrawlClock;

  /**
   * One crawler for each list of starting URLs, with the revisit policy of
   * its copy. The origins' records are shared: every crawl of one read asks
   * the same record of each origin.
   */
  constructor(
    http: Got,
    origins: OriginRecords,
    readers: readonly Reader<unknown, unknown>[],
    revisit: RevisitPolicy<unknown>,
    clock: CrawlClock,
  ) {
    if (readers.length === 0)
      throw new TypeError('At least one reader is required');
    this.#http = http;
    this.#origins = origins;
    this.#readers = readers.slice();
    this.#revisit = revisit;
    this.#clock = clock;
  }

  /**
   * Continues the saved crawl's unfinished crawl, or starts a new one from
   * the starting URLs and every known URL that is due. A null saved crawl
   * knows no URL.
   */
  crawl(
    starts: readonly string[],
    saved: SavedCrawl | null,
    options: CrawlOptions,
  ): Crawl {
    const memento =
      saved === null
        ? { crawl: null, pages: {}, scope: undefined }
        : mementoSchema.parse(saved.memento);
    const { crawl, pages } = memento;
    const scope = scopeOf(options);
    // The saved crawl read its URLs under another scope, such as an include
    // that selects fewer pages: its listings dropped the URLs that this scope
    // keeps, so every listing is due at once, as a stream whose definition
    // changed is read again (#3541).
    const rescoped = saved !== null && memento.scope !== scope;
    const records = [...(saved?.urls ?? [])].map(
      ([url, record]) => [url, crawlUrlSchema.parse(record)] as const,
    );
    const known = new Map(
      records.flatMap(([url, record]) =>
        record.known === null
          ? []
          : [
              [
                url,
                {
                  ...record.known,
                  entry: this.#restore(record.known.entry),
                  history: this.#revisit.histories
                    .nullable()
                    .parse(record.known.history),
                },
              ] as const,
            ],
      ),
    );
    // A store gives its records back in an order of its own, such as its
    // keys': the frontier takes them back in the order found.
    const pending = records
      .flatMap(([, record]) =>
        record.pending === null ? [] : [record.pending],
      )
      .toSorted((a, b) => a.order - b.order)
      .map(({ entry, order }) => ({ entry: this.#restore(entry), order }));
    const startUrls = starts.map((start) => webUrl(start, start));
    const run = (
      at: number,
      states: unknown[],
      resumed: readonly PendingUrl[],
      starting: readonly string[],
    ) =>
      new CrawlRun(
        this.#http,
        this.#origins,
        this.#readers,
        this.#revisit,
        options,
        this.#clock,
        {
          at,
          states,
          pending: resumed,
          entries: due,
          starting,
          starts: startUrls.map(start),
          resumed: crawl !== null,
          scope,
          rescoped,
          known,
          // Only the current starting URLs' pages count.
          pages: new Map(
            Object.entries(pages).filter(([url]) => startUrls.includes(url)),
          ),
          revisits: [...known.values()].flatMap(({ entry }) =>
            startUrls.includes(entry.url)
              ? []
              : [
                  {
                    ...entry,
                    start: null,
                    expand: entry.expand === 'origin' ? null : entry.expand,
                  },
                ],
          ),
        },
      );
    const start = (url: string): Entry => ({
      url,
      listingUrl: url,
      lastModified: null,
      published: null,
      localizedVersions: [],
      hops: 0,
      start: url,
      page: false,
      document: true,
      list: false,
      expand: 'origin',
      within: false,
      priority: 'listing',
      linked: false,
      tolerate: [],
      notes: this.#readers.map(() => null),
      redirect: null,
    });
    const now = this.#clock.Date.now();
    // Each run is timed at its own start, and it requests each starting URL
    // that it never visited or that its revisit policy makes due by then, in
    // a new crawl and in one it continues, whatever ended the last run: as
    // Nutch's generate step selects every due URL, seeds included, in each
    // cycle, so a list is not held up by an expansion budget, an interruption
    // or a block, and the starts' new findings enter the frontier as usual.
    const due = startUrls.flatMap((url) => {
      const visit = known.get(url);
      return visit === undefined ||
        rescoped ||
        this.#revisit.due(
          { ...start(url), start: true, startingOrigin: true },
          { ...visit, lastModified: visit.entry.lastModified },
          now,
        )
        ? [start(url)]
        : [];
    });
    if (crawl !== null)
      return run(
        now,
        this.#readers.map((reader, index) =>
          reader.states.parse(crawl.states[index]),
        ),
        pending,
        crawl.origins,
      );
    return run(
      now,
      this.#readers.map((reader) => reader.open()),
      pending,
      [...new Set(startUrls.map((url) => new URL(url).origin))],
    );
  }

  #restore(entry: Entry): Entry {
    return {
      ...entry,
      notes: this.#readers.map((reader, index) =>
        reader.notes.nullable().parse(entry.notes[index]),
      ),
    };
  }
}

// A run that still has entries to request, or that held some back for a later run.
class Crawling {}

// A run that requested every entry it had: its memento has no crawl to resume.
class Finished {}

// A run that its caller could not finish: the next crawl continues it when
// the starting URLs are due again as failed ones, or never when null.
class Abandoned {
  readonly due: number | null;
  constructor(due: number | null) {
    this.due = due;
  }
}

class CrawlRun implements Crawl {
  readonly #http: Got;
  readonly #origins: OriginRecords;
  readonly #readers: readonly Reader<unknown, unknown>[];
  readonly #revisit: RevisitPolicy<unknown>;
  readonly #options: CrawlOptions;
  readonly #clock: CrawlClock;
  readonly #at: number;
  readonly #states: unknown[];
  readonly #urls: Map<string, KnownUrl>;
  readonly #lanes: Record<Priority, OriginLane<Entry>> = {
    listing: new OriginLane(),
    page: new OriginLane(),
    link: new OriginLane(),
    backfill: new OriginLane(),
  };
  readonly #credit: Record<keyof typeof weights, number> = {
    page: 0,
    link: 0,
    backfill: 0,
  };
  // Every URL pending or downloaded in this run, which a second finding does
  // not bring in again; a skipped page leaves so a later finding can still
  // bring it in. Across runs, only due decides, as Nutch's generator selects
  // each due entry of the crawl database in every cycle.
  readonly #known = new Set<string>();
  // URLs this run handed back as pages: each is handed back once in a run.
  readonly #handed = new Set<string>();
  // URLs this crawl downloads again for a role they add: no reader admits them a second time.
  readonly #again = new Set<string>();
  // Origins of the starting URLs.
  readonly #starting: readonly string[];
  // The starting URLs' entries, which an abandoned run schedules as failed.
  readonly #starts: readonly Entry[];
  // The crawl continues an unfinished crawl of a memento.
  readonly #resumed: boolean;
  // The scope of this crawl, which its snapshots record.
  readonly #scope: string;
  // Pending entries of a blocked origin, or of an origin that spent its
  // expansion budget, out of the lanes until a later crawl resumes them.
  readonly #held = new Map<string, Entry>();
  // Each starting URL that answered with a page, with the origin that answered.
  readonly #pages: Map<string, string>;
  // What the entry handed out last leaves pending until the next entry is requested.
  #turn: Turn = idle;
  #phase: Crawling | Finished | Abandoned = new Crawling();
  // Known URLs, offered once this crawl's findings run out, so a finding's fresh provenance comes first.
  readonly #revisits: Entry[];
  // Each pending URL's place in the order found; the next URL found takes #order.
  readonly #orders = new Map<string, number>();
  #order: number;
  // URLs whose record changed since the last snapshot.
  readonly #dirty = new Set<string>();

  constructor(
    http: Got,
    origins: OriginRecords,
    readers: readonly Reader<unknown, unknown>[],
    revisit: RevisitPolicy<unknown>,
    options: CrawlOptions,
    clock: CrawlClock,
    {
      at,
      states,
      pending,
      entries,
      starting,
      starts,
      resumed,
      scope,
      rescoped,
      known,
      pages,
      revisits,
    }: {
      readonly at: number;
      readonly states: unknown[];
      readonly pending: readonly PendingUrl[];
      readonly entries: readonly Entry[];
      readonly starting: readonly string[];
      readonly starts: readonly Entry[];
      readonly resumed: boolean;
      readonly scope: string;
      readonly rescoped: boolean;
      readonly known: Map<string, KnownUrl>;
      readonly pages: Map<string, string>;
      readonly revisits: Entry[];
    },
  ) {
    this.#http = http;
    this.#origins = origins;
    this.#readers = readers;
    this.#revisit = revisit;
    this.#options = options;
    this.#clock = clock;
    this.#at = at;
    this.#states = states;
    this.#urls = known;
    this.#revisits = revisits;
    this.#starting = starting;
    this.#starts = starts;
    this.#resumed = resumed;
    this.#scope = scope;
    this.#pages = pages;
    // Under another scope, every listing is due at once: its record says so,
    // so a run that stops before it reads them all leaves the rest due. The
    // URLs stay known, and the pages keep their own due times.
    if (rescoped)
      for (const [url, record] of known)
        if (this.#listing(record.entry)) {
          known.set(url, { ...record, due: at });
          this.#dirty.add(url);
        }
    // Pending entries were admitted when found, in this run or the last, and
    // keep their places; the counter goes on after the last.
    this.#order = pending.reduce(
      (next, { order }) => Math.max(next, order + 1),
      0,
    );
    for (const { entry, order } of pending) this.#add(entry, order);
    for (const entry of entries) this.#add(entry);
  }

  get complete() {
    return this.#phase instanceof Finished;
  }

  snapshot(): CrawlSnapshot {
    const put = new Map<string, CrawlUrl>();
    const remove = new Set<string>();
    for (const url of this.#dirty) {
      const known = this.#urls.get(url) ?? null;
      // The entry handed out last is pending until the next is requested,
      // unless a finding of it waits in the frontier again.
      const entry =
        this.#pending(url) ??
        (this.#turn.current?.url === url ? this.#turn.current : undefined);
      const order = this.#orders.get(url);
      const pending =
        entry === undefined || order === undefined ? null : { entry, order };
      if (pending !== null) put.set(url, structuredClone({ known, pending }));
      else if (known !== null)
        put.set(url, structuredClone({ known, pending: null }));
      else remove.add(url);
    }
    this.#dirty.clear();
    return {
      memento: structuredClone({
        crawl: this.complete
          ? null
          : { states: this.#states, origins: [...this.#starting] },
        pages: Object.fromEntries(this.#pages),
        scope: this.#scope,
      }),
      urls: { put, remove },
    };
  }

  fail(url: string): void {
    const visit =
      this.#turn.visit?.after.entry.url === url ? this.#turn.visit : undefined;
    const before = visit ? visit.before : this.#urls.get(url);
    const entry = visit?.after.entry ?? before?.entry;
    if (entry === undefined)
      throw new TypeError(`The crawl did not hand back ${url}`);
    const after = this.#failed(entry, 'failed', null, before);
    if (visit) this.#turn = { ...this.#turn, visit: { before, after } };
    else {
      this.#urls.set(url, after);
      this.#dirty.add(url);
    }
  }

  abandon(): void {
    let due: number | null = null;
    for (const entry of this.#starts) {
      const schedule = this.#schedule(
        entry,
        'failed',
        null,
        this.#urls.get(entry.url),
      );
      if (schedule.due !== null && (due === null || schedule.due < due))
        due = schedule.due;
    }
    this.#phase = new Abandoned(due);
  }

  nextDue(): number | null {
    if (this.#phase instanceof Abandoned) return this.#phase.due;
    // A crawl held back by blocks continues when the first one closes; one
    // held back by a spent expansion budget, or by a block that closed, is
    // due again at once.
    if (this.#phase instanceof Crawling && this.#held.size > 0)
      return Math.min(
        ...[...this.#held.values()].map(
          ({ url }) => this.#origins.until(new URL(url).origin) ?? this.#at,
        ),
      );
    const known = [...this.#urls.values()];
    if (this.#turn.visit) known.push(this.#turn.visit.after);
    let next: number | null = null;
    for (const { due } of known)
      if (due !== null && (next === null || due < next)) next = due;
    return next;
  }

  failures(): readonly string[] {
    // The last visit, until the next entry is requested, is newer than the
    // URL's record.
    const known = new Map(this.#urls);
    if (this.#turn.visit)
      known.set(this.#turn.visit.after.entry.url, this.#turn.visit.after);
    return [...known.values()]
      .filter(
        ({ entry, last }) =>
          last.kind === 'failed' && !last.goneVisit && this.#handedBack(entry),
      )
      .map(({ entry }) => entry.url)
      .toSorted();
  }

  // Each entry as the crawl hands it out, with what the crawl publishes
  // around it: its start and end, and the consumer's time with each entry.
  async *[Symbol.asyncIterator](): AsyncGenerator<
    CrawledPage | CrawlFailure | CrawlProgress | CrawlDeferral | CrawlGone
  > {
    crawlChannels.start.publish(
      new CrawlStarted(
        this,
        this.#starts.map(({ url }) => url),
        this.#resumed,
      ),
    );
    try {
      // The generator owns the handle: however the crawl ends, also when its
      // consumer leaves it early, the clock holds nothing of it.
      await using _attached = await this.#origins.activity.attach(this.#clock);
      for await (const entry of this.#visits()) {
        const handed = this.#clock.performance.now();
        yield entry;
        const duration = this.#clock.performance.now() - handed;
        if ('response' in entry)
          crawlChannels.handOff.publish(
            new CrawlHandedOff(this, entry.url, 'page', duration),
          );
        else if ('error' in entry)
          crawlChannels.handOff.publish(
            new CrawlHandedOff(this, entry.url, 'failure', duration),
          );
        else if ('progress' in entry)
          crawlChannels.handOff.publish(
            new CrawlHandedOff(this, entry.progress, 'progress', duration),
          );
        else if ('gone' in entry)
          crawlChannels.handOff.publish(
            new CrawlHandedOff(this, entry.gone.url, 'gone', duration),
          );
        else
          crawlChannels.handOff.publish(
            new CrawlHandedOff(this, entry.deferred.url, 'deferral', duration),
          );
      }
    } finally {
      crawlChannels.end.publish(
        new CrawlEnded(this, this.#phase instanceof Finished, this.nextDue()),
      );
    }
  }

  async *#visits(): AsyncGenerator<
    CrawledPage | CrawlFailure | CrawlProgress | CrawlDeferral | CrawlGone
  > {
    const { signal } = this.#options;
    signal.throwIfAborted();
    for (;;) {
      this.#commit();
      const next = await this.#next();
      if (!next) break;
      if ('failure' in next) {
        yield next.failure;
        continue;
      }
      const { entry, included, wanted, robots } = next;
      const before = this.#urls.get(entry.url);
      const page = this.#handedBack(entry);
      const { origin } = new URL(entry.url);
      let response: Response;
      if (robots !== undefined) {
        // robots.txt redirected more than five times: it allows everything
        // and gives the readers nothing.
        if (robots.answer === null) {
          this.#visit(before, this.#failed(entry, 'failed', null, before));
          yield { progress: entry.url, routes: [] };
          continue;
        }
        response = robots.answer;
        this.#requested(entry, 'origin record', 0, answered(response));
      } else {
        const paced = this.#clock.performance.now();
        await this.#origins.pace(origin, signal);
        const waited = this.#clock.performance.now() - paced;
        try {
          response = await this.#origins.activity.run(() =>
            this.#http(entry.url, {
              signal,
              responseType: 'buffer',
              throwHttpErrors: false,
              // A redirect is a request of its own, which passes the record of
              // its own origin, as Heritrix and StormCrawler make the Location
              // an outlink rather than follow it.
              followRedirect: false,
              retry: this.#origins.retry,
              // Lets the caller's Got hooks tell pages it reads from documents readers read.
              context:
                entry.redirect === null
                  ? { page }
                  : { ...entry.redirect.context, page },
            }),
          );
        } catch (cause) {
          signal.throwIfAborted();
          this.#requested(entry, 'network', waited, { error: cause });
          const errorResponse =
            cause instanceof RequestError ? cause.response : undefined;
          const visit = this.#failed(entry, 'failed', null, before);
          this.#visit(before, visit);
          if (this.#gone(entry, visit)) yield this.#goneEntry(entry, []);
          else
            yield this.#tolerates(entry, errorResponse?.statusCode)
              ? { progress: entry.url, routes: [] }
              : this.#failure(
                  entry,
                  page,
                  errorResponse?.url ?? entry.url,
                  cause,
                  requestErrorReason(cause),
                );
          continue;
        }
        this.#requested(entry, 'network', waited, answered(response));
      }
      signal.throwIfAborted();
      const headers = new Headers();
      for (const [name, value] of Object.entries(response.headers))
        if (value !== undefined)
          headers.set(name, Array.isArray(value) ? value.join(', ') : value);
      const { statusCode } = response;
      const tolerated = this.#tolerates(entry, statusCode);
      // The origin's record counted the robots.txt answer that it downloaded.
      const until =
        robots === undefined
          ? this.#origins.answered(
              entry.url,
              statusCode,
              headers.get('retry-after'),
              tolerated,
            )
          : null;
      if (until !== null) {
        // A block is the host's, not the page's: the URL goes back to the
        // frontier, and the revisit policy does not schedule it.
        this.#held.set(entry.url, entry);
        this.#turn = { ...this.#turn, current: null };
        yield this.#failure(
          entry,
          page,
          entry.url,
          new Error(
            `${origin} answered ${statusCode}, so the crawl requests nothing there until ${new Date(until).toISOString()}`,
            { cause: new HTTPError(response) },
          ),
          { kind: 'http-status', status: statusCode },
        );
        continue;
      }
      const location = redirectTarget(statusCode, headers, entry.url);
      if (location !== null) {
        yield this.#redirect(
          entry,
          response,
          headers,
          location,
          wanted,
          before,
        );
        continue;
      }
      const known = digestOf(before);
      if (statusCode === 304) {
        // Not modified: a visit that succeeded and has no body for the
        // readers, as Nutch's STATUS_FETCH_NOTMODIFIED. The page is unchanged
        // as far as the crawl knows, so it is deferred.
        this.#visited(
          entry,
          'unmodified',
          headers,
          { kind: 'fetched', digest: known },
          before,
        );
        yield this.#hands(entry)
          ? {
              deferred: this.#location(entry),
            }
          : {
              progress: entry.url,
              routes: [
                {
                  listingUrl: entry.url,
                  readers: this.#readers.map(() => null),
                  redirect: null,
                },
              ],
            };
        continue;
      }
      const failed = statusCode < 200 || statusCode > 299;
      let change: Change = 'unknown';
      let gone = false;
      if (failed) {
        const visit = this.#failed(
          entry,
          [404, 410].includes(statusCode) ? 'gone' : 'failed',
          headers,
          before,
        );
        this.#visit(before, visit);
        gone = this.#gone(entry, visit);
      } else {
        const digest = hash('sha256', response.rawBody);
        if (known !== null)
          change = known === digest ? 'unmodified' : 'modified';
        this.#visited(
          entry,
          change,
          headers,
          { kind: 'fetched', digest },
          before,
        );
      }
      if (failed && !tolerated) {
        yield gone
          ? this.#goneEntry(entry, [])
          : this.#failure(entry, page, response.url, new HTTPError(response), {
              kind: 'http-status',
              status: statusCode,
            });
        continue;
      }
      const type =
        headers.get('content-type')?.split(';')[0]?.trim().toLowerCase() ??
        null;
      // A reader can bring this URL's next visit forward, whatever the policy,
      // as for a feed that would roll items off before the visit.
      const revisitWithin = (within: number) => {
        if (this.#turn.visit === null) return;
        const { before, after } = this.#turn.visit;
        const limit = this.#at + within;
        if (after.due === null || limit < after.due)
          this.#turn = {
            ...this.#turn,
            visit: { before, after: { ...after, due: limit } },
          };
      };
      // A starting URL is read as a list too, as the readers of lists do.
      const list = (entry.list || entry.start !== null) && isHtml(type);
      if (
        entry.start !== null &&
        !failed &&
        (isHtml(type) || type === 'text/markdown')
      )
        this.#pages.set(entry.start, origin);
      // Each URL in scope that the response names, found or not, at every
      // place that each reader finds it, as Heritrix records every outlink of
      // a URI and Nutch keeps an inlink for each anchor (ADR 0022 of elt).
      const named: (readonly Route[] | null)[] = [];
      // Readers are independent: one that cannot read the response is reported
      // for it, and the others still read it. The page itself did not fail.
      for (const [index, reader] of this.#readers.entries()) {
        try {
          const findings = await this.#origins.activity.run(() =>
            reader.read(
              {
                response,
                headers,
                type,
                request: this.#request(entry),
                note: entry.notes[index],
                wanted: wanted[index] === true,
                at: this.#at,
                revisitWithin,
              },
              this.#states[index],
            ),
          );
          if (findings === null) {
            named.push(null);
            continue;
          }
          const routes: Route[] = [];
          for (const finding of findings) {
            if (!this.#keeps(finding, entry)) continue;
            const next = this.#entry(finding, entry, index, list);
            if (finding.naming !== null && this.#scopes(next))
              routes.push({ url: next.url, ...finding.naming });
            this.#enqueue(next);
          }
          named.push(routes);
        } catch (cause) {
          signal.throwIfAborted();
          named.push(null);
          yield this.#failure(entry, false, entry.url, cause, {
            kind: 'parse-failed',
            status: statusCode,
          });
        }
      }
      signal.throwIfAborted();
      const routes: ListingRoutes[] = [
        {
          listingUrl: entry.url,
          readers: named,
          redirect: null,
        },
      ];
      // A URL downloaded again for a role it adds is a page already handed back.
      if (included && !failed && !this.#handed.has(entry.url)) {
        this.#turn = { ...this.#turn, hand: entry.url };
        yield {
          ...this.#location(entry),
          response,
          change,
          routes,
        };
      } else if (gone) yield this.#goneEntry(entry, routes);
      else yield { progress: entry.url, routes };
    }
    // Entries of a blocked or spent origin remain: the crawl is unfinished.
    if (this.#held.size > 0) return;
    for (const [url, { entry, last }] of this.#urls)
      if (
        last.kind === 'fetched' &&
        !this.#known.has(url) &&
        this.#hands(entry)
      )
        yield {
          deferred: this.#location(entry),
        };
    this.#phase = new Finished();
  }

  // A redirect is a visit of the requested URL, whose body is the URL it
  // redirects to, and the Location is a request of its own that continues
  // the entry: it has the entry's roles, provenance and admissions, as
  // StormCrawler transfers a URL's metadata to its redirect target, and it
  // passes the robots.txt, the block and the delay of its own origin.
  #redirect(
    entry: Entry,
    response: Response,
    headers: Headers,
    location: string,
    wanted: readonly boolean[],
    before: KnownUrl | undefined,
  ): CrawlFailure | CrawlProgress {
    const hops = entry.redirect === null ? 1 : entry.redirect.hops + 1;
    if (hops > maxRedirects) {
      this.#visit(before, this.#failed(entry, 'failed', headers, before));
      return this.#failure(
        entry,
        this.#handedBack(entry),
        entry.url,
        new Error(`More than ${maxRedirects} redirects`, {
          cause: new HTTPError(response),
        }),
        { kind: 'too-many-redirects', status: response.statusCode },
      );
    }
    // A redirect is its own outcome, as Nutch's STATUS_FETCH_REDIR_TEMP and
    // _PERM and StormCrawler's REDIRECTION: its target is what it says, so a
    // target that stays is unmodified and one that moves is modified.
    const permanent = [301, 308].includes(response.statusCode);
    this.#visited(
      entry,
      {
        redirect: location,
        permanent,
        change:
          before?.last.kind !== 'redirect'
            ? 'unknown'
            : before.last.target === location
              ? 'unmodified'
              : 'modified',
      },
      headers,
      { kind: 'redirect', target: location, permanent },
      before,
    );
    this.#enqueue({
      ...entry,
      url: location,
      redirect: {
        hops,
        wanted: [...wanted],
        included: this.#hands(entry),
        context: contextSchema.parse(
          Object.fromEntries(
            Object.entries(response.request.options.context).filter(
              ([key]) => key !== 'page',
            ),
          ),
        ),
      },
    });
    return {
      progress: entry.url,
      routes: [
        {
          listingUrl: entry.url,
          readers: this.#readers.map(() => []),
          redirect: location,
        },
      ],
    };
  }

  // A visit that succeeded.
  #visited(
    entry: Entry,
    outcome: Outcome,
    headers: Headers | null,
    last: Last,
    before: KnownUrl | undefined,
  ) {
    this.#visit(before, {
      entry,
      last,
      ...this.#schedule(entry, outcome, headers, before),
    });
  }

  #visit(before: KnownUrl | undefined, after: KnownUrl) {
    this.#turn = { ...this.#turn, visit: { before, after } };
  }

  // A visit that failed or found the URL gone. The third failed visit since
  // the last one that succeeded, and each later one, is gone, as Nutch's
  // CrawlDbReducer makes STATUS_FETCH_RETRY gone at db.fetch.retry.max.
  #failed(
    entry: Entry,
    kind: 'failed' | 'gone',
    headers: Headers | null,
    before: KnownUrl | undefined,
  ): KnownUrl {
    const since =
      before?.last.kind === 'failed' ? before.last : { failures: 0, gone: 0 };
    const failures = since.failures + (kind === 'failed' ? 1 : 0);
    const isGone = kind === 'gone' || failures >= maxFailures;
    const gone = isGone ? since.gone + 1 : since.gone;
    return {
      entry,
      last: {
        kind: 'failed',
        digest: digestOf(before),
        failures,
        gone,
        goneVisit: isGone,
      },
      ...this.#schedule(entry, isGone ? { gone } : 'failed', headers, before),
    };
  }

  #schedule(
    entry: Entry,
    outcome: Outcome,
    headers: Headers | null,
    before: KnownUrl | undefined,
  ): Schedule<unknown> {
    return this.#revisit.schedule(
      {
        request: this.#request(entry),
        outcome,
        headers,
        at: this.#at,
      },
      before?.history ?? null,
    );
  }

  // Whether the failed visit of a page that the crawl hands back was gone. Such a
  // visit is never a failure.
  #gone(entry: Entry, visit: KnownUrl) {
    return (
      visit.last.kind === 'failed' &&
      visit.last.goneVisit &&
      this.#handedBack(entry)
    );
  }

  // A gone page as the crawl hands it out: as gone, once in a run, as a page
  // is. A page that the run handed out before, and that a role it adds asks
  // for again, gives only progress.
  #goneEntry(
    entry: Entry,
    routes: readonly ListingRoutes[],
  ): CrawlGone | CrawlProgress {
    if (this.#handed.has(entry.url)) return { progress: entry.url, routes };
    this.#turn = { ...this.#turn, hand: entry.url };
    return { gone: this.#location(entry), routes };
  }

  #commit() {
    const { hand, visit } = this.#turn;
    if (hand !== null) this.#handed.add(hand);
    // The visited entry also leaves the frontier once the next is requested.
    if (visit !== null) {
      this.#urls.set(visit.after.entry.url, visit.after);
      this.#dirty.add(visit.after.entry.url);
    }
    this.#turn = { ...this.#turn, hand: null, visit: null };
  }

  // A pending entry the crawl leaves out of this run.
  #drop(entry: Entry) {
    this.#known.delete(entry.url);
    this.#dirty.add(entry.url);
  }

  // The next entry worth a download. One nobody needs, or that robots.txt
  // disallows, is dropped without using its lane's turn, so turns are spent on
  // downloads: a lane full of skipped links cannot hand its share to backfill.
  async #next(): Promise<
    | {
        readonly entry: Entry;
        readonly included: boolean;
        readonly wanted: readonly boolean[];
        // The answer of the origin's robots.txt in this read, for its robots.txt document.
        readonly robots?: { readonly answer: Response | null };
      }
    | { readonly failure: CrawlFailure }
    | undefined
  > {
    const { signal } = this.#options;
    for (;;) {
      for (let lane = this.#lane(); lane; lane = this.#lane())
        for (
          let entry = lane.take(this.#ready);
          entry;
          entry = lane.take(this.#ready)
        ) {
          if (this.#knownByAnother(entry)) {
            this.#drop(entry);
            continue;
          }
          const { origin } = new URL(entry.url);
          const included = this.#hands(entry);
          const needed = entry.start !== null || entry.document || included;
          // A URL that nobody needs and that no reader would admit, such as a
          // list's link to a website that include does not select, is dropped
          // before its origin is asked anything: it costs that website no
          // request and fails nothing, as Scrapy drops an off-site request
          // before its robots.txt check.
          if (!needed && !this.#wouldAdmit(entry)) {
            this.#drop(entry);
            continue;
          }
          if (this.#origins.until(origin) !== null) {
            this.#held.set(entry.url, entry);
            continue;
          }
          // The documents that a one-step expansion reads on an origin that
          // no starting URL names, such as its robots.txt sitemaps, spend the
          // origin's budget for each read; the rest wait in the frontier for
          // the next run, as Nutch's generate.max.count leaves a host's
          // surplus URLs in the crawl database for the next cycle.
          const budgeted =
            entry.document && entry.within && !this.#starting.includes(origin);
          if (budgeted && !this.#origins.expands(origin)) {
            this.#held.set(entry.url, entry);
            continue;
          }
          let robots: { readonly answer: Response | null } | undefined;
          if (entry.url !== `${origin}/robots.txt`) {
            const rules = await this.#origins.rules(origin, signal);
            if (!(rules instanceof RobotsRules))
              return this.#unreachable(entry, origin, rules);
            // A disallowed URL is no failure: the crawl leaves it out, and the
            // revisit policy does not schedule it.
            if (!rules.allows(entry.url)) {
              this.#dirty.add(entry.url);
              crawlChannels.disallow.publish(
                new CrawlDisallowed(
                  this,
                  entry.url,
                  entry.listingUrl,
                  entry.page,
                ),
              );
              continue;
            }
          } else {
            // The origin's record downloads robots.txt, once in a read, for its
            // rules; the crawl's robots.txt document reads that answer.
            const answer = await this.#origins.robotsTxt(origin, signal);
            if (answer !== null && 'until' in answer)
              return this.#unreachable(entry, origin, answer);
            robots = { answer };
          }
          // A reader's budget counts admissions, and a second download of a
          // URL is none; a redirect carries the admissions of its request.
          const wanted = this.#again.delete(entry.url)
            ? this.#readers.map(() => false)
            : entry.redirect === null
              ? this.#readers.map((reader, index) =>
                  reader.wants(this.#request(entry), this.#states[index]),
                )
              : entry.redirect.wanted;
          if (needed || wanted.includes(true)) {
            if (budgeted) this.#origins.spend(origin);
            this.#turn = { ...this.#turn, current: entry };
            return robots === undefined
              ? { entry, included, wanted }
              : { entry, included, wanted, robots };
          }
          this.#drop(entry);
        }
      if (this.#revisits.length === 0) break;
      // Nutch's generate step: a known URL that is due returns even when nothing lists it in this crawl.
      for (const entry of this.#revisits.splice(0)) this.#enqueue(entry);
    }
    this.#turn = { ...this.#turn, current: null };
    return undefined;
  }

  // Whether the entry is a second address of a page that the crawl knows by
  // its own URL (ADR 0014). A URL that a redirect led to is not the address
  // that a link named, and a URL that the crawl visited stays: a known URL is
  // never removed. A page that include does not select does not stand in for
  // an address that include selects, or the host would get neither.
  #knownByAnother(entry: Entry) {
    if (
      entry.secondAddressOf === undefined ||
      entry.redirect !== null ||
      this.#urls.has(entry.url)
    )
      return false;
    return entry.secondAddressOf.some((url) => {
      const page = this.#pending(url) ?? this.#urls.get(url)?.entry;
      return page !== undefined && (this.#hands(page) || !this.#hands(entry));
    });
  }

  #requested(
    entry: Entry,
    served: 'network' | 'origin record',
    waited: number,
    outcome: Answered | Errored,
  ) {
    crawlChannels.request.publish(
      new CrawlRequested({
        crawl: this,
        url: entry.url,
        lane: entry.priority,
        page: entry.page,
        document: entry.document,
        list: entry.list,
        listingUrl: entry.listingUrl,
        hops: entry.hops,
        served,
        waited,
        outcome,
        pending: {
          listing: this.#lanes.listing.size,
          page: this.#lanes.page.size,
          link: this.#lanes.link.size,
          backfill: this.#lanes.backfill.size,
        },
        held: this.#held.size,
      }),
    );
  }

  // An entry whose origin could not give its robots.txt waits in the frontier
  // until the origin's breaker closes; the crawl fails it once.
  #unreachable(entry: Entry, origin: string, rules: Unreachable) {
    this.#held.set(entry.url, entry);
    this.#turn = { ...this.#turn, current: null };
    return {
      failure: this.#failure(
        entry,
        this.#handedBack(entry),
        `${origin}/robots.txt`,
        new Error(
          `${origin} could not give its robots.txt (${Error.isError(rules.cause) ? rules.cause.message : String(rules.cause)}), so the crawl requests nothing there until ${new Date(rules.until).toISOString()}`,
          { cause: rules.cause },
        ),
        requestErrorReason(rules.cause),
      ),
    };
  }

  // Listings go strictly first: they are bounded, and their provenance must
  // reach pages before the pages download. The other lanes share by weight:
  // each waiting lane gains its weight, the richest goes and pays the total.
  #lane() {
    if (this.#lanes.listing.size > 0) return this.#lanes.listing;
    let total = 0;
    let chosen: keyof typeof weights | undefined;
    for (const lane of ['page', 'link', 'backfill'] as const) {
      if (this.#lanes[lane].size === 0) {
        this.#credit[lane] = 0;
        continue;
      }
      this.#credit[lane] += weights[lane];
      total += weights[lane];
      if (chosen === undefined || this.#credit[lane] > this.#credit[chosen])
        chosen = lane;
    }
    if (chosen === undefined) return undefined;
    this.#credit[chosen] -= total;
    return this.#lanes[chosen];
  }

  // Whether the origin's delay and slowdown have passed, so a request to it waits for nothing.
  readonly #ready = (origin: string) => this.#origins.ready(origin);

  // Whether a reader would admit the entry, asked on copies of the readers'
  // states, which are plain data, so the question spends no budget: a reader
  // admits for real only after the rules of the origin allow the URL. A
  // redirect carries the admissions of the request that it continues.
  #wouldAdmit(entry: Entry) {
    if (entry.redirect !== null) return entry.redirect.wanted.includes(true);
    return this.#readers.some((reader, index) =>
      reader.wants(this.#request(entry), structuredClone(this.#states[index])),
    );
  }

  // A URL that readers read for the URLs it names: a document, such as a
  // sitemap or a starting URL, a list, a page that a one-step expansion reads,
  // or a page that a reader admits, such as LinkReader's pages of a starting
  // origin.
  #listing(entry: Entry) {
    return (
      entry.document ||
      entry.list ||
      entry.expand !== null ||
      this.#wouldAdmit(entry)
    );
  }

  #includes(url: string) {
    return (
      this.#options.include === undefined ||
      this.#options.include.some((pattern) => pattern.test(url))
    );
  }

  // A page that the crawl hands back: include selects it, and no reader
  // reads it as a document.
  #handedBack(entry: Entry) {
    return this.#hands(entry) && !entry.document;
  }

  // Whether the crawl hands the entry back as a page: a page that include
  // selects, or the redirect target of one, as Heritrix's
  // TransclusionDecideRule admits a redirect hop that leaves the scope.
  #hands(entry: Entry) {
    return (
      entry.page &&
      (this.#includes(entry.url) || entry.redirect?.included === true)
    );
  }

  // The crawl's scope, as the URL filter of a crawler (Introduction to
  // Information Retrieval, figure 20.1) and Heritrix's scope: what a one-step
  // expansion finds is kept only when it matches the expand patterns, except
  // the documents, such as robots.txt and its sitemaps, whose own findings
  // are kept by the same rule.
  #keeps(finding: Finding<unknown>, parent: Entry) {
    if (parent.expand !== 'step' && !parent.within) return true;
    return (
      (!finding.page && !finding.list) ||
      (this.#options.expand?.some((pattern) => pattern.test(finding.url)) ??
        false)
    );
  }

  // The entry as readers and the revisit policy see it: whether it is a
  // starting URL, or on the origin of a starting page.
  #request(entry: Entry): CrawlRequest {
    const { origin } = new URL(entry.url);
    return {
      ...entry,
      start: entry.start !== null,
      startingOrigin:
        entry.start !== null ||
        this.#pages.values().some((page) => page === origin),
    };
  }

  // Whether a URL that a response names is one the crawl keeps, as it decides
  // before a download: a document, a page that include selects, a URL that a
  // crawl already downloaded, or a page that a reader would admit now. A
  // list's link to a website that include does not select, such as a list's
  // license on GitHub, is out of scope.
  #scopes(next: Entry) {
    return (
      next.document ||
      (next.page && this.#includes(next.url)) ||
      this.#urls.has(next.url) ||
      this.#turn.visit?.after.entry.url === next.url ||
      this.#wouldAdmit(next)
    );
  }

  #tolerates(entry: Entry, status: number | undefined) {
    return (
      entry.tolerate === 'any' ||
      (status !== undefined && entry.tolerate.includes(status))
    );
  }

  // Where a known URL is, as each entry that names a page hands it out.
  #location(entry: Entry): PageLocation {
    return {
      url: entry.url,
      listingUrl: entry.listingUrl,
      lastModified: entry.lastModified,
      published: entry.published,
      localizedVersions: entry.localizedVersions,
    };
  }

  #failure(
    entry: Entry,
    page: boolean,
    url: string,
    cause: unknown,
    reason: CrawlErrorReason,
  ): CrawlFailure {
    return {
      ...this.#location(entry),
      error: new CrawlError(url, cause, page, reason),
    };
  }

  #entry(
    finding: Finding<unknown>,
    parent: Entry,
    index: number,
    list: boolean,
  ): Entry {
    const notes: unknown[] = this.#readers.map(() => null);
    notes[index] = finding.note;
    const url = webUrl(finding.url, parent.url);
    const expansion = parent.expand === 'step' || parent.within;
    return {
      url,
      listingUrl: parent.url,
      lastModified: finding.lastModified,
      published: finding.published,
      localizedVersions: finding.localizedVersions,
      hops: parent.hops + (finding.linked ? 1 : 0),
      start: null,
      page: finding.page,
      document: !finding.page,
      list: finding.list,
      // A page that a list hands back on another website is expanded one
      // step; a sitemap's or a feed's item is not, and what an expansion
      // finds is not expanded again.
      expand:
        this.#options.expand !== undefined &&
        list &&
        !expansion &&
        finding.page &&
        !finding.linked &&
        !this.#starting.includes(new URL(url).origin)
          ? 'step'
          : null,
      within: expansion,
      priority: finding.priority,
      linked: finding.linked,
      ...(finding.secondAddressOf && {
        secondAddressOf: finding.secondAddressOf,
      }),
      tolerate: finding.tolerate,
      notes,
      redirect: null,
    };
  }

  // A known URL that is not due stays out of this run, whatever finds it.
  // Reader admission comes after, so a URL left out spends no reader budget.
  #enqueue(next: Entry) {
    if (this.#pending(next.url) === undefined) {
      if (this.#known.has(next.url)) {
        // This run downloaded the URL: it goes again only for a role that
        // download did not have, with every role, so Got's cache revalidates it.
        const visited = (
          this.#turn.visit?.after.entry.url === next.url
            ? this.#turn.visit.after
            : this.#urls.get(next.url)
        )?.entry;
        if (visited === undefined) return;
        // A page role matters only for a page the crawl hands back, and every
        // reader already reads a starting URL as it reads a list.
        const addsRole =
          (this.#hands(next) && !visited.page) ||
          (next.list && !visited.list && visited.start === null) ||
          (next.expand === 'step' && visited.expand === null);
        if (!addsRole) return;
        const again = { ...visited, priority: next.priority };
        merge(again, next);
        next = again;
        this.#again.add(next.url);
      } else {
        const known = this.#urls.get(next.url);
        if (
          known !== undefined &&
          !this.#revisit.due(
            this.#request(next),
            { ...known, lastModified: known.entry.lastModified },
            this.#at,
          )
        )
          return;
      }
    }
    this.#add(next);
  }

  // A resumed entry keeps its order; a new one takes the next.
  #add(next: Entry, order?: number) {
    const held = this.#held.get(next.url);
    if (held) {
      merge(held, next);
      this.#dirty.add(next.url);
      return;
    }
    const pending = this.#pending(next.url);
    if (!pending) {
      this.#known.add(next.url);
      this.#lanes[next.priority].set(next);
      this.#orders.set(next.url, order ?? this.#order++);
      if (order === undefined) this.#dirty.add(next.url);
      return;
    }
    const { priority } = pending;
    merge(pending, next);
    this.#dirty.add(next.url);
    if (pending.priority !== priority) {
      // It goes behind its origin's URLs in the other lane.
      this.#lanes[priority].delete(pending.url);
      this.#lanes[pending.priority].set(pending);
      this.#orders.set(pending.url, this.#order++);
    }
  }

  #pending(url: string) {
    return (
      this.#held.get(url) ??
      priorities
        .map((priority) => this.#lanes[priority].get(url))
        .find((entry) => entry !== undefined)
    );
  }
}

// The failed visits in a row that make a URL gone, as Nutch's db.fetch.retry.max.
const maxFailures = 3;

// The body digest that a known URL keeps: none after a redirect.
function digestOf(known: KnownUrl | undefined) {
  return known === undefined || known.last.kind === 'redirect'
    ? null
    : known.last.digest;
}

// The redirects that one request follows, as Got's maxRedirects; a longer chain fails, as Got's MaxRedirectsError does.
const maxRedirects = 10;

// The Got context of a request that a redirect carries to its next request, as plain data, so the memento keeps it.
const contextSchema = z.record(z.string(), z.json());

// The URL that a response redirects to: a redirect status that Got follows,
// 304 aside, with an HTTP(S) Location; null for any other response.
function redirectTarget(status: number, headers: Headers, url: string) {
  const location = headers.get('location');
  return location !== null && [300, 301, 302, 303, 307, 308].includes(status)
    ? httpUrl(location, url)
    : null;
}

// Folds a finding into an entry for the same URL: roles only grow.
function merge(pending: Entry, next: Entry) {
  // A starting URL has no provenance of its own: its first page finding gives it one.
  if (
    (pending.linked && !next.linked) ||
    (pending.start !== null && !pending.page && next.page)
  ) {
    pending.listingUrl = next.listingUrl;
    pending.lastModified = next.lastModified;
    pending.published = next.published;
    pending.localizedVersions = next.localizedVersions;
    pending.linked = next.linked;
  }
  // A URL that is also a page counts the hops of its page findings; a document's do not lower them.
  if (next.page === pending.page)
    pending.hops = Math.min(pending.hops, next.hops);
  else if (next.page) {
    pending.hops = next.hops;
    pending.page = true;
  }
  pending.start ??= next.start;
  pending.document ||= next.document;
  pending.list ||= next.list;
  if (pending.expand !== 'origin' && next.expand !== null)
    pending.expand = next.expand;
  // A finding outside every expansion keeps all that the URL finds.
  pending.within &&= next.within;
  // The most urgent finding decides when the URL downloads.
  if (priorities.indexOf(next.priority) < priorities.indexOf(pending.priority))
    pending.priority = next.priority;
  if (next.secondAddressOf === undefined) delete pending.secondAddressOf;
  const { tolerate } = next;
  if (pending.tolerate === 'any') pending.tolerate = tolerate;
  else if (tolerate !== 'any')
    pending.tolerate = pending.tolerate.filter((status) =>
      tolerate.includes(status),
    );
  pending.notes = pending.notes.map((note, index) => note ?? next.notes[index]);
  // A URL that redirects lead to continues each of their requests.
  const { redirect } = next;
  if (redirect !== null)
    pending.redirect =
      pending.redirect === null
        ? redirect
        : {
            hops: Math.min(pending.redirect.hops, redirect.hops),
            wanted: pending.redirect.wanted.map(
              (wanted, index) => wanted || redirect.wanted[index] === true,
            ),
            included: pending.redirect.included || redirect.included,
            context: pending.redirect.context,
          };
}

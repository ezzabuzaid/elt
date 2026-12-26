import { hash } from 'node:crypto';

import type { Format, Json } from '@zukhruf/checkpoint';
import type { SnapshotGroup } from '@zukhruf/snapshot-differential';
import { z } from 'zod';

import {
  Catalog,
  type CopyConfiguration,
  type FailedGroup,
  type KeptGroup,
  type Partition,
  type PartitionStates,
  type PipelineClock,
  type ReadStates,
  type ResumedPartition,
  Source,
  type SourceMessage,
  type SourceReadOptions,
  Stream,
  type Upstream,
  diffGroupedSnapshot,
  lossless,
  resumeGroupedSnapshot,
  validateRecords,
  wellFormed,
} from '@eltjs/elt';

import { crawlRecords, crawlsStream } from './crawls-stream.ts';
import { DueTime } from './due-time.ts';
import { failureRecords, failuresStream } from './failures-stream.ts';
import { WebClient } from './http/web-http.ts';
import { InputList } from './input-list.ts';
import { ListedPages } from './listed-pages.ts';
import { PageExtracted, pageChannels } from './page-channels.ts';
import { routeRecords, routesState, routesStream } from './routes-stream.ts';
import { InputError, type WebInput, webInputs } from './web-input.ts';
import { WebRead } from './web-read.ts';
import { type CrawlEnd, type Outbox, WebScan, outbox } from './web-scan.ts';
import { WebStream } from './web-stream.ts';

export { InputError, type WebInput, webInput } from './web-input.ts';

const provenance = {
  inputUrl: {
    type: 'string',
    description: 'The chosen website, sitemap or feed; the partition key.',
  },
  pageUrl: {
    type: 'string',
    description:
      'Discovered page URL, preserving queries and trailing slashes.',
  },
  listingUrl: {
    type: 'string',
    description: 'The listing that first supplied the page URL.',
  },
  lastModified: {
    type: ['string', 'null'],
    description:
      'Raw modification hint of the listing, such as a sitemap lastmod or an Atom updated; not a change cursor or publication date.',
  },
  published: {
    type: ['string', 'null'],
    format: 'date-time',
    description:
      "When the listing says the page was published, such as an RSS pubDate or an Atom published; null when it gives no date that parses. Not the page's own date metadata.",
  },
  listedVersions: {
    type: 'array',
    items: {
      type: 'object',
      properties: {
        language: {
          type: 'string',
          description: 'The language code, such as en or de-de, in lower case.',
        },
        url: { type: 'string', description: 'The URL of the copy.' },
      },
      required: ['language', 'url'],
    },
    description:
      "The language copies that the listing declares for the page, such as a sitemap's xhtml:link hreflang elements; empty when it declares none. Not the page's own declaration.",
  },
} as const;

const saved = z.object({
  // The crawler's memento: its unfinished crawl and the starting pages. The
  // record of each URL it knows, failed pages too, or that waits in its
  // frontier, is an entry of the crawl space.
  crawl: z.unknown(),
});

// The map state of the checkpoint that keeps the crawl's URL records, one
// for each URL, in the input's partition.
const crawlState = 'crawl';

// The JSON of a URL record; the crawl checks each record as it reads it back.
const urlRecord: Format<Json> = {
  version: 1,
  encode: (value) => value,
  decode: (version, json) => {
    if (version !== 1)
      throw new TypeError(`A URL record of version ${version} is unknown`);
    return json;
  },
};

// The URL records that the crawl's last STATE committed.
async function savedUrls(states: PartitionStates): Promise<Map<string, Json>> {
  const urls = new Map<string, Json>();
  for await (const [url, record] of states
    .state(crawlState, urlRecord)
    .entries())
    urls.set(url, record);
  return urls;
}

// Writes what changed of the crawl's URL records into their map state, for
// the next STATE to commit. Each record is JSON as a STATE's state is. A
// copy of written in elt's snapshot.ts (docs/copied-checkpoint-adapters.md).
function writtenUrls(
  states: PartitionStates,
  changes: {
    readonly put: ReadonlyMap<string, unknown>;
    readonly remove: ReadonlySet<string>;
  },
): void {
  const state = states.state(crawlState, urlRecord);
  for (const [url, record] of changes.put) {
    if (!lossless(record))
      throw new TypeError(
        `Checkpoint state ${crawlState} value ${url} must be losslessly JSON serializable`,
      );
    wellFormed(record, `Checkpoint state ${crawlState} value ${url}`);
    state.set(url, record);
  }
  for (const url of changes.remove) state.delete(url);
}

// The map state of the checkpoint that keeps the outbox of the input's
// partition: each group of routes that the routes stream did not commit, by
// its number. A commit writes the groups found since the last one, and a read
// that opens deletes those the routes stream committed, so the bytes of a
// commit do not grow with the groups before it (#3518).
const outboxState = 'outbox';

// The JSON of a group of routes; checked as it is read back.
const outboxGroup: Format<Outbox[number]> = {
  version: 1,
  encode: (group) => group,
  decode: (version, json) => {
    if (version !== 1)
      throw new TypeError(`A group of routes of version ${version} is unknown`);
    return outbox.element.parse(json);
  },
};

// A page that the stream's extractor could not read: recorded and failed back to the crawler, while the other pages continue.
class PageFailure extends Error {
  readonly failure: Error;
  constructor(failure: Error) {
    super(failure.message, { cause: failure });
    this.failure = failure;
  }
}

function pageFailure(error: unknown): never {
  throw Error.isError(error) ? new PageFailure(error) : error;
}

// A web stream's routes stream is named from it, as Airbyte names a child
// stream from its parent, such as source-github's teams and team_members.
function routesName(stream: WebStream) {
  return `${stream.name}_routes`;
}

// A web stream's crawls stream, named from it as its routes stream is.
function crawlsName(stream: WebStream) {
  return `${stream.name}_crawls`;
}

// A web stream's failures stream, its dead-letter output, named as its routes stream is.
function failuresName(stream: WebStream) {
  return `${stream.name}_failures`;
}

// How often a watch checks whether a stream is due. A due stream is read at
// most one interval late.
const checkIntervalMs = 1000;

// A web stream with the host's function that gives its inputs now.
type Entry = {
  readonly stream: WebStream;
  readonly inputs: () => ReadonlySet<WebInput>;
};

export class WebSource extends Source<WebRead> {
  readonly identity = 'web-pages';
  protected readonly catalog: Catalog;
  // Each stream's web stream and the inputs that it crawls, by stream name.
  readonly #streams: ReadonlyMap<string, Entry>;
  // Each routes stream's web stream and its inputs, by the routes stream's name.
  readonly #routes: ReadonlyMap<string, Entry>;
  // Each crawls stream's web stream and its inputs, by the crawls stream's name.
  readonly #crawls: ReadonlyMap<string, Entry>;
  // Each failures stream's web stream and its inputs, by the failures stream's name.
  readonly #failures: ReadonlyMap<string, Entry>;
  // The HTTP of each read: a client of the host's, which every read shares
  // with the host's own requests, or where the source opens a client of its
  // own for each read. Where the HTTP cache lives is the host's decision,
  // like a destination's path; without a userAgent, requests omit
  // User-Agent and the crawler follows the default robots.txt group.
  readonly #http:
    | WebClient
    | { readonly cachePath: string; readonly userAgent: string | undefined };
  protected override readonly configErrors = [InputError];
  // A routes stream reads beside its web stream, so it loads the routes of
  // each checkpoint while the crawl goes on. Two web streams can crawl at
  // once: the origins' records space the requests to each origin.
  protected override readonly concurrency = 2;
  // Each input's earliest due URL by stream, as its last crawl left it, or
  // its starting URL's as a failed one after a read that failed; null when
  // nothing is ever due, or when the read stopped or failed before its crawl.
  readonly #due = new Map<string, Map<string, number | null>>();
  // The inputs of each web stream's last read, as the host's function gave
  // them when the read opened: the read crawls these, and its due times are
  // complete once each of them has one.
  readonly #read = new Map<string, ReadonlySet<WebInput>>();
  constructor(
    options: {
      // Each web stream with the inputs that it crawls, as an Airbyte
      // declarative source has many streams, each with its own requests:
      // the URLs of a list that does not change, which the source checks
      // here, or a function that gives the inputs, which the source calls as
      // each read opens and at each check of a watch, so a host adds or
      // removes an input while the source watches, as Nutch injects URLs into
      // its CrawlDb. A stream may have none yet, and then reads nothing.
      streams: readonly {
        readonly stream: WebStream;
        readonly inputs: readonly string[] | Entry['inputs'];
      }[];
    } & (
      | { cachePath: string; userAgent?: string }
      // A client that the host opened, so that its own requests, such as a
      // page that it reads on demand, and every read of the source pass one
      // record of each origin: its robots.txt, its delay and its block. The
      // host closes it.
      | { client: WebClient }
    ),
  ) {
    super();
    this.#http =
      'client' in options
        ? options.client
        : {
            cachePath: z.string().min(1).parse(options.cachePath),
            userAgent: z.string().min(1).optional().parse(options.userAgent),
          };
    const streams = z
      .array(
        z.object({
          stream: z.instanceof(WebStream),
          inputs: z.union([
            z.array(z.string()),
            z.custom<Entry['inputs']>((inputs) => typeof inputs === 'function'),
          ]),
        }),
      )
      .min(1)
      .parse(options.streams)
      .map(({ stream, inputs }): Entry => ({
        stream,
        inputs: Array.isArray(inputs) ? webInputs(inputs) : inputs,
      }));
    this.catalog = new Catalog([
      ...streams.map(({ stream }) => {
        const properties = { ...provenance, ...stream.extractor.properties };
        return new Stream({
          name: stream.name,
          jsonSchema: {
            type: 'object',
            description:
              'Records extracted from the pages crawled for each chosen input. Incremental scans delete the records of a page that is gone or that a read no longer gives, and retain records absent from later listings.',
            properties,
            required: Object.keys(properties),
          },
          primaryKey: ['inputUrl', ...stream.primaryKey],
          partitionKey: ['inputUrl'],
          supportedSyncModes: ['full_refresh', 'incremental'],
          sourceDefinedCursor: true,
          emitsDeletes: true,
        });
      }),
      ...streams.map(({ stream }) => routesStream(routesName(stream))),
      ...streams.map(({ stream }) => crawlsStream(crawlsName(stream))),
      ...streams.map(({ stream }) => failuresStream(failuresName(stream))),
    ]);
    this.#streams = new Map(streams.map((entry) => [entry.stream.name, entry]));
    this.#routes = new Map(
      streams.map((entry) => [routesName(entry.stream), entry]),
    );
    this.#crawls = new Map(
      streams.map((entry) => [crawlsName(entry.stream), entry]),
    );
    this.#failures = new Map(
      streams.map((entry) => [failuresName(entry.stream), entry]),
    );
  }
  #entry({ name }: Stream) {
    const entry =
      this.#streams.get(name) ??
      this.#routes.get(name) ??
      this.#crawls.get(name) ??
      this.#failures.get(name);
    if (entry === undefined)
      throw new TypeError(`Stream ${name} is not a stream of this source`);
    return entry;
  }
  // The inputs of the web stream's read, or, outside a read, the inputs that
  // the host's function gives now.
  #inputs(entry: Entry): ReadonlySet<WebInput> {
    return this.#read.get(entry.stream.name) ?? entry.inputs();
  }
  coverage(stream: Stream) {
    const entry = this.#entry(stream);
    const { include, expand } = entry.stream;
    const inputs = [...this.#inputs(entry)];
    return {
      description: this.#routes.has(stream.name)
        ? 'Each URL in the scope of the crawls of chosen websites and feeds that a listing named, as the listings read; a listing that is read again completely replaces its rows.'
        : this.#crawls.has(stream.name)
          ? 'Whether the last crawl of each chosen website or feed is complete, and when the first crawl that gave that answer ended.'
          : this.#failures.has(stream.name)
            ? 'The pages of the crawls of chosen websites and feeds whose last visit failed, as the last crawl of each left them.'
            : 'Records extracted from the pages crawled from chosen websites and feeds that match the configured URL patterns; a page that is gone, or read again, replaces its records, and listing disappearance does not imply deletion.',
      // The patterns the stream keeps pages by, and those it expands pages by
      // on the websites a list links, each by the parts of the pattern.
      selection: {
        inputs,
        ...Object.fromEntries(
          Object.entries({ include, expand }).flatMap(([name, patterns]) =>
            patterns === undefined
              ? []
              : [
                  [
                    name,
                    patterns.map((pattern) => ({
                      protocol: pattern.protocol,
                      username: pattern.username,
                      password: pattern.password,
                      hostname: pattern.hostname,
                      port: pattern.port,
                      pathname: pattern.pathname,
                      search: pattern.search,
                      hash: pattern.hash,
                    })),
                  ],
                ],
          ),
        ),
      },
    };
  }
  async upstream(): Promise<Upstream> {
    return { kind: 'live' };
  }
  // Each routes stream's state says which groups of routes it committed, so
  // the web stream's crawl leaves them out of its outbox and numbers new
  // ones after them. Every crawl of the read shares one client, and with it
  // the record of each origin.
  protected async open(
    streams: readonly Stream[],
    signal: AbortSignal | undefined,
    states: ReadStates,
    clock: PipelineClock,
  ) {
    // The host's function gives the inputs of each web stream once for the
    // read, so the stream and its routes, crawls and failures streams read
    // the same inputs.
    const crawled = new Map(
      streams.flatMap(({ name }) => {
        const entry = this.#streams.get(name);
        if (entry === undefined) return [];
        // A copy, so a host that changes its own set leaves the read's inputs.
        const inputs: ReadonlySet<WebInput> = new Set(entry.inputs());
        this.#read.set(name, inputs);
        return [[name, [...inputs]] as const];
      }),
    );
    // A web stream that this read crawls is not due until each of its
    // inputs' crawls ended. Else a check between the ends of two crawls
    // reads a due time that the read already met, and wakes the stream again.
    for (const name of crawled.keys()) this.#due.delete(name);
    const routed: string[] = [];
    const undelivered = new Map<string, number>();
    for (const { name } of streams) {
      const entry = this.#routes.get(name);
      if (entry === undefined) continue;
      routed.push(entry.stream.name);
      for (const { partition, state } of states.partitions(name))
        undelivered.set(
          `${entry.stream.name}\0${z.string().parse(partition['inputUrl'])}`,
          routesState.parse(state).undelivered,
        );
    }
    const scan = new WebScan(crawled, routed, undelivered);
    const http = this.#http;
    return http instanceof WebClient
      ? WebRead.borrowing(scan, http, signal, clock)
      : WebRead.owning(
          scan,
          await WebClient.open(http.cachePath, http.userAgent, signal, clock),
          clock,
        );
  }
  // A routes stream takes what the crawls of its web stream find in the same
  // read, and a crawls or failures stream how each crawl ended, and a read
  // reads two streams at a time in the order given, so each web stream reads
  // beside its routes stream, and its crawls and failures streams follow. A
  // routes, crawls or failures stream whose web stream the read does not
  // select reads last, and gives nothing.
  override read(
    catalog: readonly CopyConfiguration[],
    resumed: ReadonlyMap<string, readonly ResumedPartition[]>,
    options: SourceReadOptions,
  ) {
    const ordered = catalog
      .filter(({ stream }) => this.#streams.has(stream.name))
      .flatMap((web) => [
        web,
        ...catalog.filter(
          ({ stream }) =>
            stream.name === routesName(this.#entry(web.stream).stream),
        ),
        ...catalog.filter(
          ({ stream }) =>
            stream.name === crawlsName(this.#entry(web.stream).stream),
        ),
        ...catalog.filter(
          ({ stream }) =>
            stream.name === failuresName(this.#entry(web.stream).stream),
        ),
      ]);
    return super.read(
      [...ordered, ...catalog.filter((entry) => !ordered.includes(entry))],
      resumed,
      options,
    );
  }
  // The inputs that the host's function gives now: the engine claims the
  // partitions of a read before the read opens, so an input that the host
  // added since the last read is claimed and crawled in this one.
  protected override partitions(stream: Stream) {
    return [...this.#entry(stream).inputs()].map((inputUrl) => ({
      inputUrl,
    }));
  }
  // Each web stream checks again when its earliest known URL is due, as its
  // inputs' last crawls left it, and when the host's function gives other
  // inputs, so an added input is crawled from its start in the pass that the
  // next check asks for.
  // Only the streams that are due are read. A routes, crawls or failures
  // stream is due with its web stream.
  override changeSignals(streams: readonly Stream[]) {
    return Map.groupBy(streams, (stream) => this.#entry(stream))
      .entries()
      .flatMap(([entry, watched]) => [
        {
          gauge: new DueTime(() => {
            const due = this.#due.get(entry.stream.name);
            const read = this.#read.get(entry.stream.name);
            return due === undefined ||
              read === undefined ||
              due.size < read.size
              ? Infinity
              : Math.min(...[...due.values()].map((at) => at ?? Infinity));
          }),
          streams: watched,
          interval: checkIntervalMs,
          // The read is of memory: a check that takes the whole interval is
          // stuck.
          timeout: checkIntervalMs,
        },
        {
          gauge: new InputList(entry.inputs),
          streams: watched,
          interval: checkIntervalMs,
          // The host's function reads its own store; a check that takes the
          // whole interval is stuck.
          timeout: checkIntervalMs,
        },
      ]);
  }
  protected async *extract(
    configuration: CopyConfiguration,
    state: unknown,
    partition: Partition | null,
    { scan, client, clock, signal: requestSignal }: WebRead,
    signal: AbortSignal | undefined,
    states: PartitionStates,
  ): AsyncGenerator<SourceMessage> {
    const inputUrl = z.string().parse(partition?.inputUrl);
    const { stream } = this.#entry(configuration.stream);
    if (this.#routes.has(configuration.stream.name)) {
      // The routes of a crawl that did not run in this read stay as they are.
      // Each scan of the groups given goes on from the state that the scan
      // before it committed.
      let progress = routesState.nullable().parse(state);
      for await (const groups of scan.take(stream.name, inputUrl, signal) ?? [])
        progress = yield* routeRecords(
          configuration,
          states,
          inputUrl,
          groups,
          progress,
          signal,
        );
      return;
    }
    if (this.#crawls.has(configuration.stream.name)) {
      // A crawl that did not run in this read keeps its row as it is.
      const crawl = await scan.ended(stream.name, inputUrl, signal);
      if (crawl !== undefined && crawl !== null)
        yield* crawlRecords(configuration, state, inputUrl, crawl);
      return;
    }
    if (this.#failures.has(configuration.stream.name)) {
      // A crawl that did not run in this read keeps its rows as they are.
      const crawl = await scan.ended(stream.name, inputUrl, signal);
      if (crawl !== undefined && crawl !== null)
        yield* failureRecords(
          configuration,
          states,
          inputUrl,
          crawl.failures,
          signal,
        );
      return;
    }
    let due: number | null = null;
    // How the crawl ended; null until it begins.
    let ended: CrawlEnd | null = null;
    const hasEnded = () => ended !== null;
    // A full refresh that failed reads no later input.
    let stopping = false;
    // The groups of the outbox that the routes stream was not given yet.
    let ungiven: Outbox = [];
    const give = () => {
      scan.give(stream.name, inputUrl, ungiven);
      ungiven = [];
    };
    // After each commit: the routes stream gets what the commit holds, and
    // the origins' records are saved, so a block or a slowdown outlives a
    // process that stops.
    const committed = async () => {
      give();
      await client.save();
    };
    try {
      const previous = state === null ? null : saved.parse(state);
      // The snapshot of the pages the scan diffed, as the last STATE left it.
      await using snapshot = await resumeGroupedSnapshot(configuration, states);
      // A read without the routes stream keeps the outbox as it is, and adds
      // nothing. A read with it deletes the groups that the routes stream
      // committed, and numbers new groups after every group it knows, so a
      // web stream that starts over never reuses a committed number.
      const routed = scan.routed(stream.name);
      const undelivered = scan.undelivered(stream.name, inputUrl);
      const routes = states.state(outboxState, outboxGroup);
      let next = undelivered;
      const outboxed = await Array.fromAsync(
        routes.entries(),
        ([, group]) => group,
      );
      for (const group of outboxed.toSorted((a, b) => a.seq - b.seq)) {
        next = Math.max(next, group.seq + 1);
        if (routed && group.seq < undelivered) routes.delete(String(group.seq));
        else ungiven.push(group);
      }
      // Each group the web stream committed goes to the routes stream once
      // the commit ended, when its checkpoint's yield returns.
      give();
      const run = stream.extractor.open(client.http);
      // A full refresh reads with no state, so its crawl knows no URL and
      // requests every page; the policy says when the stream is due again.
      const crawler = client.crawler(
        stream.readers,
        stream.revisit,
        run.negotiation,
      );
      const crawl = crawler.crawl(
        [inputUrl],
        previous === null
          ? null
          : {
              memento: previous.crawl,
              urls: await savedUrls(states),
            },
        {
          signal: requestSignal,
          include: stream.include,
          expand: stream.expand,
        },
      );
      // How the crawl ended, now.
      const end = (complete: boolean): CrawlEnd => ({
        complete,
        at: new Date(clock.Date.now()).toISOString(),
        failures: crawl.failures(),
      });
      const errors: Error[] = [];
      // Pages that are not due: the scan keeps their records unread.
      const kept: KeptGroup[] = [];
      let savedAt = clock.performance.now();
      // The state of a STATE, with the crawl's URL records that changed since
      // the last STATE written into their map state.
      const checkpoint = () => {
        savedAt = clock.performance.now();
        const { memento, urls } = crawl.snapshot();
        writtenUrls(states, urls);
        return { state: { crawl: memento } };
      };
      const policy = new ListedPages();
      // The diff of groups of the scan, as one part of it or as its last
      // part, with the crawl and the outbox saved beside each state it commits.
      const diffed = async function* (
        groups: readonly (
          SnapshotGroup<Record<string, unknown>> | KeptGroup | FailedGroup
        )[],
        { last }: { readonly last: boolean },
      ): AsyncGenerator<SourceMessage> {
        for await (const message of diffGroupedSnapshot(
          configuration,
          groups,
          snapshot,
          { continues: !last, signal, policy },
        ))
          if ('type' in message && message.type === 'STATE') {
            yield {
              type: 'STATE',
              stream: message.stream,
              ...checkpoint(),
            };
            await committed();
          } else yield message;
      };
      try {
        for await (const entry of crawl) {
          if ('deferred' in entry) {
            kept.push({ key: entry.deferred.url, kept: true });
            continue;
          }
          if ('routes' in entry && routed)
            for (const found of entry.routes) {
              const group = { seq: next++, ...found };
              routes.set(String(group.seq), group);
              ungiven.push(group);
            }
          if ('progress' in entry) {
            // Listings and archives hand out no pages, so their progress is saved on an interval.
            if (clock.performance.now() - savedAt >= 1_000) {
              yield {
                type: 'STATE',
                stream: configuration.stream.name,
                ...checkpoint(),
              };
              await committed();
            }
            continue;
          }
          if ('error' in entry) {
            errors.push(entry.error);
            yield {
              type: 'STATE',
              stream: configuration.stream.name,
              ...checkpoint(),
            };
            await committed();
            continue;
          }
          if ('gone' in entry) {
            // A gone page gives no records any more, so the records it gave
            // vanish from a page the scan listed (ADR 0019).
            yield* diffed(
              [{ key: entry.gone.url, fingerprint: null, records: () => [] }],
              { last: false },
            );
            continue;
          }
          try {
            const reading = clock.performance.now();
            const output = await run
              .read(entry.response, requestSignal)
              .catch(pageFailure);
            const read = clock.performance.now() - reading;
            let extracted: { records: number; duration: number } | null = null;
            yield* diffed(
              [
                {
                  key: entry.url,
                  fingerprint:
                    output.fingerprint === null
                      ? null
                      : hash(
                          'sha256',
                          JSON.stringify([
                            output.fingerprint,
                            entry.listingUrl,
                            entry.lastModified,
                            entry.published,
                            entry.localizedVersions,
                          ]),
                        ),
                  async *records() {
                    const extracting = clock.performance.now();
                    const records = await output.records().catch(pageFailure);
                    extracted = {
                      records: records.length,
                      duration: clock.performance.now() - extracting,
                    };
                    yield* validateRecords(
                      configuration.stream,
                      records.map((record) => ({
                        ...record,
                        inputUrl,
                        pageUrl: entry.url,
                        listingUrl: entry.listingUrl,
                        lastModified: entry.lastModified,
                        published: entry.published,
                        listedVersions: entry.localizedVersions,
                      })),
                      'Web',
                    );
                  },
                },
              ],
              { last: false },
            );
            pageChannels.extract.publish(
              new PageExtracted(
                crawl,
                configuration.stream.name,
                entry.url,
                read,
                extracted,
              ),
            );
          } catch (error) {
            requestSignal.throwIfAborted();
            if (!(error instanceof PageFailure)) throw error;
            errors.push(error.failure);
            crawl.fail(entry.url);
            yield {
              type: 'STATE',
              stream: configuration.stream.name,
              ...checkpoint(),
            };
            await committed();
          }
        }
        requestSignal.throwIfAborted();
        // A crawl that a blocked host left unfinished has not reached every
        // group, so the scan goes on in the next run rather than ending here.
        if (!crawl.complete) {
          yield {
            type: 'STATE',
            stream: configuration.stream.name,
            ...checkpoint(),
          };
          await committed();
        } else
          yield* diffed(
            [
              ...kept,
              // A page whose last visit failed keeps its records until a
              // visit reads it again or finds it gone, also in a run that
              // does not request it (ADR 0019).
              ...crawl
                .failures()
                .map((url) => ({ key: url, failed: true }) as const),
            ],
            { last: true },
          );
        ended = end(crawl.complete);
        due = crawl.nextDue();
      } catch (error) {
        // A read that failed for a reason that is not a page's, such as a
        // record that the schema rejects or a full disk, is due again when
        // its starting URL is as a failed one, so the watch reads it again
        // once the pipeline's retries end, as a schedule outlives a failed
        // sync.
        crawl.abandon();
        due = crawl.nextDue();
        ended = end(false);
        throw error;
      }
      if (errors.length > 0)
        throw new AggregateError(
          errors,
          errors.map((error) => error.message).join('; '),
        );
    } catch (error) {
      // A read that failed before its crawl began, such as one whose
      // extractor did not open or whose saved state no longer parses, is due
      // again as a crawl that failed: a crawl that knows no URL is abandoned.
      if (!hasEnded()) {
        const abandoned = client
          .crawler(stream.readers, stream.revisit, null)
          .crawl([inputUrl], null, { signal: requestSignal });
        abandoned.abandon();
        due = abandoned.nextDue();
      }
      stopping = configuration.syncMode === 'full_refresh';
      throw error;
    } finally {
      // As before a failure: the routes stream also gets the groups found
      // since the last checkpoint, and the crawl's next run finds them again.
      give();
      scan.end(stream.name, inputUrl, ended);
      if (stopping) scan.stop(stream.name);
      const { name } = configuration.stream;
      const streamDue = this.#due.get(name) ?? new Map<string, number | null>();
      streamDue.set(inputUrl, due);
      this.#due.set(name, streamDue);
    }
  }
}

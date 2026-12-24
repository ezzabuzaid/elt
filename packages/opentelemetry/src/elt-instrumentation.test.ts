import assert from 'node:assert/strict';
import type { IncomingMessage, ServerResponse } from 'node:http';
import { join } from 'node:path';
import { test } from 'node:test';

import {
  type Attributes,
  SeverityNumber,
  SpanKind,
  SpanStatusCode,
} from '@opentelemetry/api';
import { registerInstrumentations } from '@opentelemetry/instrumentation';
import {
  InMemoryLogRecordExporter,
  LoggerProvider,
  SimpleLogRecordProcessor,
} from '@opentelemetry/sdk-logs';
import {
  AggregationTemporality,
  DataPointType,
  InMemoryMetricExporter,
  MeterProvider,
  type MetricData,
  PeriodicExportingMetricReader,
} from '@opentelemetry/sdk-metrics';
import {
  InMemorySpanExporter,
  type ReadableSpan,
  SimpleSpanProcessor,
  TracerProvider,
} from '@opentelemetry/sdk-trace';
import { SemaphoreSlim } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { TcpEndpoint } from '@zukhruf/net';
import { HttpServer } from '@zukhruf/net/http';
import { open } from '@zukhruf/sqlite-open';
import { waitFor } from '@zukhruf/testing/async';
import { Sqlite } from '@zukhruf/testing/sqlite';

import { Connection, Copy, Pipeline } from '@eltjs/elt';
import {
  SQLiteDestination,
  SQLiteSyncHistory,
  warehouse,
} from '@eltjs/elt-sqlite';
import {
  CrawlRequested,
  ListingReader,
  crawlChannels,
} from '@eltjs/sdk-web-crawler';
import { InstantClock } from '@eltjs/sdk-web-crawler/testing';
import { ArticleExtractor } from '@eltjs/source-web-pages/article-extractor';
import {
  PageExtracted,
  pageChannels,
} from '@eltjs/source-web-pages/page-channels';
import { WebSource } from '@eltjs/source-web-pages/web-source';
import { WebStream } from '@eltjs/source-web-pages/web-stream';

import { EltInstrumentation } from './elt-instrumentation.ts';

// The destination, with the warehouse declaration applied to its file, as a
// host applies it before the first load.
function withWarehouse(destination: SQLiteDestination): SQLiteDestination {
  using database = open(destination.path);
  warehouse.apply(database, { rows: 'keep' });
  return destination;
}

// The SDK that a host installs, with in-memory exporters in place of OTLP,
// as OpenTelemetry's own tests read what an instrumentation made.
// registerInstrumentations is what NodeSDK.start calls.
//
// elt's channels are process-wide and the tests of this file run at the same
// time, so the instrumentation of each test hears the passes of every test.
// A test reads the traces that one of its own spans marks, such as the crawl
// of its own server, as a backend's query filters by trace.
function install() {
  const exported = new InMemorySpanExporter();
  const tracerProvider = new TracerProvider({
    spanProcessors: [new SimpleSpanProcessor({ exporter: exported })],
  });
  const points = new InMemoryMetricExporter(AggregationTemporality.CUMULATIVE);
  // Read on demand only: the interval never passes in a test.
  const reader = new PeriodicExportingMetricReader({
    exporter: points,
    exportIntervalMillis: 3_600_000,
  });
  const meterProvider = new MeterProvider({ readers: [reader] });
  const logged = new InMemoryLogRecordExporter();
  const loggerProvider = new LoggerProvider({
    processors: [new SimpleLogRecordProcessor({ exporter: logged })],
  });
  const traces = (mine: (span: ReadableSpan) => boolean) =>
    new Set(
      exported
        .getFinishedSpans()
        .filter(mine)
        .map((span) => span.spanContext().traceId),
    );
  const instrumentation = new EltInstrumentation(globalThis);
  const unregister = registerInstrumentations({
    instrumentations: [instrumentation],
    tracerProvider,
    meterProvider,
    loggerProvider,
  });
  return {
    instrumentation,
    spans: (mine: (span: ReadableSpan) => boolean) => {
      const ids = traces(mine);
      return exported
        .getFinishedSpans()
        .filter((span) => ids.has(span.spanContext().traceId));
    },
    // The metrics as the reader collects them now.
    metrics: async () => {
      await reader.forceFlush();
      return (
        points
          .getMetrics()
          .at(-1)
          ?.scopeMetrics.flatMap((scope) => scope.metrics) ?? []
      );
    },
    records: (mine: (span: ReadableSpan) => boolean) => {
      const ids = traces(mine);
      return logged
        .getFinishedLogRecords()
        .filter(
          ({ spanContext }) =>
            spanContext !== undefined && ids.has(spanContext.traceId),
        );
    },
    async [Symbol.asyncDispose]() {
      unregister();
      await Promise.all([
        tracerProvider.shutdown(),
        meterProvider.shutdown(),
        loggerProvider.shutdown(),
      ]);
    },
  };
}

// A site of one feed that lists its articles; respond answers each request
// that is not the feed's.
function site(
  articles: readonly string[],
  respond: (path: string, response: ServerResponse) => void | Promise<void> = (
    path,
    response,
  ) => {
    response.writeHead(200, { 'content-type': 'text/html' }).end(article(path));
  },
) {
  return async (request: IncomingMessage, response: ServerResponse) => {
    const path = request.url ?? '/';
    if (path === '/robots.txt') response.writeHead(404).end();
    else if (path === '/feed.xml')
      response
        .writeHead(200, { 'content-type': 'application/rss+xml' })
        .end(
          `<rss><channel>${articles.map((link) => `<item><link>${link}</link></item>`).join('')}</channel></rss>`,
        );
    else await respond(path, response);
  };
}

function article(path: string) {
  return `<html><body><article><h1>Report ${path}</h1><p>Read the findings of ${path} in the field.</p></article></body></html>`;
}

function articles(name = 'articles') {
  return new WebStream({
    name,
    primaryKey: ['pageUrl'],
    readers: [new ListingReader()],
    extractor: new ArticleExtractor(),
  });
}

// A connection that copies the named web streams of a source into a SQLite
// file of its own, as logful copies its one web stream.
function connection(
  name: string,
  source: WebSource,
  streams: readonly string[],
  database: string,
) {
  const destination = withWarehouse(new SQLiteDestination({ path: database }));
  return new Connection({
    name,
    source,
    destination,
    steps: streams.map(
      (stream) =>
        new Copy({ name: stream }, destination.table(stream), {
          id: `${name}:${stream}`,
          syncMode: 'incremental',
          destinationSyncMode: 'append_dedup',
        }),
    ),
  });
}

// Holds each caller until count callers wait: a crawl that reaches it is
// held until the others are in flight too.
function barrier(count: number) {
  const { promise, resolve }: PromiseWithResolvers<void> =
    Promise.withResolvers();
  let waiting = 0;
  return () => {
    waiting++;
    if (waiting === count) resolve();
    return promise;
  };
}

// Rows in one order, whatever order the SDK gave them in.
function sorted<Row>(rows: readonly Row[]) {
  return rows.toSorted((a, b) =>
    JSON.stringify(a).localeCompare(JSON.stringify(b)),
  );
}

// Each metric's points as a dashboard reads them: attributes and value.
function values(metrics: readonly MetricData[]) {
  return metrics.map(({ descriptor, dataPoints }) => [
    descriptor.name,
    dataPoints.map(({ attributes, value }) => [attributes, value]),
  ]);
}

// Marks the traces of the crawls that start at one of the origins.
function crawling(...origins: readonly string[]) {
  return (span: ReadableSpan) =>
    span.name === 'elt.crawl' &&
    [span.attributes['elt.crawl.starts']]
      .flat()
      .some((url) => origins.includes(new URL(String(url)).origin));
}

// The points of a metric that count the origin.
function of(origin: string) {
  return ({ attributes }: { readonly attributes: Attributes }) =>
    attributes['elt.origin'] === origin;
}

function named(spans: readonly ReadableSpan[], name: string) {
  return spans.filter((span) => span.name === name);
}

function parentOf(span: ReadableSpan, spans: readonly ReadableSpan[]) {
  return spans.find(
    (candidate) =>
      candidate.spanContext().spanId === span.parentSpanContext?.spanId,
  );
}

test("each crawl's span is a child of its own pass's span when two passes run at once", async () => {
  await using telemetry = install();
  await using cache = await new TemporaryFiles().directory('web-cache-');
  // Each site holds its article's request until the other site's crawl asks
  // for its own, so both passes are in flight at once.
  const both = barrier(2);
  const hold = async (path: string, response: ServerResponse) => {
    await both();
    response.writeHead(200, { 'content-type': 'text/html' }).end(article(path));
  };
  await using north = await new HttpServer(site(['/report'], hold)).serve(
    new TcpEndpoint(),
  );
  await using south = await new HttpServer(site(['/report'], hold)).serve(
    new TcpEndpoint(),
  );
  await using northData = await new Sqlite().database();
  await using southData = await new Sqlite().database();
  const source = (origin: string, file: string) =>
    new WebSource({
      cachePath: join(cache.path, file),
      streams: [{ stream: articles(), inputs: [`${origin}/feed.xml`] }],
    });
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      connection(
        'north',
        source(north.origin, 'north.sqlite'),
        ['articles'],
        northData.path,
      ),
      connection(
        'south',
        source(south.origin, 'south.sqlite'),
        ['articles'],
        southData.path,
      ),
    ],
    admission: new SemaphoreSlim(2),
  });

  await pipeline.run();

  const spans = telemetry.spans(crawling(north.origin, south.origin));
  const crawls = named(spans, 'elt.crawl');
  assert.equal(crawls.length, 2);
  assert.deepEqual(
    crawls
      .map((crawl) => [
        new URL(String(crawl.attributes['elt.crawl.starts'])).origin,
        parentOf(crawl, spans)?.name,
        parentOf(crawl, spans)?.attributes['elt.connection'],
      ])
      .toSorted(([a], [b]) => String(a).localeCompare(String(b))),
    [
      [north.origin, 'elt.pass', 'north'],
      [south.origin, 'elt.pass', 'south'],
    ].toSorted(([a], [b]) => String(a).localeCompare(String(b))),
  );
});

test("each request's and each extraction's span is a child of its own crawl's span when two crawls run at once", async () => {
  await using telemetry = install();
  await using cache = await new TemporaryFiles().directory('web-cache-');
  // The source reads two streams at once; each site holds its article's
  // request until the other stream's crawl asks for its own.
  const both = barrier(2);
  const hold = async (path: string, response: ServerResponse) => {
    await both();
    response.writeHead(200, { 'content-type': 'text/html' }).end(article(path));
  };
  await using north = await new HttpServer(site(['/report'], hold)).serve(
    new TcpEndpoint(),
  );
  await using south = await new HttpServer(site(['/report'], hold)).serve(
    new TcpEndpoint(),
  );
  await using data = await new Sqlite().database();
  const source = new WebSource({
    cachePath: join(cache.path, 'web-http.sqlite'),
    streams: [
      { stream: articles('north'), inputs: [`${north.origin}/feed.xml`] },
      { stream: articles('south'), inputs: [`${south.origin}/feed.xml`] },
    ],
  });
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [connection('web', source, ['north', 'south'], data.path)],
    admission: new SemaphoreSlim(1),
  });

  await pipeline.run();

  const spans = telemetry.spans(crawling(north.origin, south.origin));
  const requests = named(spans, 'elt.crawl.request');
  const extractions = named(spans, 'elt.web.extract');
  // Each site's feed and article, and each article's records.
  assert.deepEqual(
    sorted(requests.map(({ attributes }) => attributes['url.full'])),
    sorted([
      `${north.origin}/feed.xml`,
      `${north.origin}/report`,
      `${south.origin}/feed.xml`,
      `${south.origin}/report`,
    ]),
  );
  assert.deepEqual(
    sorted(extractions.map(({ attributes }) => attributes['url.full'])),
    sorted([`${north.origin}/report`, `${south.origin}/report`]),
  );
  // Each one's parent is the crawl that started at its own origin.
  const children = [...requests, ...extractions];
  assert.deepEqual(
    children.map((span) => {
      const crawl = parentOf(span, spans);
      return [
        crawl?.name,
        new URL(String(crawl?.attributes['elt.crawl.starts'])).origin,
      ];
    }),
    children.map(({ attributes }) => [
      'elt.crawl',
      new URL(String(attributes['url.full'])).origin,
    ]),
  );
});

test('a request that gets no answer is an error span, a warning and a request counted by its error', async () => {
  await using telemetry = install();
  await using cache = await new TemporaryFiles().directory('web-cache-');
  // The site drops the connection of its article's request, each time Got
  // asks again.
  await using upstream = await new HttpServer(
    site(['/report'], (_path, response) => {
      response.socket?.destroy();
    }),
  ).serve(new TcpEndpoint());
  await using data = await new Sqlite().database();
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      connection(
        'web',
        new WebSource({
          cachePath: join(cache.path, 'web-http.sqlite'),
          streams: [
            { stream: articles(), inputs: [`${upstream.origin}/feed.xml`] },
          ],
        }),
        ['articles'],
        data.path,
      ),
    ],
    admission: new SemaphoreSlim(1),
  });
  const report = `${upstream.origin}/report`;

  await assert.rejects(
    pipeline.run(),
    /could not read .*\/report: socket hang up/,
  );

  const spans = telemetry.spans(crawling(upstream.origin));
  const [pass] = named(spans, 'elt.pass');
  assert.deepEqual(pass?.status, {
    code: SpanStatusCode.ERROR,
    message: 'web:articles did not load completely',
  });
  const failed = named(spans, 'elt.crawl.request').find(
    ({ attributes }) => attributes['url.full'] === report,
  );
  assert.equal(failed?.status.code, SpanStatusCode.ERROR);
  assert.equal(failed.attributes['error.type'], 'ECONNRESET');
  assert.deepEqual(
    telemetry
      .records(crawling(upstream.origin))
      .filter(({ severityText }) => severityText === 'WARN')
      .map(({ severityNumber, attributes }) => [
        severityNumber,
        attributes['url.full'],
        attributes['error.type'],
      ]),
    [[SeverityNumber.WARN, report, 'ECONNRESET']],
  );
  const requests = (await telemetry.metrics()).find(
    ({ descriptor }) => descriptor.name === 'elt.crawl.requests',
  );
  assert.deepEqual(
    requests?.dataPoints
      .filter(of(upstream.origin))
      .filter(({ attributes }) => 'error.type' in attributes)
      .map(({ attributes, value }) => [attributes, value]),
    [
      [
        {
          'elt.origin': upstream.origin,
          'elt.crawl.lane': 'page',
          'error.type': 'ECONNRESET',
        },
        1,
      ],
    ],
  );
});

test('an origin that answers 429 is a block counted for the origin and a warning that says until when', async () => {
  await using telemetry = install();
  await using cache = await new TemporaryFiles().directory('web-cache-');
  await using upstream = await new HttpServer(
    site(['/report'], (_path, response) => {
      response.writeHead(429, { 'retry-after': '3600' }).end();
    }),
  ).serve(new TcpEndpoint());
  await using data = await new Sqlite().database();
  // The wall time stands still, so the end of the block is known.
  const now = Date.UTC(2026, 0, 1);
  const pipeline = new Pipeline({
    clock: new InstantClock({ now: () => now }),
    history: new SQLiteSyncHistory(),
    connections: [
      connection(
        'web',
        new WebSource({
          cachePath: join(cache.path, 'web-http.sqlite'),
          streams: [
            { stream: articles(), inputs: [`${upstream.origin}/feed.xml`] },
          ],
        }),
        ['articles'],
        data.path,
      ),
    ],
    admission: new SemaphoreSlim(1),
  });

  await assert.rejects(
    pipeline.run(),
    /answered 429, so the crawl requests nothing there/,
  );

  const blocks = (await telemetry.metrics()).find(
    ({ descriptor }) => descriptor.name === 'elt.origin.blocks',
  );
  assert.deepEqual(
    blocks?.dataPoints
      .filter(of(upstream.origin))
      .map(({ attributes, value }) => [attributes, value]),
    [[{ 'elt.origin': upstream.origin }, 1]],
  );
  const warnings = telemetry
    .records(crawling(upstream.origin))
    .filter(({ severityText }) => severityText === 'WARN');
  // The block is the origin's, not one crawl's, so its record is in the
  // trace of the pass.
  const [pass] = named(telemetry.spans(crawling(upstream.origin)), 'elt.pass');
  assert.deepEqual(
    warnings.map(({ severityNumber, attributes, spanContext }) => [
      severityNumber,
      attributes['elt.origin'],
      spanContext?.spanId,
    ]),
    [[SeverityNumber.WARN, upstream.origin, pass?.spanContext().spanId]],
  );
  // The block ends when Retry-After says, an hour on.
  assert.equal(
    warnings[0]?.attributes['elt.origin.until'],
    new Date(now + 3_600_000).toISOString(),
  );
});

test('a connection that makes no pass is an error span of the pass and an error record of why', async () => {
  await using telemetry = install();
  await using cache = await new TemporaryFiles().directory('web-cache-');
  await using data = await new Sqlite().database();
  const source = new WebSource({
    cachePath: join(cache.path, 'web-http.sqlite'),
    streams: [{ stream: articles(), inputs: ['https://example.com/feed.xml'] }],
  });
  const destination = withWarehouse(new SQLiteDestination({ path: data.path }));
  // A wiring mistake: an incremental copy with no id, so the connection
  // never reads.
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name: 'miswired',
        source,
        destination,
        steps: [
          new Copy({ name: 'articles' }, destination.table('articles'), {
            syncMode: 'incremental',
            destinationSyncMode: 'append_dedup',
          }),
        ],
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
  const why = 'Incremental copies require a stable id';

  await assert.rejects(pipeline.run(), new TypeError(why));

  // The connection makes no crawl, so its pass marks its trace.
  const mine = ({ attributes }: ReadableSpan) =>
    attributes['elt.connection'] === 'miswired';
  const passes = named(telemetry.spans(mine), 'elt.pass');
  assert.deepEqual(
    passes.map(({ attributes, status, duration }) => [
      attributes,
      status.code,
      status.message,
      duration,
    ]),
    // A wiring mistake is not one that the source names as the user's.
    [
      [
        { 'elt.connection': 'miswired', 'elt.failure_type': 'system' },
        SpanStatusCode.ERROR,
        why,
        [0, 0],
      ],
    ],
  );
  const errors = telemetry
    .records(mine)
    .filter(({ severityText }) => severityText === 'ERROR');
  assert.deepEqual(
    errors.map(({ severityNumber, attributes, spanContext }) => [
      severityNumber,
      attributes['elt.connection'],
      attributes['elt.failure_type'],
      attributes['exception.message'],
      spanContext?.spanId,
    ]),
    [
      [
        SeverityNumber.ERROR,
        'miswired',
        'system',
        why,
        passes[0]?.spanContext().spanId,
      ],
    ],
  );
});

test('disabling exports the spans of the pass and the crawl that are open, and a later run records nothing', async () => {
  await using telemetry = install();
  await using cache = await new TemporaryFiles().directory('web-cache-');
  await using upstream = await new HttpServer(site(['/report'])).serve(
    new TcpEndpoint(),
  );
  await using data = await new Sqlite().database();
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      connection(
        'web',
        new WebSource({
          cachePath: join(cache.path, 'web-http.sqlite'),
          streams: [
            { stream: articles(), inputs: [`${upstream.origin}/feed.xml`] },
          ],
        }),
        ['articles'],
        data.path,
      ),
    ],
    admission: new SemaphoreSlim(1),
  });
  // The host stops its SDK once the crawl's first request ended: this
  // subscriber hears it after the instrumentation, which subscribed first.
  const stop = (message: unknown) => {
    if (
      message instanceof CrawlRequested &&
      new URL(message.url).origin === upstream.origin
    )
      telemetry.instrumentation.disable();
  };
  crawlChannels.request.subscribe(stop);

  try {
    await pipeline.run();
  } finally {
    crawlChannels.request.unsubscribe(stop);
  }
  const mine = crawling(upstream.origin);
  const spans = telemetry.spans(mine);
  const records = telemetry.records(mine).length;
  const points = values(await telemetry.metrics());
  await pipeline.run();

  // A span is exported once it ends.
  assert.deepEqual(spans.map(({ name }) => name).toSorted(), [
    'elt.crawl',
    'elt.crawl.request',
    'elt.pass',
  ]);
  assert.equal(telemetry.spans(mine).length, spans.length);
  assert.equal(telemetry.records(mine).length, records);
  assert.deepEqual(values(await telemetry.metrics()), points);
});

// The time of the process's clock, once it is later than the given one.
const laterThan = (at: number, signal: AbortSignal) =>
  waitFor(
    () => {
      const now = Date.now();
      assert.ok(now > at, 'the clock did not move');
      return now;
    },
    { signal, interval: 1 },
  );

test('a pass holds its crawl, which holds each request, timed by its HTTP exchange, and each extraction', async (t) => {
  await using telemetry = install();
  await using cache = await new TemporaryFiles().directory('web-cache-');
  // The site notes when the article's request reached it, and answers at a
  // later time of the clock that dates the spans.
  let received = Number.NaN;
  let answered = Number.NaN;
  const page = article('/report');
  await using upstream = await new HttpServer(
    site(['/report'], async (_path, response) => {
      received = Date.now();
      answered = await laterThan(received, t.signal);
      response.writeHead(200, { 'content-type': 'text/html' }).end(page);
    }),
  ).serve(new TcpEndpoint());
  await using data = await new Sqlite().database();
  const pipeline = new Pipeline({
    // The origin's delay passes in the clock's time, which a loaded machine
    // cannot stretch: a stalled event loop fires a real timer late, and the
    // crawl measures that lateness as part of the wait.
    clock: new InstantClock(Date),
    history: new SQLiteSyncHistory(),
    connections: [
      connection(
        'web',
        new WebSource({
          cachePath: join(cache.path, 'web-http.sqlite'),
          streams: [
            { stream: articles(), inputs: [`${upstream.origin}/feed.xml`] },
          ],
        }),
        ['articles'],
        data.path,
      ),
    ],
    admission: new SemaphoreSlim(1),
  });

  const extracted: PageExtracted[] = [];
  const hear = (message: unknown) => {
    if (
      message instanceof PageExtracted &&
      new URL(message.url).origin === upstream.origin
    )
      extracted.push(message);
  };
  pageChannels.extract.subscribe(hear);

  try {
    await pipeline.run();
  } finally {
    pageChannels.extract.unsubscribe(hear);
  }

  const spans = telemetry.spans(crawling(upstream.origin));
  const [pass] = named(spans, 'elt.pass');
  assert.equal(pass?.attributes['elt.connection'], 'web');
  assert.equal(pass.status.code, SpanStatusCode.UNSET);
  assert.equal(pass.parentSpanContext, undefined);
  const [crawl] = named(spans, 'elt.crawl');
  assert.ok(crawl);
  assert.equal(parentOf(crawl, spans), pass);
  assert.deepEqual(crawl.attributes, {
    'elt.crawl.starts': [`${upstream.origin}/feed.xml`],
    'elt.crawl.resumed': false,
    'elt.crawl.complete': true,
  });
  const requests = named(spans, 'elt.crawl.request');
  assert.ok(requests.every((request) => parentOf(request, spans) === crawl));
  const report = requests.find(
    ({ attributes }) => attributes['url.full'] === `${upstream.origin}/report`,
  );
  const { port } = new URL(upstream.origin);
  assert.equal(report?.kind, SpanKind.CLIENT);
  assert.deepEqual(
    { ...report.attributes, 'elt.crawl.waited': undefined },
    {
      'url.full': `${upstream.origin}/report`,
      'server.address': '127.0.0.1',
      'server.port': Number(port),
      'http.response.status_code': 200,
      'http.response.body.size': Buffer.byteLength(page),
      'elt.crawl.lane': 'page',
      'elt.crawl.page': true,
      'elt.crawl.document': false,
      'elt.crawl.list': false,
      'elt.crawl.listing_url': `${upstream.origin}/feed.xml`,
      'elt.crawl.hops': 0,
      'elt.crawl.served': 'network',
      'elt.crawl.waited': undefined,
    },
  );
  // The origin's delay between the feed and the article, the crawler's
  // default of a second, in seconds.
  assert.equal(report.attributes['elt.crawl.waited'], 1);
  // The span is the exchange: it began before the site got the request, and
  // lasted until the site answered.
  const milliseconds = ([seconds, nanos]: readonly [number, number]) =>
    seconds * 1000 + nanos / 1e6;
  assert.ok(milliseconds(report.startTime) <= received);
  assert.ok(milliseconds(report.endTime) >= answered);
  assert.ok(milliseconds(report.duration) >= answered - received);
  assert.equal(report.status.code, SpanStatusCode.UNSET);
  const [extraction] = named(spans, 'elt.web.extract');
  assert.ok(extraction);
  assert.equal(parentOf(extraction, spans), crawl);
  assert.deepEqual(extraction.attributes, {
    'url.full': `${upstream.origin}/report`,
    'elt.stream': 'articles',
    'elt.web.unchanged': false,
    'elt.web.records': 1,
  });
  // The extraction lasts what the page's reading and extracting took.
  const [published] = extracted;
  assert.ok(published?.extracted);
  assert.ok(
    Math.abs(
      milliseconds(extraction.duration) -
        published.read -
        published.extracted.duration,
    ) < 0.01,
  );
});

test("requests are counted and timed in seconds by origin, lane and status, and each origin's wait is timed", async (t) => {
  await using telemetry = install();
  await using cache = await new TemporaryFiles().directory('web-cache-');
  // How long the site held each answer, in milliseconds.
  const held = new Map<string, number>();
  await using upstream = await new HttpServer(
    site(['/report', '/missing'], async (path, response) => {
      const received = Date.now();
      held.set(path, (await laterThan(received, t.signal)) - received);
      if (path === '/missing') response.writeHead(404).end();
      else
        response
          .writeHead(200, { 'content-type': 'text/html' })
          .end(article(path));
    }),
  ).serve(new TcpEndpoint());
  await using data = await new Sqlite().database();
  const pipeline = new Pipeline({
    // The origins' delays pass in the clock's time, which a stalled event
    // loop cannot stretch as it stretches a real timer.
    clock: new InstantClock(Date),
    history: new SQLiteSyncHistory(),
    connections: [
      connection(
        'web',
        new WebSource({
          cachePath: join(cache.path, 'web-http.sqlite'),
          streams: [
            { stream: articles(), inputs: [`${upstream.origin}/feed.xml`] },
          ],
        }),
        ['articles'],
        data.path,
      ),
    ],
    admission: new SemaphoreSlim(1),
  });

  // /missing answers 404, so the crawl hands it out as gone, which fails no read.
  await pipeline.run();

  const metrics = await telemetry.metrics();
  const metric = (name: string) =>
    metrics.find(({ descriptor }) => descriptor.name === name);
  const origin = upstream.origin;
  const feed = {
    'elt.origin': origin,
    'elt.crawl.lane': 'listing',
    'http.response.status_code': 200,
  };
  const found = { ...feed, 'elt.crawl.lane': 'page' };
  const missing = {
    ...found,
    'http.response.status_code': 404,
    'error.type': '404',
  };
  assert.deepEqual(
    sorted(
      (metric('elt.crawl.requests')?.dataPoints ?? [])
        .filter(of(origin))
        .map(({ attributes, value }) => [attributes, value]),
    ),
    sorted([
      [feed, 1],
      [found, 1],
      [missing, 1],
    ]),
  );
  const durations = metric('elt.crawl.request.duration');
  assert.strictEqual(durations?.dataPointType, DataPointType.HISTOGRAM);
  assert.equal(durations.descriptor.unit, 's');
  const boundaries = [
    0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 7.5, 10,
    30, 60,
  ];
  assert.deepEqual(
    sorted(
      durations.dataPoints
        .filter(of(origin))
        .map(({ attributes, value }) => [
          attributes,
          value.count,
          value.buckets.boundaries,
        ]),
    ),
    sorted([
      [feed, 1, boundaries],
      [found, 1, boundaries],
      [missing, 1, boundaries],
    ]),
  );
  // Each page's duration is its exchange, the span of its request, in
  // seconds, and no shorter than the site held its answer.
  const exchanges = named(
    telemetry.spans(crawling(origin)),
    'elt.crawl.request',
  );
  const seconds = ([whole, nanos]: readonly [number, number]) =>
    whole + nanos / 1e9;
  const pages = durations.dataPoints
    .filter(of(origin))
    .filter(({ attributes }) => attributes['elt.crawl.lane'] === 'page')
    .map(({ attributes, value }) => {
      const path =
        attributes['http.response.status_code'] === 404
          ? '/missing'
          : '/report';
      const exchange = exchanges.find(
        (span) => span.attributes['url.full'] === `${origin}${path}`,
      );
      const least = held.get(path);
      if (
        exchange === undefined ||
        least === undefined ||
        value.sum === undefined
      )
        throw new Error(`${path} has no exchange, held answer or duration`);
      return {
        path,
        sum: value.sum,
        exchange: seconds(exchange.duration),
        held: least / 1000,
      };
    });
  assert.deepEqual(
    sorted(
      pages.map(({ path, sum, exchange, held }) => ({
        path,
        lastsTheExchange: Math.abs(sum - exchange) < 1e-6,
        noShorterThanHeld: sum >= held,
      })),
    ),
    sorted([
      { path: '/report', lastsTheExchange: true, noShorterThanHeld: true },
      { path: '/missing', lastsTheExchange: true, noShorterThanHeld: true },
    ]),
    JSON.stringify(pages),
  );
  const waits = metric('elt.crawl.request.wait');
  assert.strictEqual(waits?.dataPointType, DataPointType.HISTOGRAM);
  assert.equal(waits.descriptor.unit, 's');
  // Three requests of one origin, each after another request to it (the
  // feed after robots.txt), so each waited the origin's delay, the crawler's
  // default of a second.
  const [wait, ...others] = waits.dataPoints.filter(of(origin));
  assert.deepEqual(others, []);
  assert.deepEqual(wait?.attributes, { 'elt.origin': origin });
  assert.equal(wait.value.count, 3);
  assert.equal(wait.value.sum, 3);
});

test("a pass's and its crawl's starts and ends are records in the trace of their spans", async () => {
  await using telemetry = install();
  await using cache = await new TemporaryFiles().directory('web-cache-');
  await using upstream = await new HttpServer(site(['/report'])).serve(
    new TcpEndpoint(),
  );
  await using data = await new Sqlite().database();
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      connection(
        'web',
        new WebSource({
          cachePath: join(cache.path, 'web-http.sqlite'),
          streams: [
            { stream: articles(), inputs: [`${upstream.origin}/feed.xml`] },
          ],
        }),
        ['articles'],
        data.path,
      ),
    ],
    admission: new SemaphoreSlim(1),
  });

  const before = Date.now();

  await pipeline.run();

  const spans = telemetry.spans(crawling(upstream.origin));
  const [pass] = named(spans, 'elt.pass');
  const [crawl] = named(spans, 'elt.crawl');
  const ids = (span: ReadableSpan | undefined) => [
    span?.spanContext().traceId,
    span?.spanContext().spanId,
  ];
  assert.deepEqual(
    telemetry
      .records(crawling(upstream.origin))
      .map(({ severityText, attributes, spanContext }) => [
        severityText,
        // The crawl is due again by its revisit policy, a day on.
        'elt.crawl.next_due' in attributes
          ? {
              ...attributes,
              'elt.crawl.next_due':
                Date.parse(String(attributes['elt.crawl.next_due'])) > before,
            }
          : attributes,
        spanContext?.traceId,
        spanContext?.spanId,
      ]),
    [
      ['INFO', { 'elt.connection': 'web' }, ...ids(pass)],
      [
        'INFO',
        {
          'elt.crawl.starts': [`${upstream.origin}/feed.xml`],
          'elt.crawl.resumed': false,
        },
        ...ids(crawl),
      ],
      [
        'INFO',
        { 'elt.crawl.complete': true, 'elt.crawl.next_due': true },
        ...ids(crawl),
      ],
      ['INFO', { 'elt.connection': 'web' }, ...ids(pass)],
    ],
  );
});

test("a request that the origin's record served is internal, waited for nothing, and its tolerated 404 is no error", async () => {
  await using telemetry = install();
  await using cache = await new TemporaryFiles().directory('web-cache-');
  // A starting HTML page: the crawl reads its origin's robots.txt as a
  // document, the answer that the origin's record downloaded for its rules,
  // a 404, and asks for the sitemap that it guesses, a 404 too.
  await using upstream = await new HttpServer((request, response) => {
    if (request.url === '/')
      response
        .writeHead(200, { 'content-type': 'text/html' })
        .end(article('/'));
    else response.writeHead(404).end();
  }).serve(new TcpEndpoint());
  await using data = await new Sqlite().database();
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      connection(
        'web',
        new WebSource({
          cachePath: join(cache.path, 'web-http.sqlite'),
          streams: [{ stream: articles(), inputs: [`${upstream.origin}/`] }],
        }),
        ['articles'],
        data.path,
      ),
    ],
    admission: new SemaphoreSlim(1),
  });

  await pipeline.run();

  const requests = named(
    telemetry.spans(crawling(upstream.origin)),
    'elt.crawl.request',
  );
  assert.deepEqual(
    sorted(
      requests.map(({ attributes, kind, status }) => [
        attributes['url.full'],
        attributes['elt.crawl.served'],
        attributes['http.response.status_code'],
        kind,
        status.code,
      ]),
    ),
    sorted([
      [
        `${upstream.origin}/`,
        'network',
        200,
        SpanKind.CLIENT,
        SpanStatusCode.UNSET,
      ],
      [
        `${upstream.origin}/robots.txt`,
        'origin record',
        404,
        SpanKind.INTERNAL,
        SpanStatusCode.UNSET,
      ],
      // A 404 that the crawl got from the network is an error of the client.
      [
        `${upstream.origin}/sitemap.xml`,
        'network',
        404,
        SpanKind.CLIENT,
        SpanStatusCode.ERROR,
      ],
    ]),
  );
  // Only the two network requests waited for the origin.
  const waits = (await telemetry.metrics()).find(
    ({ descriptor }) => descriptor.name === 'elt.crawl.request.wait',
  );
  assert.strictEqual(waits?.dataPointType, DataPointType.HISTOGRAM);
  assert.deepEqual(
    waits.dataPoints
      .filter(of(upstream.origin))
      .map(({ value }) => value.count),
    [2],
  );
});

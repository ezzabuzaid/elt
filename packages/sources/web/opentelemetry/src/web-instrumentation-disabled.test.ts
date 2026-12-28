// This file holds one test alone: disabling the instrumentations stops them for
// every crawl of the process.
//
// Copied from web-instrumentation.test.ts: withWarehouse, site, article,
// articles, connection and crawling. Mirror every fix in each copy and name
// the files in the commit (agent-backlog #7146).
import assert from 'node:assert/strict';
import type { IncomingMessage, ServerResponse } from 'node:http';
import { join } from 'node:path';
import { test } from 'node:test';

import { context } from '@opentelemetry/api';
import { AsyncLocalStorageContextManager } from '@opentelemetry/context-async-hooks';
import { registerInstrumentations } from '@opentelemetry/instrumentation';
import {
  InMemoryLogRecordExporter,
  LoggerProvider,
  SimpleLogRecordProcessor,
} from '@opentelemetry/sdk-logs';
import {
  AggregationTemporality,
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
import { Sqlite } from '@zukhruf/testing/sqlite';

import { Connection, Copy, Pipeline } from '@eltjs/elt';
import { EltInstrumentation } from '@eltjs/elt-opentelemetry';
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
import { ArticleExtractor } from '@eltjs/source-web-pages/article-extractor';
import { WebSource } from '@eltjs/source-web-pages/web-source';
import { WebStream } from '@eltjs/source-web-pages/web-stream';

import { WebInstrumentation } from './web-instrumentation.ts';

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
  context.setGlobalContextManager(new AsyncLocalStorageContextManager());
  const instrumentations = [
    new EltInstrumentation(globalThis),
    new WebInstrumentation(globalThis),
  ];
  const unregister = registerInstrumentations({
    instrumentations,
    tracerProvider,
    meterProvider,
    loggerProvider,
  });
  return {
    disable: () => {
      for (const instrumentation of instrumentations) instrumentation.disable();
    },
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
  // subscriber hears it after the instrumentations, which subscribed first.
  const stop = (message: unknown) => {
    if (
      message instanceof CrawlRequested &&
      new URL(message.url).origin === upstream.origin
    )
      telemetry.disable();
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

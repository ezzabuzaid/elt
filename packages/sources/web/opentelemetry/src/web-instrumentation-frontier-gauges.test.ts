// This file holds one test alone, so its process holds one crawl. The metrics
// it reads carry no attribute that tells one crawl from another, and the
// tests of a file run at the same time (@zukhruf/nx ADR 0026).
//
// Copied from web-instrumentation.test.ts: withWarehouse, site, article,
// articles and connection; from web-instrumentation-stage-durations.test.ts:
// install; from web-instrumentation-disabled.test.ts: values. Mirror every fix
// in each copy and name the files in the commit (agent-backlog #7146).
import assert from 'node:assert/strict';
import type { IncomingMessage, ServerResponse } from 'node:http';
import { join } from 'node:path';
import { test } from 'node:test';

import { registerInstrumentations } from '@opentelemetry/instrumentation';
import {
  AggregationTemporality,
  InMemoryMetricExporter,
  MeterProvider,
  type MetricData,
  PeriodicExportingMetricReader,
} from '@opentelemetry/sdk-metrics';
import { SemaphoreSlim } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { TcpEndpoint } from '@zukhruf/net';
import { HttpServer } from '@zukhruf/net/http';
import { open } from '@zukhruf/sqlite-open';
import { Sqlite } from '@zukhruf/testing/sqlite';

import { Connection, Copy, Pipeline } from '@eltjs/elt';
import {
  SQLiteDestination,
  SQLiteSyncHistory,
  warehouse,
} from '@eltjs/elt-sqlite';
import { ListingReader } from '@eltjs/sdk-web-crawler';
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

// The SDK that a host installs, with an in-memory exporter in place of OTLP.
// registerInstrumentations is what NodeSDK.start calls.
function install() {
  const points = new InMemoryMetricExporter(AggregationTemporality.CUMULATIVE);
  // Read on demand only: the interval never passes in a test.
  const reader = new PeriodicExportingMetricReader({
    exporter: points,
    exportIntervalMillis: 3_600_000,
  });
  const meterProvider = new MeterProvider({ readers: [reader] });
  const unregister = registerInstrumentations({
    instrumentations: [new WebInstrumentation(globalThis)],
    meterProvider,
  });
  return {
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
    async [Symbol.asyncDispose]() {
      unregister();
      await meterProvider.shutdown();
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
function values(
  metrics: readonly MetricData[],
): [name: string, points: [attributes: unknown, value: unknown][]][] {
  return metrics.map(({ descriptor, dataPoints }) => [
    descriptor.name,
    dataPoints.map(({ attributes, value }) => [attributes, value]),
  ]);
}

test("the frontier's waiting and held URLs are gauged while a crawl runs, and none once it ended", async () => {
  await using telemetry = install();
  await using cache = await new TemporaryFiles().directory('web-cache-');
  let during: unknown[] = [];
  const frontier = async () =>
    values(await telemetry.metrics()).filter(([name]) =>
      name.startsWith('elt.crawl.frontier.'),
    );
  // The feed's origin blocks the crawl at its own article, which the crawl
  // then holds; the crawl goes on with the three articles that the feed lists
  // on another origin, which reads the gauges while it holds the third. The
  // origins take turns, and a request's message gives the frontier after it,
  // so /two's message is the first after the block, in either order.
  await using remote = await new HttpServer(
    site([], async (path, response) => {
      if (path === '/three') during = await frontier();
      response
        .writeHead(200, { 'content-type': 'text/html' })
        .end(article(path));
    }),
  ).serve(new TcpEndpoint());
  await using upstream = await new HttpServer(
    site(
      [
        '/blocked',
        `${remote.origin}/one`,
        `${remote.origin}/two`,
        `${remote.origin}/three`,
      ],
      (_path, response) => {
        response.writeHead(429, { 'retry-after': '3600' }).end();
      },
    ),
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

  await assert.rejects(pipeline.run(), /answered 429/);

  const gauges = (page: number, held: number) => [
    [
      'elt.crawl.frontier.pending',
      [
        [{ 'elt.crawl.lane': 'listing' }, 0],
        [{ 'elt.crawl.lane': 'page' }, page],
        [{ 'elt.crawl.lane': 'link' }, 0],
        [{ 'elt.crawl.lane': 'backfill' }, 0],
      ],
    ],
    ['elt.crawl.frontier.held', [[{}, held]]],
  ];
  // After /two's request, /three waited, and the blocked article was held.
  assert.deepEqual(during, gauges(1, 1));
  // The crawl ended with the blocked article held, which counts no more.
  assert.deepEqual(await frontier(), gauges(0, 0));
});

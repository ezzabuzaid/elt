// This file holds one test alone, so its process holds one crawl. The metrics
// it reads carry no attribute that tells one crawl from another, and the
// tests of a file run at the same time (@zukhruf/nx ADR 0026).
//
// Copied from elt-instrumentation.test.ts: withWarehouse, install, site,
// article, connection and sorted; install keeps only the SDK's metrics.
// Mirror every fix in each copy and name the files in the commit
// (agent-backlog #7146).
import assert from 'node:assert/strict';
import type { IncomingMessage, ServerResponse } from 'node:http';
import { join } from 'node:path';
import { test } from 'node:test';

import { registerInstrumentations } from '@opentelemetry/instrumentation';
import {
  AggregationTemporality,
  DataPointType,
  InMemoryMetricExporter,
  MeterProvider,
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
import {
  AlwaysRevisit,
  CrawlHandedOff,
  ListingReader,
  crawlChannels,
} from '@eltjs/sdk-web-crawler';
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
  using database = open(destination.path, { timeout: 30_000 });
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
    instrumentations: [new EltInstrumentation(globalThis)],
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

// A connection that copies the named web streams of a source into a SQLite
// file of its own, as logful copies its one web stream.
async function connection(
  name: string,
  source: WebSource,
  streams: readonly string[],
  database: string,
) {
  const destination = withWarehouse(new SQLiteDestination({ path: database }));
  const catalog = await source.discover();
  return new Connection({
    name,
    source,
    destination,
    steps: streams.map(
      (stream) =>
        new Copy(catalog.get(stream), destination.table(stream), {
          id: `${name}:${stream}`,
          syncMode: 'incremental',
          destinationSyncMode: 'append_dedup',
        }),
    ),
  });
}

// Rows in one order, whatever order the SDK gave them in.
function sorted<Row>(rows: readonly Row[]) {
  return rows.toSorted((a, b) =>
    JSON.stringify(a).localeCompare(JSON.stringify(b)),
  );
}

test("the consumer's time with each entry, each page's extraction and each copy's committed records are measured, a second pass adding only its own", async () => {
  await using telemetry = install();
  await using cache = await new TemporaryFiles().directory('web-cache-');
  // The article changes between the two runs, so each pass commits it.
  let edition = 1;
  await using upstream = await new HttpServer(
    site(['/report'], (path, response) => {
      response
        .writeHead(200, { 'content-type': 'text/html' })
        .end(article(`${path} edition ${edition}`));
    }),
  ).serve(new TcpEndpoint());
  await using data = await new Sqlite().database();
  const source = new WebSource({
    cachePath: join(cache.path, 'web-http.sqlite'),
    streams: [
      {
        stream: new WebStream({
          name: 'articles',
          primaryKey: ['pageUrl'],
          readers: [new ListingReader()],
          revisit: new AlwaysRevisit(),
          extractor: new ArticleExtractor(),
        }),
        inputs: [`${upstream.origin}/feed.xml`],
      },
    ],
  });
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [await connection('web', source, ['articles'], data.path)],
    admission: new SemaphoreSlim(1),
  });

  const handedOff: CrawlHandedOff[] = [];
  const extracted: PageExtracted[] = [];
  const hear = (message: unknown) => {
    if (message instanceof CrawlHandedOff) handedOff.push(message);
    if (message instanceof PageExtracted) extracted.push(message);
  };
  crawlChannels.handOff.subscribe(hear);
  pageChannels.extract.subscribe(hear);

  try {
    await pipeline.run();
    edition = 2;
    await pipeline.run();
  } finally {
    crawlChannels.handOff.unsubscribe(hear);
    pageChannels.extract.unsubscribe(hear);
  }

  const metrics = await telemetry.metrics();
  const metric = (name: string) =>
    metrics.find(({ descriptor }) => descriptor.name === name);
  // How many, and their sum in seconds, as the SDK adds them up.
  const total = (milliseconds: readonly number[]) => [
    milliseconds.length,
    milliseconds.reduce((sum, duration) => sum + duration / 1000, 0),
  ];
  const handOffs = metric('elt.crawl.handoff.duration');
  assert.ok(handOffs?.dataPointType === DataPointType.HISTOGRAM);
  assert.equal(handOffs.descriptor.unit, 's');
  // Each pass hands out the feed as progress and the article as a page.
  assert.deepEqual(
    sorted(
      handOffs.dataPoints.map(({ attributes, value }) => [
        attributes['elt.crawl.handoff.kind'],
        value.count,
        value.sum,
      ]),
    ),
    sorted(
      ['page', 'progress'].map((kind) => [
        kind,
        ...total(
          handedOff
            .filter((message) => message.kind === kind)
            .map(({ duration }) => duration),
        ),
      ]),
    ),
  );
  assert.equal(handedOff.length, 4);
  // A page's extraction is its reading and its extracting.
  const extractions = metric('elt.web.extract.duration');
  assert.ok(extractions?.dataPointType === DataPointType.HISTOGRAM);
  assert.equal(extractions.descriptor.unit, 's');
  assert.deepEqual(
    extractions.dataPoints.map(({ attributes, value }) => [
      attributes,
      value.count,
      value.sum,
    ]),
    [
      [
        { 'elt.stream': 'articles' },
        ...total(
          extracted.map(
            ({ read, extracted }) => read + (extracted?.duration ?? 0),
          ),
        ),
      ],
    ],
  );
  assert.equal(extracted.length, 2);
  assert.deepEqual(
    metric('elt.copy.records.committed')?.dataPoints.map(
      ({ attributes, value }) => [attributes, value],
    ),
    [[{ 'elt.connection': 'web', 'elt.stream': 'articles' }, 2]],
  );
});

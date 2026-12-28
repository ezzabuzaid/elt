// This file holds one test alone, so that no EltInstrumentation of another test
// is in its process.
import assert from 'node:assert/strict';
import { test } from 'node:test';

import { context } from '@opentelemetry/api';
import { AsyncLocalStorageContextManager } from '@opentelemetry/context-async-hooks';
import { registerInstrumentations } from '@opentelemetry/instrumentation';
import {
  InMemorySpanExporter,
  SimpleSpanProcessor,
  TracerProvider,
} from '@opentelemetry/sdk-trace';
import { TcpEndpoint } from '@zukhruf/net';
import { HttpServer } from '@zukhruf/net/http';
import got from 'got';

import { ListingReader, OnceRevisit, Origins } from '@eltjs/sdk-web-crawler';
import { InstantClock } from '@eltjs/sdk-web-crawler/testing';

import { WebInstrumentation } from './web-instrumentation.ts';

test('with no instrumentation of the pass, a crawl in an active span of the host is its child, and one with none active is a root', async (t) => {
  const exported = new InMemorySpanExporter();
  await using sdk = new AsyncDisposableStack();
  const tracerProvider = new TracerProvider({
    spanProcessors: [new SimpleSpanProcessor({ exporter: exported })],
  });
  sdk.defer(() => tracerProvider.shutdown());
  context.setGlobalContextManager(new AsyncLocalStorageContextManager());
  sdk.defer(() => context.disable());
  sdk.defer(
    registerInstrumentations({
      instrumentations: [new WebInstrumentation(globalThis)],
      tracerProvider,
    }),
  );
  await using upstream = await new HttpServer((_request, response) => {
    response.writeHead(404).end();
  }).serve(new TcpEndpoint());
  const crawl = async (path: string) => {
    const crawler = new Origins(got, null, new InstantClock(Date)).crawler(
      got,
      [new ListingReader()],
      new OnceRevisit(),
    );
    const entries = crawler.crawl([`${upstream.origin}${path}`], null, {
      signal: t.signal,
    });
    await Array.fromAsync(entries);
  };

  await tracerProvider
    .getTracer('host')
    .startActiveSpan('work', async (span) => {
      await crawl('/within');
      span.end();
    });
  await crawl('/alone');

  const spans = exported.getFinishedSpans();
  const work = spans.find(({ name }) => name === 'work')?.spanContext();
  assert.ok(work);
  assert.deepEqual(
    spans
      .filter(({ name }) => name === 'elt.crawl')
      .map((span) => [
        span.attributes['elt.crawl.starts'],
        span.parentSpanContext?.spanId,
        span.spanContext().traceId === work.traceId,
      ]),
    [
      [[`${upstream.origin}/within`], work.spanId, true],
      [[`${upstream.origin}/alone`], undefined, false],
    ],
  );
});

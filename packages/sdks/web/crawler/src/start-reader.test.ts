import assert from 'node:assert/strict';
import { test } from 'node:test';

import { TestClock } from '@zukhruf/testing/clock';
import { Msw } from '@zukhruf/testing/msw';
import got from 'got';
import { type HttpHandler, HttpResponse, http } from 'msw';

import {
  AdaptiveRevisit,
  type Crawl,
  type CrawlFailure,
  type CrawledPage,
  Origins,
  StartReader,
} from './index.ts';

const start = Date.UTC(2026, 0, 1);

// Got retries no network error, so a test's failure is its first answer.
const noRetries = got.extend({ retry: { limit: 0 } });

// Synthetic upstream sites make the requests reproducible offline. They have
// no robots.txt, so the requests they record are the crawl's own downloads.
function mockWeb(...handlers: HttpHandler[]) {
  return new Msw().intercept(
    http.get('*/robots.txt', () => new HttpResponse(null, { status: 404 })),
    ...handlers,
  );
}

function pathOf(url: string) {
  const { pathname, search } = new URL(url);
  return pathname + search;
}

async function pages(crawl: Crawl) {
  const entries: (CrawledPage | CrawlFailure)[] = [];
  for await (const entry of crawl)
    if (!('progress' in entry) && !('deferred' in entry) && !('gone' in entry))
      entries.push(entry);
  return entries.map((entry) => {
    if ('error' in entry) throw entry.error;
    return { url: pathOf(entry.url), listingUrl: pathOf(entry.listingUrl) };
  });
}

// A home page whose menu links every category, as a marketplace's does.
function marketplace(requests: string[]) {
  return http.get('https://site.test/*', ({ request }) => {
    const path = pathOf(request.url);
    requests.push(path);
    if (path === '/en')
      return HttpResponse.html(
        '<nav><a href="/en/cars">Cars</a></nav><main><a href="/en/cars/motorcycles">Motorcycles</a><a href="/en/property">Property</a></main>',
      );
    if (path === '/ar')
      return HttpResponse.html('<main><a href="/ar/cars">سيارات</a></main>');
    return HttpResponse.html('<p>A category.</p>');
  });
}

test('a crawl that only reads its starting pages requests none of the pages they link', async (t) => {
  const requests: string[] = [];
  await using _server = mockWeb(marketplace(requests));
  await using clock = new TestClock(t, start);

  const handed = await clock.until(
    pages(
      new Origins(noRetries, null, clock)
        .crawler(noRetries, [new StartReader()], new AdaptiveRevisit())
        .crawl(['https://site.test/en'], null, {
          signal: t.signal,
        }),
    ),
  );

  assert.deepEqual(
    handed.map(({ url }) => url),
    ['/en'],
  );
  assert.deepEqual(
    requests.filter((path) => path !== '/en'),
    [],
  );
});

test('each starting page is handed back as a page of its own provenance', async (t) => {
  const requests: string[] = [];
  await using _server = mockWeb(marketplace(requests));
  await using clock = new TestClock(t, start);

  const handed = await clock.until(
    pages(
      new Origins(noRetries, null, clock)
        .crawler(noRetries, [new StartReader()], new AdaptiveRevisit())
        .crawl(['https://site.test/en', 'https://site.test/ar'], null, {
          signal: t.signal,
        }),
    ),
  );

  assert.deepEqual(
    handed.toSorted((a, b) => a.url.localeCompare(b.url)),
    [
      { url: '/ar', listingUrl: '/ar' },
      { url: '/en', listingUrl: '/en' },
    ],
  );
});

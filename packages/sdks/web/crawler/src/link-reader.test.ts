import assert from 'node:assert/strict';

import { TcpEndpoint } from '@zukhruf/net';
import { HttpServer } from '@zukhruf/net/http';
import { test } from '@zukhruf/parameterized-test';
import { TestClock } from '@zukhruf/testing/clock';
import { Msw } from '@zukhruf/testing/msw';
import got from 'got';
import { type HttpHandler, HttpResponse, http } from 'msw';

import {
  AdaptiveRevisit,
  ArchiveReader,
  type Crawl,
  type CrawlFailure,
  type CrawledPage,
  LinkReader,
  ListingReader,
  Origins,
  PaginationReader,
} from './index.ts';

const start = Date.UTC(2026, 0, 1);

// Got retries no network error, so a test's failure is its first answer.
const noRetries = got.extend({ retry: { limit: 0 } });

// Synthetic upstream sites make link graphs reproducible offline.
// They have no robots.txt, so the requests they record are the crawl's pages and listings.
function mockWeb(...handlers: HttpHandler[]) {
  return new Msw().intercept(
    http.get('*/robots.txt', () => new HttpResponse(null, { status: 404 })),
    ...handlers,
  );
}

function pathOf(entry: CrawledPage | CrawlFailure) {
  if ('error' in entry) throw entry.error;
  return new URL(entry.url).pathname;
}

// Progress entries only mark URLs read for the readers; these tests assert pages and failures.
async function results(crawl: Crawl) {
  const entries: (CrawledPage | CrawlFailure)[] = [];
  for await (const entry of crawl)
    if (!('progress' in entry) && !('deferred' in entry) && !('gone' in entry))
      entries.push(entry);
  return entries;
}

void test.each(
  [
    [{ maxDepth: 0, maxPages: 100 }, ['/a', '/b']],
    [{ maxDepth: 3, maxPages: 0 }, ['/a', '/b']],
    [{ maxDepth: 3, maxPages: 1 }, ['/a', '/b', '/a/child']],
    [{ maxDepth: 1, maxPages: 100 }, ['/a', '/b', '/a/child', '/b/child']],
  ] satisfies [{ maxDepth: number; maxPages: number }, string[]][],
  ([limits, paths]) =>
    test(`depth and page limits ${JSON.stringify(limits)} bound which pages contribute links, while every found page is handed back`, async (t) => {
      const requests: string[] = [];
      await using _server = mockWeb(
        http.get('https://site.test/*', ({ request }) => {
          const path = new URL(request.url).pathname;
          requests.push(path);
          if (path === '/')
            return HttpResponse.html('<a href="/a">A</a><a href="/b">B</a>');
          return HttpResponse.html(`<a href="${path}/child">Child</a>`);
        }),
      );
      await using clock = new TestClock(t, start);
      const pages = await clock.until(
        results(
          new Origins(got, null, clock)
            .crawler(got, [new LinkReader(limits)], new AdaptiveRevisit())
            .crawl(['https://site.test/'], null, {
              signal: t.signal,
            }),
        ),
      );
      assert.deepEqual(pages.map(pathOf), paths, JSON.stringify(limits));
      assert.deepEqual(requests, ['/', ...paths], JSON.stringify(limits));
    }),
);

void test.each([-1, 0.5, NaN, Infinity, Number.MAX_SAFE_INTEGER + 1], (value) =>
  test(`the invalid link limit ${value} fails on construction`, () => {
    assert.throws(
      () => new LinkReader({ maxDepth: value, maxPages: 1 }),
      RangeError,
    );
    assert.throws(
      () => new LinkReader({ maxDepth: 1, maxPages: value }),
      RangeError,
    );
  }),
);

test('Markdown pages contribute their links on the starting origin', async (t) => {
  const requests: string[] = [];
  await using _server = mockWeb(
    http.get('https://site.test/*', ({ request }) => {
      const path = new URL(request.url).pathname;
      requests.push(path);
      const markdown = (body: string) =>
        new HttpResponse(body, {
          headers: { 'content-type': 'text/markdown; charset=utf-8' },
        });
      if (path === '/')
        return markdown(
          '# Docs\n\n[Guide](/guide.md) and [Elsewhere](https://other.test/x)\n',
        );
      if (path === '/guide.md')
        return markdown('See [the deeper page](deeper.md).\n');
      return markdown('# Deeper\n');
    }),
  );
  await using clock = new TestClock(t, start);
  const pages = await clock.until(
    results(
      new Origins(got, null, clock)
        .crawler(
          got,
          [new LinkReader({ maxDepth: 2, maxPages: 100 })],
          new AdaptiveRevisit(),
        )
        .crawl(['https://site.test/'], null, {
          signal: t.signal,
        }),
    ),
  );
  assert.deepEqual(pages.map(pathOf), ['/guide.md', '/deeper.md']);
  assert.deepEqual(requests, ['/', '/guide.md', '/deeper.md']);
});

test('feed-only starts do not turn their articles into new link roots', async (t) => {
  const requests: string[] = [];
  await using upstream = await new HttpServer((request, response) => {
    assert.ok(request.url);
    requests.push(request.url);
    if (request.url === '/robots.txt') response.writeHead(404).end();
    else if (request.url === '/feed')
      response
        .writeHead(200, { 'content-type': 'application/rss+xml' })
        .end(
          '<rss><channel><item><link>/article</link></item></channel></rss>',
        );
    else
      response
        .writeHead(200, { 'content-type': 'text/html' })
        .end('<a href="/unrelated">More</a>');
  }).serve(new TcpEndpoint());
  await using clock = new TestClock(t, start);
  const pages = await clock.until(
    results(
      new Origins(got, null, clock)
        .crawler(
          got,
          [
            new ListingReader(),
            new ArchiveReader(),
            new PaginationReader(),
            new LinkReader({ maxDepth: 3, maxPages: 100 }),
          ],
          new AdaptiveRevisit(),
        )
        .crawl([`${upstream.origin}/feed`], null, {
          signal: t.signal,
        }),
    ),
  );
  assert.deepEqual(pages.map(pathOf), ['/article']);
  assert.deepEqual(requests, ['/robots.txt', '/feed', '/article']);
});

test('archive pages contribute their links, and declarations with non-HTTP URLs are ignored', async (t) => {
  await using upstream = await new HttpServer((request, response) => {
    if (request.url === '/')
      response
        .writeHead(200, { 'content-type': 'text/html' })
        .end('<a href="/archive/">Archive</a>');
    else if (request.url === '/archive/')
      response
        .writeHead(200, { 'content-type': 'text/html' })
        .end(
          '<link rel="sitemap" href="ftp://example.test/map"><a href="/article">Article</a>',
        );
    else if (request.url === '/article')
      response
        .writeHead(200, { 'content-type': 'text/html' })
        .end('<p>An article.</p>');
    else response.writeHead(404).end();
  }).serve(new TcpEndpoint());
  await using clock = new TestClock(t, start);
  const pages = await clock.until(
    results(
      new Origins(noRetries, null, clock)
        .crawler(
          noRetries,
          [
            new ListingReader(),
            new ArchiveReader(),
            new PaginationReader(),
            new LinkReader({ maxDepth: 3, maxPages: 100 }),
          ],
          new AdaptiveRevisit(),
        )
        .crawl([upstream.origin], null, { signal: t.signal }),
    ),
  );
  assert.deepEqual(pages.map(pathOf), ['/archive/', '/article']);
});

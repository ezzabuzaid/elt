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
  StartReader,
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

// A docs site whose sitemap lists the paths given, and whose pages answer in
// Markdown: each path with the links given, or the redirect to the path given.
// The home page is an HTML page with no links, so the crawl reads the sitemap
// of its origin.
function docsSite(
  requests: string[],
  listed: readonly string[],
  pages: Readonly<Partial<Record<string, readonly string[] | string>>>,
) {
  return mockWeb(
    http.get('https://site.test/sitemap.xml', () =>
      HttpResponse.xml(
        `<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">${listed.map((path) => `<url><loc>https://site.test${path}</loc></url>`).join('')}</urlset>`,
      ),
    ),
    http.get('https://site.test/*', ({ request }) => {
      const path = new URL(request.url).pathname;
      requests.push(path);
      if (path === '/') return HttpResponse.html('<p>Docs</p>');
      const page = pages[path];
      if (page === undefined) return new HttpResponse(null, { status: 404 });
      if (typeof page === 'string')
        return new HttpResponse(null, {
          status: 301,
          headers: { location: page },
        });
      return new HttpResponse(
        page.map((link) => `[${link}](${link})\n`).join(''),
        { headers: { 'content-type': 'text/markdown' } },
      );
    }),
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

void test.each(
  [
    {
      name: 'the sitemap lists each page',
      listed: ['/docs/a', '/docs/b'],
      pages: {
        '/docs/a': ['/docs/b.md', '/docs/b/index.md'],
        '/docs/b': ['/docs/a.md'],
      },
      requested: ['/', '/docs/a', '/docs/b'],
      handed: ['/docs/a', '/docs/b'],
    },
    {
      name: 'the sitemap lists each page with a trailing slash, which redirects, and a link names index.md',
      listed: ['/docs/a/', '/docs/b/'],
      pages: {
        '/docs/a/': '/docs/a',
        '/docs/b/': '/docs/b',
        '/docs/a': ['/docs/b/index.md', '/docs/b.md'],
        '/docs/b': ['/docs/a.md'],
      },
      requested: ['/', '/docs/a/', '/docs/b/', '/docs/a', '/docs/b'],
      handed: ['/docs/a', '/docs/b'],
    },
    {
      name: 'only a link names the page, after the link to page.md',
      listed: ['/docs'],
      pages: { '/docs': ['/docs/a.md', '/docs/a'], '/docs/a': [] },
      requested: ['/', '/docs', '/docs/a'],
      handed: ['/docs', '/docs/a'],
    },
    {
      name: 'the sitemap lists the pages as page/ and page/index',
      listed: ['/docs/a', '/docs/b/', '/docs/c/index'],
      pages: {
        '/docs/a': ['/docs/b.md', '/docs/c/index.md'],
        '/docs/b/': [],
        '/docs/c/index': [],
      },
      requested: ['/', '/docs/a', '/docs/b/', '/docs/c/index'],
      handed: ['/docs/a', '/docs/b/', '/docs/c/index'],
    },
    {
      name: 'include selects neither address and LinkReader reads the page',
      listed: ['/docs/a'],
      pages: { '/docs/a': ['/docs/b', '/docs/b.md'], '/docs/b': [] },
      include: '/docs/a',
      requested: ['/', '/docs/a', '/docs/b'],
      handed: ['/docs/a'],
    },
  ],
  ({ name, listed, pages, include = '/*', requested, handed }) =>
    test(`a page.md that a Markdown page links is the page that the crawl knows, so the page is requested and handed back once, when ${name}`, async (t) => {
      const requests: string[] = [];
      await using _server = docsSite(requests, listed, pages);
      await using clock = new TestClock(t, start);
      const entries = await clock.until(
        results(
          new Origins(got, null, clock)
            .crawler(
              got,
              [
                new ListingReader(),
                new LinkReader({ maxDepth: 3, maxPages: 100 }),
              ],
              new AdaptiveRevisit(),
            )
            .crawl(['https://site.test/'], null, {
              signal: t.signal,
              include: [new URLPattern({ pathname: include })],
            }),
        ),
      );
      assert.deepEqual(entries.map(pathOf), handed);
      assert.deepEqual(requests, requested);
    }),
);

void test.each(
  [
    {
      name: 'nothing names the page without .md',
      listed: ['/docs/a'],
      pages: { '/docs/a': ['/docs/only.md'], '/docs/only.md': [] },
      handed: ['/docs/a', '/docs/only.md'],
    },
    {
      name: 'the sitemap lists page.md too',
      listed: ['/docs/a', '/docs/b', '/docs/b.md'],
      pages: { '/docs/a': ['/docs/b.md'], '/docs/b': [], '/docs/b.md': [] },
      handed: ['/docs/a', '/docs/b', '/docs/b.md'],
    },
    {
      name: 'the page redirects to page.md',
      listed: ['/docs/b', '/docs/a'],
      pages: {
        '/docs/a': ['/docs/b.md'],
        '/docs/b': '/docs/b.md',
        '/docs/b.md': [],
      },
      handed: ['/docs/a', '/docs/b.md'],
    },
    {
      name: 'page.md redirects to another page before a link names the page',
      listed: ['/docs'],
      pages: {
        '/docs': ['/docs/b.md', '/docs/a'],
        '/docs/b.md': '/docs/moved',
        '/docs/a': ['/docs/b'],
        '/docs/b': [],
        '/docs/moved': [],
      },
      handed: ['/docs', '/docs/a', '/docs/moved', '/docs/b'],
    },
    {
      name: 'include selects page.md and not the page',
      listed: ['/docs/a'],
      pages: {
        '/docs/a': ['/docs/b.md', '/docs/b'],
        '/docs/b': [],
        '/docs/b.md': [],
      },
      include: '/docs/(a|.*\\.md)',
      handed: ['/docs/a', '/docs/b.md'],
    },
  ],
  ({ name, listed, pages, include = '/*', handed }) =>
    test(`a page.md that a Markdown page links is a page of its own when ${name}`, async (t) => {
      await using _server = docsSite([], listed, pages);
      await using clock = new TestClock(t, start);
      const entries = await clock.until(
        results(
          new Origins(got, null, clock)
            .crawler(
              got,
              [
                new ListingReader(),
                new LinkReader({ maxDepth: 3, maxPages: 100 }),
              ],
              new AdaptiveRevisit(),
            )
            .crawl(['https://site.test/'], null, {
              signal: t.signal,
              include: [new URLPattern({ pathname: include })],
            }),
        ),
      );
      assert.deepEqual(entries.map(pathOf), handed);
    }),
);

test('a page.md that an HTML page links is followed, also when the crawl knows the page', async (t) => {
  await using _server = mockWeb(
    http.get('https://site.test/', () =>
      HttpResponse.html('<a href="/docs/b">B</a><a href="/docs/b.md">B</a>'),
    ),
    http.get('https://site.test/docs/*', () => HttpResponse.html('<p>B</p>')),
  );
  await using clock = new TestClock(t, start);
  const entries = await clock.until(
    results(
      new Origins(got, null, clock)
        .crawler(
          got,
          [new LinkReader({ maxDepth: 3, maxPages: 100 })],
          new AdaptiveRevisit(),
        )
        .crawl(['https://site.test/'], null, { signal: t.signal }),
    ),
  );
  assert.deepEqual(entries.map(pathOf), ['/docs/b', '/docs/b.md']);
});

test('a page.md that a Markdown page and then an HTML page link is followed', async (t) => {
  await using _server = mockWeb(
    http.get('https://site.test/', () =>
      HttpResponse.html(
        '<a href="/docs/a">A</a><a href="/docs/c">C</a><a href="/docs/b">B</a>',
      ),
    ),
    http.get(
      'https://site.test/docs/a',
      () =>
        new HttpResponse('[B](/docs/b.md)', {
          headers: { 'content-type': 'text/markdown' },
        }),
    ),
    http.get('https://site.test/docs/*', () =>
      HttpResponse.html('<a href="/docs/b.md">B</a>'),
    ),
  );
  await using clock = new TestClock(t, start);
  const entries = await clock.until(
    results(
      new Origins(got, null, clock)
        .crawler(
          got,
          [new LinkReader({ maxDepth: 3, maxPages: 100 })],
          new AdaptiveRevisit(),
        )
        .crawl(['https://site.test/'], null, { signal: t.signal }),
    ),
  );
  assert.deepEqual(entries.map(pathOf), [
    '/docs/a',
    '/docs/c',
    '/docs/b',
    '/docs/b.md',
  ]);
});

test('a page.md on another origin than the Markdown page that links it is a page of its own', async (t) => {
  await using _server = mockWeb(
    http.get('https://site.test/', () =>
      HttpResponse.html('<a href="https://docs.test/a">A</a>'),
    ),
    http.get(
      'https://docs.test/a',
      () =>
        new HttpResponse('[B](https://raw.test/b) [B](https://raw.test/b.md)', {
          headers: { 'content-type': 'text/markdown' },
        }),
    ),
    http.get('https://raw.test/*', () => HttpResponse.html('<p>B</p>')),
  );
  await using clock = new TestClock(t, start);
  const entries = await clock.until(
    results(
      new Origins(got, null, clock)
        .crawler(
          got,
          [
            new PaginationReader({ strategy: 'all' }),
            new LinkReader({ maxDepth: 3, maxPages: 100 }),
          ],
          new AdaptiveRevisit(),
        )
        .crawl(['https://site.test/'], null, {
          signal: t.signal,
          expand: [new URLPattern({ hostname: 'raw.test' })],
        }),
    ),
  );
  assert.deepEqual(entries.map(pathOf), ['/a', '/b', '/b.md']);
});

void test.each(
  [
    {
      name: 'handed back once when StartReader hands it back',
      readers: [new StartReader()],
      handed: ['/docs'],
    },
    {
      name: 'handed back as page.md when no reader finds it as a page',
      readers: [],
      handed: ['/docs.md'],
    },
  ],
  ({ name, readers, handed }) =>
    test(`a Markdown starting page that links itself as page.md is ${name}`, async (t) => {
      await using _server = docsSite([], [], {
        '/docs': ['/docs.md'],
        '/docs.md': [],
      });
      await using clock = new TestClock(t, start);
      const entries = await clock.until(
        results(
          new Origins(got, null, clock)
            .crawler(
              got,
              [...readers, new LinkReader({ maxDepth: 3, maxPages: 100 })],
              new AdaptiveRevisit(),
            )
            .crawl(['https://site.test/docs'], null, { signal: t.signal }),
        ),
      );
      assert.deepEqual(entries.map(pathOf), handed);
    }),
);

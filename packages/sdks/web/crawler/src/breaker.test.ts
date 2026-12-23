import assert from 'node:assert/strict';
import { test } from 'node:test';

import { TestClock } from '@zukhruf/testing/clock';
import { Msw } from '@zukhruf/testing/msw';
import got from 'got';
import { HttpResponse, http } from 'msw';

import {
  AdaptiveRevisit,
  type Crawl,
  LinkReader,
  ListingReader,
  Origins,
  type SavedCrawl,
  applySnapshot,
  hour,
} from './index.ts';

// Got retries no network error, so a test's failure is its first answer.
const noRetries = got.extend({ retry: { limit: 0 } });

// Synthetic upstream sites make a block reproducible offline.

// The host and path of a URL, so requests to two origins read apart.
function where(url: string) {
  const { host, pathname } = new URL(url);
  return host + pathname;
}

// The page requests, without the sitemaps and robots.txt files the crawl reads.
function pagesOf(requests: readonly string[]) {
  return requests.filter(
    (at) => !at.endsWith('/sitemap.xml') && !at.endsWith('/robots.txt'),
  );
}

// A sitemap on site.test lists /a, /b and /c, and one on other.test lists /x.
// The blocked path answers with the block; every other page is an article.
function sites(
  requests: string[],
  block: { path: string; status: number; headers?: Record<string, string> },
) {
  return http.get('https://*.test/*', ({ request }) => {
    const at = where(request.url);
    requests.push(at);
    const { origin, pathname } = new URL(request.url);
    if (pathname === '/robots.txt')
      return new HttpResponse(null, { status: 404 });
    if (pathname === '/sitemap.xml')
      return HttpResponse.xml(
        `<?xml version="1.0" encoding="UTF-8"?><urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">${(origin === 'https://site.test' ? ['/a', '/b', '/c'] : ['/x']).map((path) => `<url><loc>${origin}${path}</loc></url>`).join('')}</urlset>`,
      );
    if (at === block.path)
      return new HttpResponse(null, {
        status: block.status,
        headers: block.headers,
      });
    return HttpResponse.html(`<p>${pathname}</p>`);
  });
}

const starts = [
  'https://site.test/sitemap.xml',
  'https://other.test/sitemap.xml',
];

// A crawler of one read: the origins' records start from the memento of the last read.
function crawler(origins: Origins) {
  return origins.crawler(
    noRetries,
    [new ListingReader()],
    new AdaptiveRevisit(),
  );
}

// One crawl to its end: what it handed out by kind, when it is due, whether
// it is complete, and what its host keeps after it, from what it kept before.
async function crawled(crawl: Crawl, before: SavedCrawl | null = null) {
  const pages: string[] = [];
  const deferred: string[] = [];
  const failures: { url: string; message: string }[] = [];
  for await (const entry of crawl)
    if ('response' in entry) pages.push(where(entry.url));
    else if ('deferred' in entry) deferred.push(where(entry.deferred.url));
    else if ('error' in entry)
      failures.push({ url: where(entry.url), message: entry.error.message });
  return {
    pages,
    deferred,
    failures,
    nextDue: crawl.nextDue(),
    complete: crawl.complete,
    kept: applySnapshot(before, crawl.snapshot()),
  };
}

test('a 429 with Retry-After stops requests to its origin, reports the block once and makes the crawl due when the block ends', async (t) => {
  const requests: string[] = [];
  await using server = new Msw().intercept(
    sites(requests, {
      path: 'site.test/b',
      status: 429,
      headers: { 'retry-after': '120' },
    }),
  );
  // The 429 answers the fourth request to site.test, three delays of one second
  // after the start of the crawl, so it comes at the wall time 0.
  await using clock = new TestClock(t, -3000);

  const first = await clock.until(
    crawled(
      crawler(new Origins(noRetries, null, clock)).crawl(starts, null, {
        signal: t.signal,
      }),
    ),
  );
  const firstRequests = pagesOf(requests.splice(0));
  // A read after the block, when /b answers, starts with no record of the
  // origins: it requests what the block left in the frontier.
  server.server.use(
    http.get('https://site.test/b', () => HttpResponse.html('<p>/b</p>')),
  );
  const resumed = await clock.until(
    crawled(
      crawler(new Origins(noRetries, null, clock)).crawl(starts, first.kept, {
        signal: t.signal,
      }),
      first.kept,
    ),
  );

  // The origins take turns.
  assert.deepEqual(firstRequests, [
    'site.test/a',
    'other.test/x',
    'site.test/b',
  ]);
  assert.deepEqual(first.pages, ['site.test/a', 'other.test/x']);
  assert.equal(first.failures.length, 1);
  assert.equal(first.failures[0]?.url, 'site.test/b');
  assert.match(
    first.failures[0]?.message ?? '',
    /https:\/\/site\.test.*429.*1970-01-01T00:02:00\.000Z/,
  );
  assert.deepEqual(first.deferred, []);
  assert.equal(first.nextDue, 120_000);
  assert.equal(first.complete, false);
  assert.deepEqual(resumed.pages, ['site.test/b', 'site.test/c']);
});

test('a crawl resumed before its block ends requests nothing there, and one resumed after requests the rest and completes', async (t) => {
  const requests: string[] = [];
  let blocking = true;
  await using _server = new Msw().intercept(
    http.get('https://site.test/b', ({ request }) => {
      if (!blocking) return undefined;
      requests.push(where(request.url));
      return new HttpResponse(null, {
        status: 429,
        headers: { 'retry-after': '120' },
      });
    }),
    sites(requests, { path: '', status: 200 }),
  );
  // The 429 answers the fourth request to site.test, three delays of one second
  // after the start of the crawl, so it comes at the wall time 0.
  await using clock = new TestClock(t, -3000);
  // Each run is a read of its own, whose origins' records start from the last read's.
  const firstOrigins = new Origins(noRetries, null, clock);
  const first = await clock.until(
    crawled(crawler(firstOrigins).crawl(starts, null, { signal: t.signal })),
  );
  await clock.setSystemTime(60_000);
  requests.length = 0;

  const earlyOrigins = new Origins(noRetries, firstOrigins.snapshot(), clock);
  const early = await clock.until(
    crawled(
      crawler(earlyOrigins).crawl(starts, first.kept, { signal: t.signal }),
      first.kept,
    ),
  );
  const earlyRequests = requests.splice(0);
  await clock.setSystemTime(120_000);
  blocking = false;
  const late = await clock.until(
    crawled(
      crawler(new Origins(noRetries, earlyOrigins.snapshot(), clock)).crawl(
        starts,
        early.kept,
        { signal: t.signal },
      ),
      early.kept,
    ),
  );

  assert.deepEqual(earlyRequests, []);
  assert.deepEqual(early.failures, []);
  assert.equal(early.nextDue, 120_000);
  assert.equal(early.complete, false);
  // The origin's rules last 24 hours (RFC 9309 §2.4), so a later read does not read them again.
  assert.deepEqual(requests, ['site.test/b', 'site.test/c']);
  assert.deepEqual(late.pages, ['site.test/b', 'site.test/c']);
  assert.deepEqual(late.failures, []);
  assert.equal(late.complete, true);
});

test('three 403s in a row without Retry-After block their origin for an hour', async (t) => {
  const requests: string[] = [];
  await using _server = new Msw().intercept(
    http.get('https://site.test/*', ({ request }) => {
      const { pathname } = new URL(request.url);
      requests.push(pathname);
      if (pathname === '/robots.txt')
        return new HttpResponse(null, { status: 404 });
      if (pathname === '/sitemap.xml')
        return HttpResponse.xml(
          `<?xml version="1.0" encoding="UTF-8"?><urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">${['/a', '/b', '/c', '/d'].map((path) => `<url><loc>https://site.test${path}</loc></url>`).join('')}</urlset>`,
        );
      return new HttpResponse(null, { status: 403 });
    }),
  );
  // The third 403 answers the fifth request, four delays of one second after
  // the start of the crawl, so it comes at the wall time 0.
  await using clock = new TestClock(t, -4000);

  const first = await clock.until(
    crawled(
      crawler(new Origins(noRetries, null, clock)).crawl(
        ['https://site.test/sitemap.xml'],
        null,
        { signal: t.signal },
      ),
    ),
  );

  assert.deepEqual(requests, ['/robots.txt', '/sitemap.xml', '/a', '/b', '/c']);
  assert.equal(first.failures.length, 3);
  assert.match(
    first.failures[2]?.message ?? '',
    /https:\/\/site\.test.*403.*1970-01-01T01:00:00\.000Z/,
  );
  assert.equal(first.nextDue, hour);
});

test('a single 403 is a failure of its page, not a block, so the rest of its origin still downloads', async (t) => {
  const requests: string[] = [];
  await using _server = new Msw().intercept(
    sites(requests, { path: 'site.test/a', status: 403 }),
  );
  await using clock = new TestClock(t, 0);

  const first = await clock.until(
    crawled(
      crawler(new Origins(noRetries, null, clock)).crawl(starts, null, {
        signal: t.signal,
      }),
    ),
  );

  // The origins take turns.
  assert.deepEqual(pagesOf(requests), [
    'site.test/a',
    'other.test/x',
    'site.test/b',
    'site.test/c',
  ]);
  assert.equal(first.failures.length, 1);
  assert.doesNotMatch(
    first.failures[0]?.message ?? '',
    /requests nothing there/,
  );
  assert.equal(first.complete, true);
});

test('a 429 with an HTTP-date Retry-After blocks its origin until that date', async (t) => {
  const requests: string[] = [];
  await using _server = new Msw().intercept(
    sites(requests, {
      path: 'site.test/a',
      status: 429,
      headers: { 'retry-after': new Date(300_000).toUTCString() },
    }),
  );
  await using clock = new TestClock(t, 0);

  const first = await clock.until(
    crawled(
      crawler(new Origins(noRetries, null, clock)).crawl(starts, null, {
        signal: t.signal,
      }),
    ),
  );

  assert.equal(first.nextDue, 300_000);
  assert.deepEqual(pagesOf(requests), ['site.test/a', 'other.test/x']);
});

test('a block reached through a redirect stops requests to the origin that answered, and not to the origin that redirected', async (t) => {
  const requests: string[] = [];
  await using server = new Msw().intercept(
    http.get('http://site.test/*', ({ request }) => {
      requests.push(request.url);
      const { pathname } = new URL(request.url);
      if (pathname === '/robots.txt')
        return new HttpResponse(null, { status: 404 });
      if (pathname === '/sitemap.xml')
        return HttpResponse.xml(
          `<?xml version="1.0" encoding="UTF-8"?><urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">${['/a', '/b'].map((path) => `<url><loc>http://site.test${path}</loc></url>`).join('')}</urlset>`,
        );
      return new HttpResponse(null, {
        status: 301,
        headers: { location: `https://site.test${pathname}` },
      });
    }),
    http.get('https://site.test/*', ({ request }) => {
      requests.push(request.url);
      if (new URL(request.url).pathname === '/robots.txt')
        return new HttpResponse(null, { status: 404 });
      return new HttpResponse(null, {
        status: 429,
        headers: { 'retry-after': '120' },
      });
    }),
  );
  await using clock = new TestClock(t, 0);

  const first = await clock.until(
    crawled(
      crawler(new Origins(noRetries, null, clock)).crawl(
        ['http://site.test/sitemap.xml'],
        null,
        { signal: t.signal },
      ),
    ),
  );
  const firstRequests = requests.splice(0);
  // A read after the block, when https://site.test answers, starts with no
  // record of the origins: it requests what the block left in the frontier.
  server.server.use(
    http.get('https://site.test/*', ({ request }) => {
      requests.push(request.url);
      return new URL(request.url).pathname === '/robots.txt'
        ? new HttpResponse(null, { status: 404 })
        : HttpResponse.html('<p>page</p>');
    }),
  );
  await clock.until(
    crawled(
      crawler(new Origins(noRetries, null, clock)).crawl(
        ['http://site.test/sitemap.xml'],
        first.kept,
        { signal: t.signal },
      ),
      first.kept,
    ),
  );

  // Each redirect is a request of its own origin: https://site.test is
  // blocked, and http://site.test still answers.
  assert.deepEqual(firstRequests, [
    'http://site.test/robots.txt',
    'http://site.test/sitemap.xml',
    'http://site.test/a',
    'https://site.test/robots.txt',
    'https://site.test/a',
    'http://site.test/b',
  ]);
  assert.equal(first.failures.length, 1);
  assert.match(
    first.failures[0]?.message ?? '',
    /https:\/\/site\.test answered 429/,
  );
  // The redirect targets wait in the frontier until the block ends.
  assert.deepEqual(requests, [
    'https://site.test/robots.txt',
    'https://site.test/a',
    'https://site.test/b',
  ]);
});

test('a tolerated 404 opens no breaker, so the rest of its origin still downloads', async (t) => {
  const requests: string[] = [];
  await using _server = new Msw().intercept(
    http.get('https://site.test/*', ({ request }) => {
      requests.push(where(request.url));
      const { pathname } = new URL(request.url);
      if (pathname === '/')
        return HttpResponse.html(
          '<a href="/gone">Gone</a><a href="/b">B</a><a href="/after">After</a>',
        );
      if (pathname === '/gone' || pathname === '/robots.txt')
        return new HttpResponse(null, { status: 404 });
      return HttpResponse.html('<p>Page</p>');
    }),
  );
  await using clock = new TestClock(t, 0);

  const first = await clock.until(
    crawled(
      new Origins(noRetries, null, clock)
        .crawler(
          noRetries,
          [new LinkReader({ maxDepth: 1, maxPages: 100 })],
          new AdaptiveRevisit(),
        )
        .crawl(['https://site.test/'], null, { signal: t.signal }),
    ),
  );

  assert.deepEqual(requests, [
    'site.test/robots.txt',
    'site.test/',
    'site.test/gone',
    'site.test/b',
    'site.test/after',
  ]);
  assert.deepEqual(first.failures, []);
  assert.equal(first.complete, true);
});

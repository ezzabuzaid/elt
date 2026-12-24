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
  PaginationReader,
  applySnapshot,
} from './index.ts';

const start = Date.UTC(2026, 0, 1);

// Got retries no network error, so a test's failure is its first answer.
const noRetries = got.extend({ retry: { limit: 0 } });

// Synthetic upstream sites make robots.txt answers reproducible offline.

// A site whose sitemap lists /a, /private/b and /c, and whose robots.txt is the given answer.
function site(requests: string[], robots: () => Response) {
  return http.get('https://site.test/*', ({ request }) => {
    const { pathname } = new URL(request.url);
    requests.push(pathname);
    if (pathname === '/robots.txt') return robots();
    if (pathname === '/sitemap.xml')
      return HttpResponse.xml(
        `<?xml version="1.0" encoding="UTF-8"?><urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">${['/a', '/private/b', '/c'].map((path) => `<url><loc>https://site.test${path}</loc></url>`).join('')}</urlset>`,
      );
    return HttpResponse.html(`<p>${pathname}</p>`);
  });
}

function crawler(clock: TestClock, headers: Record<string, string> = {}) {
  const http = got.extend({ retry: { limit: 0 }, headers });
  return new Origins(http, null, clock).crawler(
    http,
    [new ListingReader()],
    new AdaptiveRevisit(),
  );
}

async function crawled(crawl: Crawl) {
  const pages: string[] = [];
  const failures: { url: string; message: string }[] = [];
  for await (const entry of crawl)
    if ('response' in entry) pages.push(new URL(entry.url).pathname);
    else if ('error' in entry)
      failures.push({
        url: new URL(entry.url).pathname,
        message: entry.error.message,
      });
  return {
    pages,
    failures,
    nextDue: crawl.nextDue(),
    complete: crawl.complete,
    kept: applySnapshot(null, crawl.snapshot()),
  };
}

const starts = ['https://site.test/sitemap.xml'];
test('a URL that robots.txt disallows is not requested, and the other pages are handed back', async (t) => {
  const requests: string[] = [];
  await using _server = new Msw().intercept(
    site(requests, () =>
      HttpResponse.text('User-agent: *\nDisallow: /private/\n'),
    ),
  );
  await using clock = new TestClock(t, start);

  const result = await clock.until(
    crawled(crawler(clock).crawl(starts, null, { signal: t.signal })),
  );

  assert.equal(requests[0], '/robots.txt');
  assert.ok(!requests.includes('/private/b'));
  assert.deepEqual(result.pages, ['/a', '/c']);
  assert.deepEqual(result.failures, []);
  assert.equal(result.complete, true);
});

test("one download of a starting page's robots.txt gives both its rules and its sitemaps", async (t) => {
  const requests: string[] = [];
  await using _server = new Msw().intercept(
    site(requests, () =>
      HttpResponse.text(
        'User-agent: *\nDisallow: /private/\nSitemap: https://site.test/sitemap.xml\n',
      ),
    ),
  );
  await using clock = new TestClock(t, start);

  const result = await clock.until(
    crawled(
      crawler(clock).crawl(['https://site.test/'], null, {
        signal: t.signal,
      }),
    ),
  );

  assert.deepEqual(result.pages.filter((page) => page !== '/').toSorted(), [
    '/a',
    '/c',
  ]);
  assert.equal(
    requests.filter((request) => request === '/robots.txt').length,
    1,
    requests.join(' '),
  );
});

test('a read whose rules an earlier read left downloads robots.txt once for its sitemaps', async (t) => {
  const requests: string[] = [];
  await using _server = new Msw().intercept(
    site(requests, () =>
      HttpResponse.text(
        'User-agent: *\nDisallow: /private/\nSitemap: https://site.test/sitemap.xml\n',
      ),
    ),
  );
  await using clock = new TestClock(t, start);
  const http = got.extend({ retry: { limit: 0 } });
  // An earlier read crawled the site, so its memento holds the rules.
  const earlier = new Origins(http, null, clock);
  const read = async () => {
    for await (const _ of earlier
      .crawler(http, [new ListingReader()], new AdaptiveRevisit())
      .crawl(['https://site.test/'], null, { signal: t.signal }));
  };
  await clock.until(read());
  requests.length = 0;

  const result = await clock.until(
    crawled(
      new Origins(http, earlier.snapshot(), clock)
        .crawler(http, [new ListingReader()], new AdaptiveRevisit())
        .crawl(['https://site.test/'], null, { signal: t.signal }),
    ),
  );

  assert.deepEqual(result.pages.filter((page) => page !== '/').toSorted(), [
    '/a',
    '/c',
  ]);
  assert.equal(
    requests.filter((request) => request === '/robots.txt').length,
    1,
    requests.join(' '),
  );
});

test('two crawls of one read on one website read its one robots.txt download', async (t) => {
  const requests: string[] = [];
  await using _server = new Msw().intercept(
    site(requests, () =>
      HttpResponse.text(
        'User-agent: *\nDisallow: /private/\nSitemap: https://site.test/sitemap.xml\n',
      ),
    ),
  );
  await using clock = new TestClock(t, start);
  const http = got.extend({ retry: { limit: 0 } });
  const origins = new Origins(http, null, clock);
  const crawl = (start: string) =>
    crawled(
      origins
        .crawler(http, [new ListingReader()], new AdaptiveRevisit())
        .crawl([start], null, { signal: t.signal }),
    );

  const [first, second] = await clock.until(
    Promise.all([crawl('https://site.test/'), crawl('https://site.test/home')]),
  );

  assert.deepEqual(
    [first, second].map((result) =>
      result.pages.filter((page) => !['/', '/home'].includes(page)).toSorted(),
    ),
    [
      ['/a', '/c'],
      ['/a', '/c'],
    ],
  );
  assert.equal(
    requests.filter((request) => request === '/robots.txt').length,
    1,
    requests.join(' '),
  );
});

test('rules for another user agent do not apply, and rules for the client user agent do', async (t) => {
  const robots = () =>
    HttpResponse.text(
      'User-agent: OtherBot\nDisallow: /a\n\nUser-agent: ExampleBot\nDisallow: /c\n',
    );
  const requests: string[] = [];
  await using _server = new Msw().intercept(site(requests, robots));
  await using clock = new TestClock(t, start);

  const result = await clock.until(
    crawled(
      crawler(clock, { 'user-agent': 'ExampleBot/1.0' }).crawl(starts, null, {
        signal: t.signal,
      }),
    ),
  );

  assert.ok(!requests.includes('/c'));
  assert.deepEqual(result.pages, ['/a', '/private/b']);
});

test('a robots.txt that answers 404 allows every URL', async (t) => {
  const requests: string[] = [];
  await using _server = new Msw().intercept(
    site(requests, () => new HttpResponse(null, { status: 404 })),
  );
  await using clock = new TestClock(t, start);

  const result = await clock.until(
    crawled(crawler(clock).crawl(starts, null, { signal: t.signal })),
  );

  assert.deepEqual(result.pages, ['/a', '/private/b', '/c']);
  assert.deepEqual(result.failures, []);
});

test('a robots.txt that answers 503 holds its origin until Retry-After, and the crawl ends unfinished', async (t) => {
  const requests: string[] = [];
  await using _server = new Msw().intercept(
    site(
      requests,
      () =>
        new HttpResponse(null, {
          status: 503,
          headers: { 'retry-after': '120' },
        }),
    ),
  );
  await using clock = new TestClock(t, 0);

  const result = await clock.until(
    crawled(crawler(clock).crawl(starts, null, { signal: t.signal })),
  );

  assert.deepEqual(requests, ['/robots.txt']);
  assert.deepEqual(result.pages, []);
  assert.equal(result.failures.length, 1);
  assert.match(result.failures[0]?.message ?? '', /robots\.txt.*503/);
  // The sitemap waits in the frontier: the crawl is unfinished until the block ends.
  assert.equal(result.complete, false);
  assert.equal(result.nextDue, 120_000);
});

test('a link that robots.txt disallows spends no LinkReader budget', async (t) => {
  const requests: string[] = [];
  await using _server = new Msw().intercept(
    http.get('https://site.test/*', ({ request }) => {
      const { pathname } = new URL(request.url);
      requests.push(pathname);
      if (pathname === '/robots.txt')
        return HttpResponse.text('User-agent: *\nDisallow: /private/\n');
      if (pathname === '/')
        return HttpResponse.html(
          '<a href="/private/a">A</a><a href="/b">B</a>',
        );
      return HttpResponse.html(`<p>${pathname}</p>`);
    }),
  );
  await using clock = new TestClock(t, start);

  // No page links /nothing, so a linked page downloads only when LinkReader admits it.
  await clock.until(
    crawled(
      new Origins(noRetries, null, clock)
        .crawler(
          noRetries,
          [new LinkReader({ maxDepth: 1, maxPages: 1 })],
          new AdaptiveRevisit(),
        )
        .crawl(['https://site.test/'], null, {
          ...{ signal: t.signal },
          include: [new URLPattern({ pathname: '/nothing' })],
        }),
    ),
  );

  assert.deepEqual(requests, ['/robots.txt', '/', '/b']);
});

test('a start that redirects to another origin spends no LinkReader budget on a link that robots.txt there disallows', async (t) => {
  const requests: string[] = [];
  await using _server = new Msw().intercept(
    http.get('https://a.test/*', ({ request }) => {
      const { pathname } = new URL(request.url);
      requests.push(`a.test${pathname}`);
      if (pathname === '/robots.txt')
        return new HttpResponse(null, { status: 404 });
      return new HttpResponse(null, {
        status: 301,
        headers: { location: 'https://b.test/' },
      });
    }),
    http.get('https://b.test/*', ({ request }) => {
      const { pathname } = new URL(request.url);
      requests.push(`b.test${pathname}`);
      if (pathname === '/robots.txt')
        return HttpResponse.text('User-agent: *\nDisallow: /private/\n');
      if (pathname === '/')
        return HttpResponse.html(
          '<a href="/private/a">A</a><a href="/b">B</a>',
        );
      return HttpResponse.html(`<p>${pathname}</p>`);
    }),
  );
  await using clock = new TestClock(t, start);

  // No page links /nothing, so a linked page downloads only when LinkReader admits it.
  await clock.until(
    crawled(
      new Origins(noRetries, null, clock)
        .crawler(
          noRetries,
          [new LinkReader({ maxDepth: 1, maxPages: 1 })],
          new AdaptiveRevisit(),
        )
        .crawl(['https://a.test/'], null, {
          ...{ signal: t.signal },
          include: [new URLPattern({ pathname: '/nothing' })],
        }),
    ),
  );

  assert.ok(requests.includes('b.test/b'), requests.join(' '));
  assert.ok(!requests.includes('b.test/private/a'), requests.join(' '));
});

test('a link that the crawl does not select is dropped, not held, on a website whose robots.txt answers 503', async (t) => {
  await using _server = new Msw().intercept(
    http.get('https://list.test/*', ({ request }) => {
      const { pathname } = new URL(request.url);
      if (pathname === '/robots.txt')
        return new HttpResponse(null, { status: 404 });
      return HttpResponse.html(
        '<main><a href="https://flaky.test/post/2">Two</a><a href="https://flaky.test/post/3">Three</a></main>',
      );
    }),
    http.get(
      'https://flaky.test/*',
      () => new HttpResponse(null, { status: 503 }),
    ),
  );
  await using clock = new TestClock(t, start);

  const result = await clock.until(
    crawled(
      new Origins(noRetries, null, clock)
        .crawler(
          noRetries,
          [new PaginationReader({ strategy: 'all' })],
          new AdaptiveRevisit(),
        )
        .crawl(['https://list.test/list'], null, {
          ...{ signal: t.signal },
          include: [new URLPattern('https://flaky.test/post/2')],
        }),
    ),
  );

  assert.deepEqual(
    result.failures.map(({ url }) => url),
    ['/post/2'],
  );
  // The host keeps a record of /post/2, which waits for its website, and none of /post/3.
  assert.deepEqual(
    [...result.kept.urls.keys()].filter((url) =>
      url.startsWith('https://flaky.test/'),
    ),
    ['https://flaky.test/post/2'],
  );
});

test('a link that the crawl does not select asks its website nothing, so a website whose robots.txt answers 503 fails nothing', async (t) => {
  const flaky: string[] = [];
  await using _server = new Msw().intercept(
    http.get('https://list.test/*', ({ request }) => {
      const { pathname } = new URL(request.url);
      if (pathname === '/robots.txt')
        return new HttpResponse(null, { status: 404 });
      if (pathname === '/list')
        return HttpResponse.html(
          '<main><a href="/post/1">Own</a><a href="https://flaky.test/post/2">Flaky</a></main>',
        );
      return HttpResponse.html(`<p>${pathname}</p>`);
    }),
    http.get('https://flaky.test/*', ({ request }) => {
      flaky.push(new URL(request.url).pathname);
      return new HttpResponse(null, { status: 503 });
    }),
  );
  await using clock = new TestClock(t, start);

  const result = await clock.until(
    crawled(
      new Origins(noRetries, null, clock)
        .crawler(
          noRetries,
          [new PaginationReader({ strategy: 'all' })],
          new AdaptiveRevisit(),
        )
        .crawl(['https://list.test/list'], null, {
          ...{ signal: t.signal },
          include: [new URLPattern('https://list.test/post/*')],
        }),
    ),
  );

  assert.deepEqual(result.pages, ['/post/1']);
  assert.deepEqual(result.failures, []);
  assert.deepEqual(flaky, []);
  assert.equal(result.complete, true);
});

test('a robots.txt that answers 429 holds its origin as a 5xx does, not allowing everything as other 4xx answers do', async (t) => {
  const requests: string[] = [];
  await using _server = new Msw().intercept(
    site(
      requests,
      () =>
        new HttpResponse(null, {
          status: 429,
          headers: { 'retry-after': '60' },
        }),
    ),
  );
  await using clock = new TestClock(t, 0);

  const result = await clock.until(
    crawled(crawler(clock).crawl(starts, null, { signal: t.signal })),
  );

  assert.deepEqual(requests, ['/robots.txt']);
  assert.equal(result.complete, false);
  assert.equal(result.nextDue, 60_000);
});

test('Crawl-delay spaces the requests to its origin', async (t) => {
  // The clock's time moves only by the crawler's waits, so each request is seen
  // at the moment the crawler started it. A Crawl-delay of 3 seconds differs
  // from the one second an origin without one gets.
  const started: Record<string, number> = {};
  await using _server = new Msw().intercept(
    http.get('https://site.test/*', ({ request }) => {
      const { pathname } = new URL(request.url);
      started[pathname] = clock.performance.now();
      if (pathname === '/robots.txt')
        return HttpResponse.text('User-agent: *\nCrawl-delay: 3\n');
      if (pathname === '/sitemap.xml')
        return HttpResponse.xml(
          '<?xml version="1.0" encoding="UTF-8"?><urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9"><url><loc>https://site.test/a</loc></url></urlset>',
        );
      return HttpResponse.html('<p>A</p>');
    }),
  );
  await using clock = new TestClock(t, start);

  const result = await clock.until(
    crawled(crawler(clock).crawl(starts, null, { signal: t.signal })),
  );

  assert.deepEqual(result.pages, ['/a']);
  assert.deepEqual(started, {
    '/robots.txt': 0,
    '/sitemap.xml': 3000,
    '/a': 6000,
  });
});

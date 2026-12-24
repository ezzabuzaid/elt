import assert from 'node:assert/strict';
import { test } from 'node:test';

import { delay } from '@zukhruf/async';
import { TestClock } from '@zukhruf/testing/clock';
import { Msw } from '@zukhruf/testing/msw';
import got from 'got';
import { HttpResponse, http } from 'msw';

import {
  AdaptiveRevisit,
  type Crawl,
  CrawlDisallowed,
  CrawlEnded,
  CrawlHandedOff,
  CrawlRequested,
  CrawlStarted,
  ListingReader,
  OriginBlocked,
  Origins,
  crawlChannels,
} from './index.ts';

const start = Date.UTC(2026, 0, 1);

// Synthetic upstream sites make what a crawl publishes reproducible offline.

// What the crawl channels publish of crawl while the returned object is in
// scope. The channels are process-wide and the tests of one file run at the
// same time, so a listener matches its own crawl object.
function listen(crawl: CrawlStarted['crawl']) {
  const heard: (
    | CrawlStarted
    | CrawlRequested
    | CrawlDisallowed
    | CrawlHandedOff
    | CrawlEnded
  )[] = [];
  const hear = (message: unknown) => {
    if (
      (message instanceof CrawlStarted ||
        message instanceof CrawlRequested ||
        message instanceof CrawlDisallowed ||
        message instanceof CrawlHandedOff ||
        message instanceof CrawlEnded) &&
      message.crawl === crawl
    )
      heard.push(message);
  };
  const channels = Object.values(crawlChannels);
  for (const channel of channels) channel.subscribe(hear);
  return {
    heard,
    [Symbol.dispose]() {
      for (const channel of channels) channel.unsubscribe(hear);
    },
  };
}

// A site whose robots.txt names its sitemap, which lists /a and /b.
const site = (page: (path: string) => Response | undefined = () => undefined) =>
  http.get('https://site.test/*', ({ request }) => {
    const { pathname } = new URL(request.url);
    if (pathname === '/robots.txt')
      return HttpResponse.text(
        'User-agent: *\nSitemap: https://site.test/sitemap.xml\n',
      );
    if (pathname === '/sitemap.xml')
      return HttpResponse.xml(
        `<?xml version="1.0" encoding="UTF-8"?><urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">${['/a', '/b'].map((path) => `<url><loc>https://site.test${path}</loc></url>`).join('')}</urlset>`,
      );
    return page(pathname) ?? HttpResponse.html(`<p>${pathname}</p>`);
  });

function crawler(clock: TestClock) {
  const http = got.extend({ retry: { limit: 0 } });
  return new Origins(http, null, clock).crawler(
    http,
    [new ListingReader()],
    new AdaptiveRevisit(),
  );
}

async function drained(crawl: Crawl) {
  for await (const _ of crawl);
}

test('a crawl publishes each URL that it leaves out because robots.txt disallows it, and requests none', async (t) => {
  const requested: string[] = [];
  await using _server = new Msw().intercept(
    http.get('https://site.test/*', ({ request }) => {
      const { pathname } = new URL(request.url);
      requested.push(pathname);
      if (pathname === '/robots.txt')
        return HttpResponse.text(
          'User-agent: *\nDisallow: /private\nSitemap: https://site.test/sitemap.xml\n',
        );
      if (pathname === '/sitemap.xml')
        return HttpResponse.xml(
          '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9"><url><loc>https://site.test/a</loc></url><url><loc>https://site.test/private/b</loc></url></urlset>',
        );
      return HttpResponse.html(`<p>${pathname}</p>`);
    }),
  );
  await using clock = new TestClock(t, start);
  const crawl = crawler(clock).crawl(
    ['https://site.test/', 'https://site.test/private/start'],
    null,
    { signal: t.signal },
  );
  using listened = listen(crawl);

  await clock.until(drained(crawl));

  assert.deepEqual(
    listened.heard
      .filter((message) => message instanceof CrawlDisallowed)
      .map(({ url, listingUrl, page }) => ({ url, listingUrl, page }))
      .toSorted((a, b) => a.url.localeCompare(b.url)),
    [
      {
        url: 'https://site.test/private/b',
        listingUrl: 'https://site.test/sitemap.xml',
        page: true,
      },
      {
        url: 'https://site.test/private/start',
        listingUrl: 'https://site.test/private/start',
        page: false,
      },
    ],
  );
  assert.deepEqual(
    requested.filter((path) => path.startsWith('/private')),
    [],
  );
});

test('a crawl publishes its start, each URL it requested with its lane, roles and listing, and its end', async (t) => {
  await using _server = new Msw().intercept(site());
  await using clock = new TestClock(t, start);
  const crawl = crawler(clock).crawl(['https://site.test/'], null, {
    signal: t.signal,
  });
  using listened = listen(crawl);

  await clock.until(drained(crawl));

  const [started] = listened.heard;
  assert.ok(started instanceof CrawlStarted);
  assert.deepEqual(started.starts, ['https://site.test/']);
  assert.equal(started.resumed, false);
  assert.deepEqual(
    listened.heard.flatMap((message) =>
      message instanceof CrawlRequested
        ? [
            [
              new URL(message.url).pathname,
              message.lane,
              message.document,
              message.page,
              new URL(message.listingUrl).pathname,
              message.served,
              'status' in message.outcome ? message.outcome.status : null,
            ],
          ]
        : [],
    ),
    [
      ['/', 'listing', true, false, '/', 'network', 200],
      ['/robots.txt', 'listing', true, false, '/', 'origin record', 200],
      ['/sitemap.xml', 'listing', true, false, '/robots.txt', 'network', 200],
      ['/a', 'page', false, true, '/sitemap.xml', 'network', 200],
      ['/b', 'page', false, true, '/sitemap.xml', 'network', 200],
    ],
  );
  const ended = listened.heard.at(-1);
  assert.ok(ended instanceof CrawlEnded);
  assert.equal(ended.complete, true);
});

test("a request publishes how long the crawl waited for its origin's delay", async (t) => {
  await using _server = new Msw().intercept(site());
  await using clock = new TestClock(t, start);
  const crawl = crawler(clock).crawl(['https://site.test/'], null, {
    signal: t.signal,
  });
  using listened = listen(crawl);

  await clock.until(drained(crawl));

  const waits = listened.heard.flatMap((message) =>
    message instanceof CrawlRequested && message.served === 'network'
      ? [message.waited]
      : [],
  );
  // Each request waits out the origin's one-second delay from the start of
  // the request before it, the first one from the origin record's robots.txt
  // request; what that request took comes off the wait.
  assert.equal(waits.length, 4);
  assert.ok(
    waits.every((waited) => waited > 500 && waited < 1100),
    waits.join(' '),
  );
});

test("a crawl publishes its consumer's time with each entry as the entry's hand-off", async (t) => {
  await using _server = new Msw().intercept(site());
  await using clock = new TestClock(t, start);
  const crawl = crawler(clock).crawl(['https://site.test/'], null, {
    signal: t.signal,
  });
  using listened = listen(crawl);

  const read = async () => {
    for await (const entry of crawl)
      if ('response' in entry && entry.url === 'https://site.test/a')
        await delay(200, { clock, signal: t.signal });
  };
  await clock.until(read());

  const handOffs = listened.heard.flatMap((message) =>
    message instanceof CrawlHandedOff && message.kind === 'page'
      ? [[new URL(message.url).pathname, message.duration] as const]
      : [],
  );
  assert.deepEqual(
    handOffs.map(([path]) => path),
    ['/a', '/b'],
  );
  assert.ok((handOffs[0]?.[1] ?? 0) >= 190, String(handOffs[0]?.[1]));
  assert.ok((handOffs[1]?.[1] ?? Infinity) < 100, String(handOffs[1]?.[1]));
});

test('an origin that answers 429 publishes its block until its Retry-After', async (t) => {
  await using _server = new Msw().intercept(
    site((path) =>
      path === '/a'
        ? new HttpResponse(null, {
            status: 429,
            headers: { 'retry-after': '120' },
          })
        : undefined,
    ),
  );
  await using clock = new TestClock(t, start);
  // A block names only its origin, not a crawl; no other test of this file
  // blocks site.test.
  const blocks: OriginBlocked[] = [];
  const hear = (message: unknown) => {
    if (message instanceof OriginBlocked) blocks.push(message);
  };
  const before = clock.Date.now();
  crawlChannels.block.subscribe(hear);

  try {
    await clock.until(
      drained(
        crawler(clock).crawl(['https://site.test/'], null, {
          signal: t.signal,
        }),
      ),
    );
  } finally {
    crawlChannels.block.unsubscribe(hear);
  }

  assert.equal(blocks.length, 1);
  assert.equal(blocks[0]?.origin, 'https://site.test');
  assert.ok(blocks[0].until >= before + 119_000);
});

test('a request that gets no answer publishes its error', async (t) => {
  await using _server = new Msw().intercept(
    site((path) => (path === '/b' ? HttpResponse.error() : undefined)),
  );
  await using clock = new TestClock(t, start);
  const crawl = crawler(clock).crawl(['https://site.test/'], null, {
    signal: t.signal,
  });
  using listened = listen(crawl);

  await clock.until(drained(crawl));

  const failed = listened.heard.flatMap((message) =>
    message instanceof CrawlRequested && 'error' in message.outcome
      ? [new URL(message.url).pathname]
      : [],
  );
  assert.deepEqual(failed, ['/b']);
});

test('two crawls of one read that run at the same time put their own crawl on every message', async (t) => {
  await using _server = new Msw().intercept(
    site(),
    http.get('https://other.test/*', ({ request }) =>
      new URL(request.url).pathname === '/robots.txt'
        ? new HttpResponse(null, { status: 404 })
        : HttpResponse.html('<p>other</p>'),
    ),
  );
  await using clock = new TestClock(t, start);
  const client = got.extend({ retry: { limit: 0 } });
  const origins = new Origins(client, null, clock);
  const crawl = (start: string) =>
    origins
      .crawler(client, [new ListingReader()], new AdaptiveRevisit())
      .crawl([start], null, { signal: t.signal });
  const onSite = crawl('https://site.test/');
  const onOther = crawl('https://other.test/');
  using onSiteHeard = listen(onSite);
  using onOtherHeard = listen(onOther);

  await clock.until(Promise.all([onSite, onOther].map(drained)));

  assert.deepEqual(
    [onSiteHeard, onOtherHeard].map(({ heard }) => ({
      ended: heard.at(-1) instanceof CrawlEnded,
      requestedHosts: [
        ...new Set(
          heard.flatMap((message) =>
            message instanceof CrawlRequested
              ? [new URL(message.url).host]
              : [],
          ),
        ),
      ],
      started: heard[0] instanceof CrawlStarted,
    })),
    [
      { ended: true, requestedHosts: ['site.test'], started: true },
      { ended: true, requestedHosts: ['other.test'], started: true },
    ],
  );
});

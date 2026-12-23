import assert from 'node:assert/strict';
import { gzipSync } from 'node:zlib';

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
  CrawlError,
  type CrawlFailure,
  type CrawledPage,
  LinkReader,
  ListingReader,
  Origins,
  type WebCrawler,
  day,
  hour,
} from './index.ts';

const start = Date.UTC(2026, 0, 1);

// Got retries no network error, so a test's failure is its first answer.
const noRetries = got.extend({ retry: { limit: 0 } });

// Public sites cannot reliably produce each failure or cancellation stage.
// Only HTTP is controlled; the crawler and its parsers run for real.
// A site whose handlers do not answer robots.txt has none.
function site(...handlers: HttpHandler[]) {
  return new Msw().intercept(
    ...handlers,
    http.get('*/robots.txt', () => new HttpResponse(null, { status: 404 })),
  );
}

function listings(clock: TestClock) {
  return new Origins(noRetries, null, clock).crawler(
    noRetries,
    [new ListingReader(), new ArchiveReader()],
    new AdaptiveRevisit(),
  );
}

function allReaders(
  clock: TestClock,
  limits: { maxDepth: number; maxPages: number },
) {
  return new Origins(noRetries, null, clock).crawler(
    noRetries,
    [new ListingReader(), new ArchiveReader(), new LinkReader(limits)],
    new AdaptiveRevisit(),
  );
}

// Progress entries only mark URLs read for the readers; these tests assert pages and failures.
async function crawl(crawler: WebCrawler, start: string, signal: AbortSignal) {
  const entries: (CrawledPage | CrawlFailure)[] = [];
  for await (const entry of crawler.crawl([start], null, { signal }))
    if (!('progress' in entry) && !('deferred' in entry) && !('gone' in entry))
      entries.push(entry);
  return entries;
}

function location(entry: CrawledPage | CrawlFailure) {
  if ('error' in entry) throw entry.error;
  const { url, listingUrl, lastModified } = entry;
  return { url, lastModified, listingUrl };
}

function failures(entries: readonly (CrawledPage | CrawlFailure)[]) {
  return entries.flatMap((entry) => ('error' in entry ? [entry] : []));
}

function pages(entries: readonly (CrawledPage | CrawlFailure)[]) {
  return entries.flatMap((entry) =>
    'error' in entry ? [] : [location(entry)],
  );
}

function pathOf(url: string) {
  const { pathname, search } = new URL(url);
  return pathname + search;
}

const article = '<html><body><p>An article.</p></body></html>';

test('HTML sitemap declarations discover older pages when robots is absent', async (t) => {
  await using upstream = await new HttpServer((request, response) => {
    switch (request.url) {
      case '/':
        response.setHeader('content-type', 'text/html');
        response.end(
          '<html><head><base href="/exports/"><link rel="sitemap" href="index.xml"><link rel="alternate" type="application/rss+xml" href="feed.xml"></head></html>',
        );
        break;
      case '/exports/feed.xml':
        response.end(
          '<rss><channel><item><link>/recent</link></item></channel></rss>',
        );
        break;
      case '/exports/index.xml':
        response.end(
          '<sitemapindex><sitemap><loc>archive.xml</loc></sitemap></sitemapindex>',
        );
        break;
      case '/exports/archive.xml':
        response.end(
          '<urlset><url><loc>/older</loc><lastmod>2026-10-20</lastmod></url></urlset>',
        );
        break;
      case '/recent':
      case '/older':
        response.setHeader('content-type', 'text/html');
        response.end(article);
        break;
      default:
        response.writeHead(404).end();
    }
  }).serve(new TcpEndpoint());
  await using clock = new TestClock(t, start);
  assert.deepEqual(
    (await clock.until(crawl(listings(clock), upstream.origin, t.signal)))
      .map(location)
      .toSorted((a, b) => a.url.localeCompare(b.url)),
    [
      {
        url: `${upstream.origin}/older`,
        lastModified: '2026-10-20',
        listingUrl: `${upstream.origin}/exports/archive.xml`,
      },
      {
        url: `${upstream.origin}/recent`,
        lastModified: null,
        listingUrl: `${upstream.origin}/exports/feed.xml`,
      },
    ],
  );
});

test("a sitemap's xhtml:link language copies of a page are the page's localized versions, resolved, HTTP only and in lower case, and a feed's item has none", async (t) => {
  // A sitemap as Google's localized-versions guide shows one.
  await using upstream = await new HttpServer((request, response) => {
    switch (request.url) {
      case '/sitemap.xml':
        response.setHeader('content-type', 'application/xml');
        response.end(
          '<sitemapindex><sitemap><loc>/pages.xml</loc></sitemap><sitemap><loc>/feed.xml</loc></sitemap></sitemapindex>',
        );
        break;
      case '/pages.xml':
        response.setHeader('content-type', 'application/xml');
        response.end(`<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9" xmlns:xhtml="http://www.w3.org/1999/xhtml">
  <url><loc>/startups</loc>
  <xhtml:link rel="alternate" hreflang="en" href="/startups"/>
  <xhtml:link rel="alternate" hreflang="de-DE" href="/de/startups"/>
  <xhtml:link rel="alternate" hreflang="x-default" href="https://example.com/startups"/>
  <xhtml:link rel="alternate" hreflang="fr" href="mailto:startups@example.com"/>
  </url>
  </urlset>`);
        break;
      case '/feed.xml':
        response.setHeader('content-type', 'application/rss+xml');
        response.end(
          '<rss><channel><item><link>/recent</link></item></channel></rss>',
        );
        break;
      case '/startups':
      case '/recent':
        response.setHeader('content-type', 'text/html');
        response.end(article);
        break;
      default:
        response.writeHead(404).end();
    }
  }).serve(new TcpEndpoint());
  await using clock = new TestClock(t, start);

  const pages = await clock.until(
    crawl(listings(clock), `${upstream.origin}/sitemap.xml`, t.signal),
  );

  assert.deepEqual(
    pages
      .map((entry) => {
        if ('error' in entry) throw entry.error;
        return { url: entry.url, localizedVersions: entry.localizedVersions };
      })
      .toSorted((a, b) => a.url.localeCompare(b.url)),
    [
      { url: `${upstream.origin}/recent`, localizedVersions: [] },
      {
        url: `${upstream.origin}/startups`,
        localizedVersions: [
          { language: 'en', url: `${upstream.origin}/startups` },
          { language: 'de-de', url: `${upstream.origin}/de/startups` },
          { language: 'x-default', url: 'https://example.com/startups' },
        ],
      },
    ],
  );
});

void test.each(
  [
    { name: 'an HTML page', input: '/' },
    { name: 'a Link header', input: '/headers' },
  ],
  ({ name, input }) =>
    test(`a JSON alternate under the WordPress REST API that ${name} declares is never fetched as a feed, as feedscout knows that path is none, while a JSON Feed declared the same way is read`, async (t) => {
      const requested: string[] = [];
      await using upstream = await new HttpServer((request, response) => {
        requested.push(request.url ?? '');
        switch (request.url) {
          case '/':
            response.setHeader('content-type', 'text/html');
            response.end(
              '<html><head><link rel="alternate" type="application/json" href="/wp-json/wp/v2/posts/7"><link rel="alternate" type="application/json" href="/feed.json"></head></html>',
            );
            break;
          case '/headers':
            response.setHeader('content-type', 'text/html');
            response.setHeader(
              'link',
              '</wp-json/wp/v2/posts/7>; rel="alternate"; type="application/json", </feed.json>; rel="alternate"; type="application/json"',
            );
            response.end('<html/>');
            break;
          case '/feed.json':
            response.setHeader('content-type', 'application/json');
            response.end(
              '{"version":"https://jsonfeed.org/version/1.1","title":"Journal","items":[{"id":"1","url":"/json-story"}]}',
            );
            break;
          case '/json-story':
            response.setHeader('content-type', 'text/html');
            response.end(article);
            break;
          default:
            response.writeHead(404).end();
        }
      }).serve(new TcpEndpoint());
      await using clock = new TestClock(t, start);

      const found = (
        await clock.until(
          crawl(listings(clock), `${upstream.origin}${input}`, t.signal),
        )
      ).map(location);

      assert.deepEqual(
        {
          found,
          restRecordRequested: requested.includes('/wp-json/wp/v2/posts/7'),
        },
        {
          found: [
            {
              url: `${upstream.origin}/json-story`,
              lastModified: null,
              listingUrl: `${upstream.origin}/feed.json`,
            },
          ],
          restRecordRequested: false,
        },
        input,
      );
    }),
);

// A site that declares JSON alternates beside an RSS feed, in its HTML and in
// a Link header, and an explicit JSON Feed declaration of a record that is none.
function jsonAlternates() {
  return new HttpServer((request, response) => {
    switch (request.url) {
      case '/':
        response.setHeader('content-type', 'text/html');
        response.end(
          '<html><head><link rel="alternate" type="application/rss+xml" href="/rss.xml"><link rel="alternate" type="application/json" href="/api"><link rel="alternate" type="application/json" href="/feed.json"></head></html>',
        );
        break;
      case '/headers':
        response.setHeader('content-type', 'text/html');
        response.setHeader(
          'link',
          '</rss.xml>; rel="alternate"; type="application/rss+xml", </api>; rel="alternate"; type="application/json", </feed.json>; rel="alternate"; type="application/json"',
        );
        response.end('<html/>');
        break;
      case '/api':
        response.setHeader('content-type', 'application/json');
        response.end(
          '{"id":78933,"title":{"rendered":"Home"},"content":{"rendered":"<p>Home</p>"}}',
        );
        break;
      case '/feed.json':
        response.setHeader('content-type', 'application/json');
        response.end(
          '{"version":"https://jsonfeed.org/version/1.1","title":"Journal","items":[{"id":"1","url":"/json-story"}]}',
        );
        break;
      case '/rss.xml':
        response.end(
          '<rss><channel><item><link>/rss-story</link></item></channel></rss>',
        );
        break;
      case '/explicit':
        response.setHeader('content-type', 'text/html');
        response.end(
          '<html><head><link rel="alternate" type="application/feed+json" href="/api"></head></html>',
        );
        break;
      case '/json-story':
      case '/rss-story':
        response.setHeader('content-type', 'text/html');
        response.end(article);
        break;
      default:
        response.writeHead(404).end();
    }
  }).serve(new TcpEndpoint());
}

void test.each(
  [
    { name: 'an HTML page', input: '/' },
    { name: 'a Link header', input: '/headers' },
  ],
  ({ name, input }) =>
    test(`the JSON alternates that ${name} declares are validated, and the JSON Feed and the RSS feed among them are read`, async (t) => {
      await using upstream = await jsonAlternates();
      await using clock = new TestClock(t, start);
      assert.deepEqual(
        (
          await clock.until(
            crawl(listings(clock), `${upstream.origin}${input}`, t.signal),
          )
        )
          .map(location)
          .toSorted((a, b) => a.url.localeCompare(b.url)),
        [
          {
            url: `${upstream.origin}/json-story`,
            lastModified: null,
            listingUrl: `${upstream.origin}/feed.json`,
          },
          {
            url: `${upstream.origin}/rss-story`,
            lastModified: null,
            listingUrl: `${upstream.origin}/rss.xml`,
          },
        ],
        input,
      );
    }),
);

void test.each(
  [
    { name: 'a JSON record started from directly', input: '/api' },
    { name: 'a JSON record declared as a JSON Feed', input: '/explicit' },
  ],
  ({ name, input }) =>
    test(`${name} is handed out as a listing error, not hidden`, async (t) => {
      await using upstream = await jsonAlternates();
      await using clock = new TestClock(t, start);
      const entries = await clock.until(
        crawl(listings(clock), `${upstream.origin}${input}`, t.signal),
      );
      assert.deepEqual(pages(entries), [], input);
      assert.deepEqual(
        failures(entries).map((failure) => [failure.url, failure.error.url]),
        [[`${upstream.origin}/api`, `${upstream.origin}/api`]],
        input,
      );
    }),
);

void test.each(
  [
    {
      name: 'RSS',
      type: 'application/rss+xml',
      feed: `<rss version="2.0"><channel><title>Journal</title><link>https://feed.test/</link><description>Updates</description>
        <item><title>A</title><link>https://feed.test/dated</link><pubDate>Tue, 01 Dec 2026 08:30:00 +0300</pubDate></item>
        <item><title>B</title><link>https://feed.test/undated</link></item>
        <item><title>C</title><link>https://feed.test/no-date</link><pubDate>soon</pubDate></item></channel></rss>`,
    },
    {
      name: 'Atom',
      type: 'application/atom+xml',
      feed: `<feed xmlns="http://www.w3.org/2005/Atom"><title>Journal</title><id>https://feed.test/</id><updated>2026-12-02T00:00:00Z</updated>
        <entry><title>A</title><id>a</id><link href="https://feed.test/dated"/><published>2026-12-01T08:30:00+03:00</published></entry>
        <entry><title>B</title><id>b</id><link href="https://feed.test/undated"/></entry>
        <entry><title>C</title><id>c</id><link href="https://feed.test/no-date"/><published>soon</published></entry></feed>`,
    },
    {
      name: 'JSON Feed',
      type: 'application/feed+json',
      feed: JSON.stringify({
        version: 'https://jsonfeed.org/version/1.1',
        title: 'Journal',
        items: [
          {
            id: 'a',
            url: 'https://feed.test/dated',
            date_published: '2026-12-01T08:30:00+03:00',
          },
          { id: 'b', url: 'https://feed.test/undated' },
          {
            id: 'c',
            url: 'https://feed.test/no-date',
            date_published: 'soon',
          },
        ],
      }),
    },
  ],
  ({ name, type, feed }) =>
    test(`an item of ${name} gives its page the date it was published, in UTC, and none when the item has no date or a text that is no date`, async (t) => {
      await using _server = site(
        http.get(
          'https://feed.test/feed',
          () => new HttpResponse(feed, { headers: { 'content-type': type } }),
        ),
        http.get('https://feed.test/*', () =>
          HttpResponse.html('<p>Item.</p>'),
        ),
      );
      await using clock = new TestClock(t, start);

      const entries = await clock.until(
        crawl(listings(clock), 'https://feed.test/feed', t.signal),
      );

      assert.deepEqual(failures(entries), []);
      assert.deepEqual(
        Object.fromEntries(
          entries.flatMap((entry) =>
            'error' in entry ? [] : [[entry.url, entry.published]],
          ),
        ),
        {
          'https://feed.test/dated': '2026-12-01T05:30:00.000Z',
          'https://feed.test/undated': null,
          'https://feed.test/no-date': null,
        },
      );
    }),
);

test('the crawl of a podcast feed hands back every page of the feed, with an <itunes:title>, an <atom:link> or a <media:title> in its items', async (t) => {
  await using _server = site(
    http.get(
      'https://podcast.test/feed.xml',
      () =>
        new HttpResponse(
          `<rss version="2.0" xmlns:itunes="http://www.itunes.com/dtds/podcast-1.0.dtd" xmlns:atom="http://www.w3.org/2005/Atom" xmlns:media="http://search.yahoo.com/mrss/"><channel><title>Podcast</title>
            <item><title>One</title><link>https://podcast.test/1</link></item>
            <item><title>Two</title><itunes:title>Two</itunes:title><link>https://podcast.test/2</link></item>
            <item><title>Three</title><link>https://podcast.test/3</link><atom:link rel="self" href="https://podcast.test/3.xml"/></item>
            <item><title>Four</title><media:title>Cover</media:title><link>https://podcast.test/4</link></item></channel></rss>`,
          { headers: { 'content-type': 'application/rss+xml' } },
        ),
    ),
    http.get('https://podcast.test/*', () => HttpResponse.html(article)),
  );
  await using clock = new TestClock(t, start);

  const entries = await clock.until(
    crawl(listings(clock), 'https://podcast.test/feed.xml', t.signal),
  );

  assert.deepEqual(failures(entries), []);
  assert.deepEqual(
    pages(entries)
      .map(({ url }) => url)
      .sort(),
    [
      'https://podcast.test/1',
      'https://podcast.test/2',
      'https://podcast.test/3',
      'https://podcast.test/4',
    ],
  );
});

void test.each(
  [
    {
      name: 'within half the time that its items cover, also the items with no link',
      feed: `<rss version="2.0"><channel><title>Podcast</title>
        <item><link>https://roll.test/1</link><pubDate>Tue, 01 Dec 2026 10:00:00 GMT</pubDate></item>
        <item><guid isPermaLink="false">2</guid><pubDate>Tue, 01 Dec 2026 08:00:00 GMT</pubDate></item>
        <item><guid isPermaLink="false">3</guid><pubDate>Tue, 01 Dec 2026 06:00:00 GMT</pubDate></item></channel></rss>`,
      due: 2 * hour,
    },
    {
      name: 'as the policy says when it has one item, which links two copies of its page',
      feed: `<feed xmlns="http://www.w3.org/2005/Atom"><title>Journal</title>
        <entry><link hreflang="en" href="https://roll.test/en"/><link hreflang="de" href="https://roll.test/de"/><published>2026-12-01T10:00:00Z</published></entry></feed>`,
      due: day,
    },
    {
      name: 'within half the time that its Atom 0.3 entries cover, which have the dates <issued>, <created> and <modified>',
      feed: `<feed version="0.3" xmlns="http://purl.org/atom/ns#"><title>Journal</title>
        <entry><link rel="alternate" href="https://roll.test/1"/><modified>2026-12-05T10:00:00Z</modified><issued>2026-12-01T10:00:00Z</issued></entry>
        <entry><link rel="alternate" href="https://roll.test/2"/><modified>2026-12-05T10:00:00Z</modified><created>2026-12-01T08:00:00Z</created></entry>
        <entry><link rel="alternate" href="https://roll.test/3"/><modified>2026-12-01T06:00:00Z</modified></entry></feed>`,
      due: 2 * hour,
    },
  ],
  ({ name, feed, due }) =>
    test(`a feed is due again ${name}`, async (t) => {
      await using _server = site(
        http.get('https://roll.test/feed', () => HttpResponse.xml(feed)),
        http.get('https://roll.test/*', () => HttpResponse.html(article)),
      );
      await using clock = new TestClock(t, start);
      const crawling = listings(clock).crawl(['https://roll.test/feed'], null, {
        signal: t.signal,
      });

      await clock.until(Array.fromAsync(crawling));

      assert.equal(crawling.nextDue(), start + due);
    }),
);

void test.each(
  [
    {
      name: 'an atom:link of an RSS feed with its URL as text, not in href',
      feed: '<rss version="2.0" xmlns:atom="http://www.w3.org/2005/Atom"><channel><title>Journal</title><atom:link rel="next">https://next.test/2.xml</atom:link></channel></rss>',
    },
    {
      name: 'an atom:link of an Atom feed that declares the prefix and no default namespace',
      feed: '<feed xmlns:atom="http://www.w3.org/2005/Atom"><title>Journal</title><atom:link rel="next" href="https://next.test/2.xml"/></feed>',
    },
  ],
  ({ name, feed }) =>
    test(`the crawl reads the next page of a feed from ${name}`, async (t) => {
      await using _server = site(
        http.get('https://next.test/feed', () => HttpResponse.xml(feed)),
        http.get('https://next.test/2.xml', () =>
          HttpResponse.xml(
            '<rss version="2.0"><channel><item><link>https://next.test/older</link></item></channel></rss>',
          ),
        ),
        http.get('https://next.test/older', () => HttpResponse.html(article)),
      );
      await using clock = new TestClock(t, start);

      const entries = await clock.until(
        crawl(listings(clock), 'https://next.test/feed', t.signal),
      );

      assert.deepEqual(failures(entries), []);
      assert.deepEqual(
        pages(entries).map(({ url }) => url),
        ['https://next.test/older'],
      );
    }),
);

void test.each(
  [
    {
      name: 'an RSS channel with nothing in it',
      feed: '<rss version="2.0"><channel></channel></rss>',
      found: [],
    },
    {
      name: 'an Atom feed with nothing in it',
      feed: '<feed xmlns="http://www.w3.org/2005/Atom"></feed>',
      found: [],
    },
    {
      name: 'an RSS feed whose root has the URI of Atom as its default namespace',
      feed: '<rss version="2.0" xmlns="http://www.w3.org/2005/Atom"><channel><title>Journal</title><item><link>https://odd.test/1</link></item><item><link>https://odd.test/2</link></item></channel></rss>',
      found: ['https://odd.test/1', 'https://odd.test/2'],
    },
  ],
  ({ name, feed, found }) =>
    test(`the crawl of ${name} gives its pages and no error`, async (t) => {
      await using _server = site(
        http.get('https://odd.test/feed', () => HttpResponse.xml(feed)),
        http.get('https://odd.test/*', () => HttpResponse.html(article)),
      );
      await using clock = new TestClock(t, start);

      const entries = await clock.until(
        crawl(listings(clock), 'https://odd.test/feed', t.signal),
      );

      assert.deepEqual(failures(entries), []);
      assert.deepEqual(
        pages(entries)
          .map(({ url }) => url)
          .sort(),
        found,
      );
    }),
);

test('labeled feed anchors discover pages without accepting ordinary navigation', async (t) => {
  await using upstream = await new HttpServer((request, response) => {
    switch (request.url) {
      case '/':
        response.setHeader('content-type', 'text/html');
        response.end(
          '<html><head><base href="/exports/"></head><body><a href="updates">Subscribe via <span>RSS</span></a><a href="attribute" title="feed"></a><a href="guide" aria-label="RSS">Guide</a><a href="missing">RSS help</a><a href="feedback">Feedback</a><a href="/rss">Formats</a></body></html>',
        );
        break;
      case '/empty-only':
        response.setHeader('content-type', 'text/html');
        response.end(
          '<html><body><a href="/exports/empty" title="feed"></a></body></html>',
        );
        break;
      case '/false-only':
        response.setHeader('content-type', 'text/html');
        response.end(
          '<html><body><a href="/exports/guide">RSS help</a></body></html>',
        );
        break;
      case '/exports/updates':
        response.writeHead(302, { location: '/feeds/current' }).end();
        break;
      case '/feeds/current':
        response.end('<feed><entry><link href="/story"/></entry></feed>');
        break;
      case '/exports/empty':
        response.end(
          '<rss version="2.0"><channel><title>Journal</title><link>https://example.org/</link><description>Updates</description></channel></rss>',
        );
        break;
      case '/exports/attribute':
        response.end(
          '<rss><channel><item><link>/attribute-story</link></item></channel></rss>',
        );
        break;
      case '/sitemap.xml':
        response.end('<urlset><url><loc>/fallback-story</loc></url></urlset>');
        break;
      case '/exports/guide':
      case '/exports/feedback':
      case '/rss':
        response.setHeader('content-type', 'text/html');
        response.end('<html>Ordinary page</html>');
        break;
      case '/story':
      case '/attribute-story':
      case '/fallback-story':
        response.setHeader('content-type', 'text/html');
        response.end(article);
        break;
      default:
        response.writeHead(404).end();
    }
  }).serve(new TcpEndpoint());
  await using clock = new TestClock(t, start);
  const fallback = {
    url: `${upstream.origin}/fallback-story`,
    lastModified: null,
    listingUrl: `${upstream.origin}/sitemap.xml`,
  };
  // A valid possible feed, even an empty one, is a listing, so robots.txt makes no /sitemap.xml guess.
  // The feed that /exports/updates redirects to is a request of its own,
  // after the feeds that the page names.
  assert.deepEqual(
    (await clock.until(crawl(listings(clock), upstream.origin, t.signal))).map(
      location,
    ),
    [
      {
        url: `${upstream.origin}/attribute-story`,
        lastModified: null,
        listingUrl: `${upstream.origin}/exports/attribute`,
      },
      {
        url: `${upstream.origin}/story`,
        lastModified: null,
        listingUrl: `${upstream.origin}/feeds/current`,
      },
    ],
  );
  assert.deepEqual(
    (
      await clock.until(
        crawl(listings(clock), `${upstream.origin}/empty-only`, t.signal),
      )
    ).map(location),
    [],
  );
  assert.deepEqual(
    (
      await clock.until(
        crawl(listings(clock), `${upstream.origin}/false-only`, t.signal),
      )
    ).map(location),
    [fallback],
  );
});

const publisherIndex = 'https://publisher.example/index.xml';
const publisherBroken = 'https://publisher.example/broken.xml';

void test.each(
  [
    {
      name: 'the index answers 503',
      url: publisherIndex,
      reply: () => new Response('unavailable', { status: 503 }),
    },
    {
      name: 'the index request fails',
      url: publisherIndex,
      reply: () => Response.error(),
    },
    {
      name: 'a child sitemap answers 503',
      url: publisherBroken,
      reply: () => new Response('unavailable', { status: 503 }),
    },
    {
      name: 'a child sitemap is cut short',
      url: publisherBroken,
      reply: () => new Response('<urlset><url>'),
    },
    {
      name: 'a child sitemap has an entry with no location',
      url: publisherBroken,
      reply: () => new Response('<urlset><url/></urlset>'),
    },
    {
      name: 'a child sitemap is an HTML login page',
      url: publisherBroken,
      reply: () =>
        new Response('<html>Login</html>', {
          headers: { 'content-type': 'text/html' },
        }),
    },
    {
      name: 'a child JSON Feed is cut short',
      url: publisherBroken,
      reply: () =>
        new Response('{"version":"https://jsonfeed.org/version/1.1","items":['),
    },
    {
      name: 'a child RDF feed is cut short',
      url: publisherBroken,
      reply: () =>
        new Response(
          '<rdf:RDF xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#"><item><link>https://publisher.example/partial</link></item>',
        ),
    },
  ],
  (failure) =>
    test(`when ${failure.name}, the failure names the upstream while the rest of the listing still arrives`, async (t) => {
      const story = {
        url: 'https://publisher.example/story',
        lastModified: null,
        listingUrl: 'https://publisher.example/good.xml',
      };
      await using _upstream = site(
        http.get(failure.url, failure.reply),
        http.get(
          publisherIndex,
          () =>
            new Response(
              `<sitemapindex><sitemap><loc>https://publisher.example/good.xml</loc></sitemap><sitemap><loc>${publisherBroken}</loc></sitemap></sitemapindex>`,
            ),
        ),
        http.get(
          'https://publisher.example/good.xml',
          () =>
            new Response(
              '<urlset><url><loc>https://publisher.example/story</loc></url></urlset>',
            ),
        ),
        http.get(story.url, () => HttpResponse.html(article)),
      );
      await using clock = new TestClock(t, start);
      const entries = await clock.until(
        crawl(listings(clock), publisherIndex, t.signal),
      );
      const [error, ...others] = failures(entries);
      assert.equal(others.length, 0);
      assert.equal(error?.url, failure.url);
      assert.ok(error.error instanceof CrawlError);
      assert.equal(error.error.url, failure.url);
      assert.ok(error.error.cause);
      assert.deepEqual(
        pages(entries),
        failure.url === publisherIndex ? [] : [story],
      );
    }),
);

void test.each(['before', 'input', 'child'], (stage) =>
  test(`cancellation at the ${stage} stage stops requests and preserves the caller reason`, async (t) => {
    const index = 'https://cancel.example/index.xml';
    const child = 'https://cancel.example/child.xml';
    const controller = new AbortController();
    const reason = new Error('caller stopped discovery');
    const requests: string[] = [];
    await using _upstream = site(
      http.get(index, ({ request }) => {
        requests.push(request.url);
        if (stage === 'input') controller.abort(reason);
        return new Response(
          `<sitemapindex><sitemap><loc>${child}</loc></sitemap></sitemapindex>`,
        );
      }),
      http.get(child, ({ request }) => {
        requests.push(request.url);
        if (stage === 'child') controller.abort(reason);
        return new Response('<urlset/>');
      }),
    );
    await using clock = new TestClock(t, start);
    if (stage === 'before') controller.abort(reason);
    await assert.rejects(
      clock.until(
        Array.fromAsync(
          listings(clock).crawl([index], null, { signal: controller.signal }),
        ),
      ),
      (error: unknown) => error === reason,
    );
    assert.deepEqual(
      requests,
      stage === 'before' ? [] : stage === 'input' ? [index] : [index, child],
    );
  }),
);

void test.each(['https://biology.example', 'https://city.example'], (origin) =>
  test(`the arbitrary site ${origin} retains every candidate path, URL identity and raw hints`, async (t) => {
    const listingUrl = `${origin}/maps/current.xml`;
    const requests: string[] = [];
    await using _upstream = site(
      http.get(
        `${origin}/`,
        () =>
          new Response('<html><body>Journal</body></html>', {
            headers: { 'content-type': 'text/html' },
          }),
      ),
      http.get(
        `${origin}/robots.txt`,
        () =>
          new Response(`User-Agent: *\nAllow: /\n  sItEmAp: ${listingUrl}\n`),
      ),
      // A guessed location must not stand in for the advertised listing.
      http.get(`${origin}/sitemap.xml`, ({ request }) => {
        requests.push(request.url);
        return new Response('<urlset/>');
      }),
      http.get(
        listingUrl,
        () =>
          new Response(`<urlset>
        <url><loc>${origin}/news/category</loc><lastmod>2026-10-20</lastmod></url>
        <url><loc>${origin}/papers?id=1</loc><lastmod>2026-10-20T16:04:01.000Z</lastmod></url>
        <url><loc>${origin}/papers?id=2</loc></url>
        <url><loc>${origin}/papers/</loc><lastmod> </lastmod></url>
        <url><loc>${origin}/papers</loc></url>
        <url><loc>https://archive.example/elsewhere</loc></url>
      </urlset>`),
      ),
      http.get(`${origin}/news/category`, () => HttpResponse.html(article)),
      http.get(`${origin}/papers`, () => HttpResponse.html(article)),
      http.get(`${origin}/papers/`, () => HttpResponse.html(article)),
      http.get('https://archive.example/elsewhere', () =>
        HttpResponse.html(article),
      ),
    );
    await using clock = new TestClock(t, start);
    assert.deepEqual(
      (await clock.until(crawl(listings(clock), `${origin}/`, t.signal))).map(
        location,
      ),
      [
        // The origins take turns, and biology.example waits out its delay
        // after the sitemap, so archive.example goes first.
        {
          url: 'https://archive.example/elsewhere',
          lastModified: null,
          listingUrl,
        },
        {
          url: `${origin}/news/category`,
          lastModified: '2026-10-20',
          listingUrl,
        },
        {
          url: `${origin}/papers?id=1`,
          lastModified: '2026-10-20T16:04:01.000Z',
          listingUrl,
        },
        { url: `${origin}/papers?id=2`, lastModified: null, listingUrl },
        { url: `${origin}/papers/`, lastModified: null, listingUrl },
        { url: `${origin}/papers`, lastModified: null, listingUrl },
      ],
    );
    assert.deepEqual(requests, []);
  }),
);

void test.each(
  [
    {
      name: 'sitemap',
      document:
        '<urlset><url><loc>https://feeds.example/paper</loc></url></urlset>',
    },
    {
      name: 'text',
      document: 'https://feeds.example/paper\n',
    },
    {
      name: 'RSS',
      document:
        '<rss version="2.0"><channel><item><link>../paper</link><pubDate>Tue, 20 Oct 2026 00:00:00 GMT</pubDate></item><item><title>No link</title></item></channel></rss>',
    },
    {
      name: 'Atom',
      document:
        '<feed xmlns="http://www.w3.org/2005/Atom"><entry><link href="../paper"/><link rel="self" href="/entry.xml"/><published>2026-10-20</published></entry></feed>',
    },
    {
      name: 'RDF',
      document:
        '<rdf:RDF xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#" xmlns="http://purl.org/rss/1.0/"><channel rdf:about="https://feeds.example/"><title>Science</title><link>https://feeds.example/</link></channel><item rdf:about="https://feeds.example/paper"><title>Paper</title><link>../paper</link></item></rdf:RDF>',
    },
    {
      name: 'JSON Feed',
      document:
        '{"version":"https://jsonfeed.org/version/1.1","title":"Science","items":[{"id":"1","url":"../paper","date_published":"2026-10-20T00:00:00Z"},{"id":"2","content_text":"No URL"}]}',
    },
  ],
  ({ document, name }) =>
    test(`direct listings support ${name} with provenance`, async (t) => {
      await using _upstream = site(
        http.get('https://feeds.example/start', () =>
          Response.redirect('https://feeds.example/archive/feed'),
        ),
        http.get(
          'https://feeds.example/archive/feed',
          () => new Response(document),
        ),
        http.get('https://feeds.example/paper', () =>
          HttpResponse.html(article),
        ),
      );
      await using clock = new TestClock(t, start);
      assert.deepEqual(
        (
          await clock.until(
            crawl(listings(clock), 'https://feeds.example/start', t.signal),
          )
        ).map(location),
        [
          {
            url: 'https://feeds.example/paper',
            lastModified: null,
            listingUrl: 'https://feeds.example/archive/feed',
          },
        ],
        document,
      );
    }),
);

void test.each([404, 410], (status) =>
  test(`autodiscovery follows HTML base and HTTP feed links despite a robots.txt that answers ${status}`, async (t) => {
    await using _upstream = site(
      http.get('https://start.example/blog', () =>
        Response.redirect('https://journal.example/blog/'),
      ),
      http.get(
        'https://journal.example/blog/',
        () =>
          new Response(
            '<html><head><base href="/exports/"><link rel="alternate" type="application/rss+xml" href="latest.xml"></head><body><a href="/feedback">Feedback</a><a href="/rss">Formats</a><a href="/rss/help">Help</a><a href="/guide" aria-label="RSS">Guide</a></body></html>',
            {
              headers: {
                'content-type': 'text/html; charset=utf-8',
                link: '<header.atom>; rel="alternate"; type="application/atom+xml"',
              },
            },
          ),
      ),
      ...['feedback', 'rss', 'rss/help', 'guide'].map((path) =>
        http.get(
          `https://journal.example/${path}`,
          () =>
            new Response('<html>Ordinary page</html>', {
              headers: { 'content-type': 'text/html' },
            }),
        ),
      ),
      http.get(
        'https://journal.example/robots.txt',
        () => new Response('absent', { status }),
      ),
      http.get(
        'https://journal.example/exports/latest.xml',
        () =>
          new Response(
            '<rss><channel><item><link>/from-html</link></item></channel></rss>',
          ),
      ),
      http.get(
        'https://journal.example/blog/header.atom',
        () =>
          new Response(
            '<feed><entry><link href="/from-header"/></entry></feed>',
          ),
      ),
      http.get('https://journal.example/from-html', () =>
        HttpResponse.html(article),
      ),
      http.get('https://journal.example/from-header', () =>
        HttpResponse.html(article),
      ),
    );
    await using clock = new TestClock(t, start);
    assert.deepEqual(
      (
        await clock.until(
          crawl(listings(clock), 'https://start.example/blog', t.signal),
        )
      ).map(location),
      [
        {
          url: 'https://journal.example/from-html',
          lastModified: null,
          listingUrl: 'https://journal.example/exports/latest.xml',
        },
        {
          url: 'https://journal.example/from-header',
          lastModified: null,
          listingUrl: 'https://journal.example/blog/header.atom',
        },
      ],
    );
  }),
);

void test.each(
  [
    { name: 'exists', mapExists: true },
    { name: 'is missing', mapExists: false },
  ],
  ({ name, mapExists }) =>
    test(`autodiscovery on a site with no declared listing probes a /sitemap.xml that ${name}`, async (t) => {
      await using _upstream = site(
        http.get(
          'https://bare.example/',
          () =>
            new Response('<html/>', {
              headers: { 'content-type': 'text/html' },
            }),
        ),
        http.get(
          'https://bare.example/robots.txt',
          () => new Response('User-agent: *\nAllow: /'),
        ),
        http.get('https://bare.example/sitemap.xml', () =>
          mapExists
            ? new Response(
                '<urlset><url><loc>https://bare.example/page</loc></url></urlset>',
              )
            : new Response('absent', { status: 404 }),
        ),
        http.get('https://bare.example/page', () => HttpResponse.html(article)),
      );
      await using clock = new TestClock(t, start);
      const entries = await clock.until(
        crawl(listings(clock), 'https://bare.example/', t.signal),
      );
      if (mapExists)
        assert.deepEqual(entries.map(location), [
          {
            url: 'https://bare.example/page',
            lastModified: null,
            listingUrl: 'https://bare.example/sitemap.xml',
          },
        ]);
      // A missing guess is an ordinary answer, so a site with nothing to list yields an empty crawl.
      else assert.deepEqual(entries, []);
    }),
);

void test.each(
  [
    {
      name: 'reads each absolute HTTP(S) one once, on another host too, and leaves out a relative one, one that is no URL and one of another scheme',
      lines: [
        '/relative.xml',
        'not a URL',
        'ftp://robots.example/ftp.xml',
        'https://robots.example/own.xml',
        'https://other.example/other.xml',
        'https://robots.example/own.xml',
      ],
      read: [
        'https://other.example/other.xml',
        'https://robots.example/own.xml',
      ],
    },
    {
      name: 'guesses /sitemap.xml when it leaves out every one',
      lines: ['/relative.xml', 'not a URL', 'ftp://robots.example/ftp.xml'],
      read: ['https://robots.example/sitemap.xml'],
    },
  ],
  ({ name, lines, read }) =>
    test(`of the Sitemap lines of a robots.txt, the crawl ${name}`, async (t) => {
      const requests: string[] = [];
      await using _server = site(
        http.get('https://robots.example/', () =>
          HttpResponse.html('<p>Home</p>'),
        ),
        http.get('https://robots.example/robots.txt', () =>
          HttpResponse.text(lines.map((line) => `Sitemap: ${line}`).join('\n')),
        ),
        http.get(/\.xml$/, ({ request }) => {
          requests.push(request.url);
          return HttpResponse.xml('<urlset/>');
        }),
      );
      await using clock = new TestClock(t, start);

      const entries = await clock.until(
        crawl(listings(clock), 'https://robots.example/', t.signal),
      );

      assert.deepEqual(failures(entries), []);
      assert.deepEqual(requests.toSorted(), read);
    }),
);

test('an unreadable /sitemap.xml guess, such as a soft 404 page, is ignored', async (t) => {
  await using _server = site(
    http.get('https://soft.example/', () => HttpResponse.html('<p>Home</p>')),
    http.get(
      'https://soft.example/robots.txt',
      () => new HttpResponse(null, { status: 404 }),
    ),
    http.get('https://soft.example/sitemap.xml', () =>
      HttpResponse.html('<p>Page not found</p>'),
    ),
  );
  await using clock = new TestClock(t, start);
  assert.deepEqual(
    await clock.until(
      crawl(listings(clock), 'https://soft.example/', t.signal),
    ),
    [],
  );
});

test('traversal follows nested gzip maps, deduplicates candidates and terminates cycles', async (t) => {
  let indexReads = 0;
  let mapReads = 0;
  await using _upstream = site(
    http.get('https://maps.example/index.xml', () => {
      // Make a repeated cycle fail promptly rather than leaving a hung test.
      if (++indexReads > 1) return new Response('repeat', { status: 503 });
      return new Response(
        '<sitemapindex><sitemap><loc>/first.xml</loc></sitemap><sitemap><loc>/compressed.xml.gz</loc></sitemap><sitemap><loc>/index.xml#again</loc></sitemap><sitemap><loc>/compressed.xml.gz</loc></sitemap></sitemapindex>',
      );
    }),
    http.get(
      'https://maps.example/first.xml',
      () =>
        new Response(
          '<urlset><url><loc>https://maps.example/page#one</loc><lastmod>2026-10-20</lastmod></url></urlset>',
        ),
    ),
    http.get('https://maps.example/compressed.xml.gz', () => {
      if (++mapReads > 1) return new Response('repeat', { status: 503 });
      return new Response(
        new Uint8Array(
          gzipSync(
            '<urlset><url><loc>https://maps.example/page#two</loc><lastmod>2026-10-21</lastmod></url><url><loc>https://maps.example/page?edition=2</loc></url></urlset>',
          ),
        ),
      );
    }),
    http.get('https://maps.example/page', () => HttpResponse.html(article)),
  );
  await using clock = new TestClock(t, start);
  assert.deepEqual(
    (
      await clock.until(
        crawl(listings(clock), 'https://maps.example/index.xml', t.signal),
      )
    ).map(location),
    [
      {
        url: 'https://maps.example/page',
        lastModified: '2026-10-20',
        listingUrl: 'https://maps.example/first.xml',
      },
      {
        url: 'https://maps.example/page?edition=2',
        lastModified: null,
        listingUrl: 'https://maps.example/compressed.xml.gz',
      },
    ],
  );
});

void test.each(['json', 'atom', 'rss'], (format) =>
  test(`JSON Feed and Atom pagination, including Atom links in RSS, retain older entries and stop cycles: ${format}`, async (t) => {
    await using upstream = await new HttpServer((request, response) => {
      const first = request.url === '/first';
      const page = first ? '/recent' : '/older';
      const next = first ? '/second' : '/first';
      response.setHeader(
        'content-type',
        format === 'json' ? 'application/feed+json' : 'application/xml',
      );
      if (format === 'json')
        response.end(
          JSON.stringify({
            version: 'https://jsonfeed.org/version/1.1',
            title: 'Journal',
            next_url: next,
            items: [{ id: page, url: page }],
          }),
        );
      else if (format === 'atom')
        response.end(
          `<feed xmlns="http://www.w3.org/2005/Atom"><link rel="prev-archive" href="${next}"/><entry><link href="${page}"/></entry></feed>`,
        );
      else
        response.end(
          `<rss xmlns:atom="http://www.w3.org/2005/Atom"><channel><atom:link rel="next" href="${next}"/><item><link>${page}</link></item></channel></rss>`,
        );
    }).serve(new TcpEndpoint());
    await using clock = new TestClock(t, start);
    assert.deepEqual(
      (
        await clock.until(
          crawl(listings(clock), `${upstream.origin}/first`, t.signal),
        )
      ).map(location),
      [
        {
          url: `${upstream.origin}/recent`,
          lastModified: null,
          listingUrl: `${upstream.origin}/first`,
        },
        {
          url: `${upstream.origin}/older`,
          lastModified: null,
          listingUrl: `${upstream.origin}/second`,
        },
      ],
      format,
    );
  }),
);

test('feeds declared on crawled pages are read completely, and each page is downloaded once', async (t) => {
  const requests: string[] = [];
  await using upstream = await new HttpServer((request, response) => {
    const path = request.url;
    assert.ok(path);
    requests.push(path);
    const feed = (body: object, headers: Record<string, string> = {}) =>
      response
        .writeHead(200, { 'content-type': 'application/feed+json', ...headers })
        .end(
          JSON.stringify({
            version: 'https://jsonfeed.org/version/1.1',
            title: 'Feed',
            ...body,
          }),
        );
    if (path === '/')
      response
        .writeHead(200, { 'content-type': 'text/html' })
        .end(
          '<link rel="alternate" type="application/feed+json" href="/feed/1"><a href="/known">Known</a>',
        );
    else if (path.startsWith('/feed/')) {
      const n = Number(path.at(-1));
      feed({
        items: [{ id: String(n), url: n === 1 ? '/known' : `/article/${n}` }],
        ...(n < 3 ? { next_url: `/feed/${n + 1}` } : {}),
      });
    } else if (path === '/known')
      response
        .writeHead(200, { 'content-type': 'text/html' })
        .end(
          '<a href="/hidden">Hidden</a><link rel="alternate" type="application/feed+json" href="/extra/1">',
        );
    else if (path === '/extra/1')
      feed(
        {
          items: [
            { id: 'new', url: '/extra-article' },
            { id: 'known', url: '/known' },
          ],
          next_url: '/extra/2',
        },
        { link: '</header-next>; rel="next"' },
      );
    else if (path === '/extra/2')
      feed({ items: [{ id: 'older', url: '/extra-older' }] });
    else if (path === '/header-next')
      feed({ items: [{ id: 'header', url: '/header-article' }] });
    else if (
      [
        '/article/2',
        '/article/3',
        '/hidden',
        '/extra-article',
        '/extra-older',
        '/header-article',
      ].includes(path)
    )
      response.writeHead(200, { 'content-type': 'text/html' }).end(article);
    else response.writeHead(404).end();
  }).serve(new TcpEndpoint());
  await using clock = new TestClock(t, start);
  const entries = await clock.until(
    crawl(
      allReaders(clock, { maxDepth: 3, maxPages: 100 }),
      upstream.origin,
      t.signal,
    ),
  );
  assert.deepEqual(
    entries.map((entry) => pathOf(location(entry).url)).toSorted(),
    [
      '/article/2',
      '/article/3',
      '/extra-article',
      '/extra-older',
      '/header-article',
      '/hidden',
      '/known',
    ],
  );
  assert.equal(requests.filter((path) => path === '/known').length, 1);
  for (const path of ['/feed/3', '/extra/2', '/header-next'])
    assert.ok(requests.includes(path), path);
  assert.equal(
    pages(entries).find((page) => page.url.endsWith('/extra-article'))
      ?.listingUrl,
    `${upstream.origin}/extra/1`,
  );
});

test('feeds and sitemaps a starting page declares are read completely, and a listing replaces a link provenance', async (t) => {
  const requests: string[] = [];
  await using _server = site(
    http.get('https://site.test/*', ({ request }) => {
      const path = new URL(request.url).pathname;
      requests.push(path);
      if (path === '/')
        return HttpResponse.html(`
      <link rel="alternate" type="application/feed+json" href="/feed">
      <link rel="sitemap" href="/map"><a href="/article">Article</a>
    `);
      if (path === '/feed')
        return HttpResponse.json({
          version: 'https://jsonfeed.org/version/1.1',
          title: 'Posts',
          items: [
            { id: '1', url: '/article' },
            { id: '2', url: '/extra' },
          ],
          next_url: '/feed/2',
        });
      if (path === '/feed/2')
        return HttpResponse.json({
          version: 'https://jsonfeed.org/version/1.1',
          title: 'Posts',
          items: [{ id: '3', url: '/older' }],
        });
      if (path === '/map')
        return HttpResponse.xml(
          '<urlset><url><loc>/mapped</loc><lastmod>2026-10-20</lastmod></url></urlset>',
        );
      if (path === '/robots.txt')
        return new HttpResponse(null, { status: 404 });
      assert.ok(['/article', '/extra', '/mapped', '/older'].includes(path));
      return HttpResponse.html('<p>Page</p>');
    }),
  );
  await using clock = new TestClock(t, start);
  const found = (
    await clock.until(
      crawl(
        allReaders(clock, { maxDepth: 3, maxPages: 100 }),
        'https://site.test/',
        t.signal,
      ),
    )
  ).map(location);
  assert.deepEqual(
    found.map((page) => new URL(page.url).pathname),
    ['/article', '/extra', '/mapped', '/older'],
  );
  assert.equal(requests.filter((path) => path === '/article').length, 1);
  // The anchor found /article first; the feed's provenance replaces the link's.
  assert.equal(found[0]?.listingUrl, 'https://site.test/feed');
  assert.equal(found[1]?.listingUrl, 'https://site.test/feed');
  assert.equal(found[2]?.lastModified, '2026-10-20');
  assert.equal(found[3]?.listingUrl, 'https://site.test/feed/2');
});

test('reads Atom, RDF and gzip sitemaps declared in headers, following their pagination and child listings', async (t) => {
  await using _server = site(
    http.get('https://site.test/*', ({ request }) => {
      const path = new URL(request.url).pathname;
      if (path === '/')
        return HttpResponse.html('<p>Home</p>', {
          headers: {
            link: [
              '</atom>; rel="alternate"; type="application/atom+xml"',
              '</rdf>; rel="alternate"; type="application/rdf+xml"',
              '</map.gz>; rel="sitemap"',
              '</index>; rel="sitemap"',
            ].join(', '),
          },
        });
      if (path === '/atom')
        return HttpResponse.xml(
          '<feed xmlns="http://www.w3.org/2005/Atom"><link rel="next" href="/next"/><entry><link href="/atom-page"/></entry></feed>',
        );
      if (path === '/next')
        return HttpResponse.xml(
          '<feed xmlns="http://www.w3.org/2005/Atom"><entry><link href="/next-page"/></entry></feed>',
        );
      if (path === '/rdf')
        return HttpResponse.xml(
          '<rdf:RDF xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#" xmlns="http://purl.org/rss/1.0/"><item rdf:about="https://site.test/rdf-page"><link>/rdf-page</link></item></rdf:RDF>',
        );
      if (path === '/map.gz')
        return new HttpResponse(
          new Uint8Array(
            gzipSync(
              '<urlset><url><loc>/mapped</loc><lastmod>2026-10-25</lastmod></url></urlset>',
            ),
          ),
        );
      if (path === '/index')
        return HttpResponse.xml(
          '<sitemapindex><sitemap><loc>/child-map</loc></sitemap></sitemapindex>',
        );
      if (path === '/child-map')
        return HttpResponse.xml(
          '<urlset><url><loc>/child-page</loc></url></urlset>',
        );
      if (path === '/robots.txt')
        return new HttpResponse(null, { status: 404 });
      return HttpResponse.html('<p>Page</p>');
    }),
  );
  await using clock = new TestClock(t, start);
  const found = (
    await clock.until(
      crawl(
        allReaders(clock, { maxDepth: 1, maxPages: 100 }),
        'https://site.test/',
        t.signal,
      ),
    )
  ).map(location);
  assert.deepEqual(found.map((page) => new URL(page.url).pathname).toSorted(), [
    '/atom-page',
    '/child-page',
    '/mapped',
    '/next-page',
    '/rdf-page',
  ]);
  assert.equal(
    found.find((page) => page.url.endsWith('/mapped'))?.lastModified,
    '2026-10-25',
  );
});

test('a URL declared as both a page and a feed is fetched once and serves both roles', async (t) => {
  const requests: string[] = [];
  await using _server = site(
    http.get('https://site.test/*', ({ request }) => {
      const path = new URL(request.url).pathname;
      requests.push(path);
      if (path === '/')
        return HttpResponse.html(
          '<a href="/feed">Feed</a><link rel="alternate" type="application/rss+xml" href="/feed">',
        );
      if (path === '/feed')
        return HttpResponse.xml(
          '<rss><channel><item><link>/article</link></item></channel></rss>',
        );
      if (path === '/robots.txt')
        return new HttpResponse(null, { status: 404 });
      return HttpResponse.html('<p>Article</p>');
    }),
  );
  await using clock = new TestClock(t, start);
  const found = (
    await clock.until(
      crawl(
        allReaders(clock, { maxDepth: 1, maxPages: 100 }),
        'https://site.test/',
        t.signal,
      ),
    )
  ).map(location);
  // The crawl reads the origin's rules first; that one download gives ListingReader the sitemaps too.
  assert.deepEqual(requests, ['/robots.txt', '/', '/feed', '/article']);
  assert.deepEqual(
    found.map((page) => new URL(page.url).pathname),
    ['/feed', '/article'],
  );
});

test('an invalid feed hint still remains an ordinary linked page', async (t) => {
  const requests: string[] = [];
  await using _server = site(
    http.get('https://site.test/*', ({ request }) => {
      const path = new URL(request.url).pathname;
      requests.push(path);
      if (path === '/')
        return HttpResponse.html(
          '<link rel="alternate" type="application/json" href="/api"><a href="/about">About RSS</a>',
        );
      if (path === '/api') return HttpResponse.json({ user: 'someone' });
      if (path === '/robots.txt' || path === '/sitemap.xml')
        return new HttpResponse(null, { status: 404 });
      if (path === '/about')
        return HttpResponse.html('<a href="/leaf">Leaf</a>');
      return HttpResponse.html('<a href="/too-deep">Too deep</a>');
    }),
  );
  await using clock = new TestClock(t, start);
  const found = (
    await clock.until(
      crawl(
        allReaders(clock, { maxDepth: 1, maxPages: 100 }),
        'https://site.test/',
        t.signal,
      ),
    )
  ).map(location);
  // /about is one hop away: /leaf is two hops away, past maxDepth, so its links are not read.
  assert.deepEqual(
    found.map((page) => new URL(page.url).pathname),
    ['/about', '/leaf'],
  );
  assert.ok(!requests.includes('/too-deep'));
});

test('declared remote feeds contribute pages without expanding the remote origin', async (t) => {
  const requests: string[] = [];
  await using _server = site(
    http.get('https://site.test/', () =>
      HttpResponse.html(`
      <a href="https://remote.test/wiki/Atom_(standard)">Atom</a>
      <link rel="alternate" type="application/rss+xml" href="https://remote.test/feed">
      <a href="https://remote.test/rss/blog/123">RSS</a>
    `),
    ),
    http.get(
      'https://site.test/robots.txt',
      () => new HttpResponse(null, { status: 404 }),
    ),
    http.get('https://remote.test/*', ({ request }) => {
      const path = new URL(request.url).pathname;
      requests.push(path);
      if (path === '/feed' || path === '/rss/blog/123')
        return HttpResponse.xml(
          '<rss><channel><item><link>/article</link></item></channel></rss>',
        );
      if (path === '/wiki/Atom_(standard)')
        return HttpResponse.html('<p>An encyclopedia page.</p>');
      if (path === '/robots.txt')
        return new HttpResponse(null, { status: 404 });
      assert.equal(path, '/article');
      return HttpResponse.html('<a href="/unrelated">Unrelated</a>');
    }),
  );
  await using clock = new TestClock(t, start);
  const found = (
    await clock.until(
      crawl(
        allReaders(clock, { maxDepth: 3, maxPages: 100 }),
        'https://site.test/',
        t.signal,
      ),
    )
  ).map(location);
  // A starting page's labeled anchors are possible feeds on any origin; Feedscout rejects the wiki page.
  assert.deepEqual(requests, [
    '/robots.txt',
    '/feed',
    '/wiki/Atom_(standard)',
    '/rss/blog/123',
    '/article',
  ]);
  assert.deepEqual(
    found.map((page) => page.url),
    ['https://remote.test/article'],
  );
});

test('cross-origin feeds on crawled pages need a declaration or a feed-path hint', async (t) => {
  const remoteRequests: string[] = [];
  await using remote = await new HttpServer((request, response) => {
    assert.ok(request.url);
    remoteRequests.push(request.url);
    if (request.url === '/feed' || request.url === '/rss/blog/123')
      response
        .writeHead(200, { 'content-type': 'application/rss+xml' })
        .end(
          '<rss><channel><item><link>/published</link></item></channel></rss>',
        );
    else if (request.url === '/published')
      response
        .writeHead(200, { 'content-type': 'text/html' })
        .end('<a href="/unrelated">Unrelated</a>');
    else if (request.url === '/robots.txt') response.writeHead(404).end();
    else response.writeHead(503).end();
  }).serve(new TcpEndpoint());
  await using upstream = await new HttpServer((request, response) => {
    if (request.url === '/')
      response
        .writeHead(200, { 'content-type': 'text/html' })
        .end('<a href="/article">Article</a>');
    else if (request.url === '/article')
      response
        .writeHead(200, { 'content-type': 'text/html' })
        .end(
          `<a href="${remote.origin}/wiki/Atom_(standard)">Atom</a><link rel="alternate" type="application/rss+xml" href="${remote.origin}/feed"><a href="${remote.origin}/rss/blog/123">RSS</a>`,
        );
    else response.writeHead(404).end();
  }).serve(new TcpEndpoint());
  await using clock = new TestClock(t, start);
  const entries = await clock.until(
    crawl(
      allReaders(clock, { maxDepth: 3, maxPages: 1 }),
      upstream.origin,
      t.signal,
    ),
  );
  // /published is on a remote origin, so its links are not followed.
  assert.deepEqual(remoteRequests, [
    '/robots.txt',
    '/feed',
    '/rss/blog/123',
    '/published',
  ]);
  assert.deepEqual(pages(entries), [
    {
      url: `${upstream.origin}/article`,
      lastModified: null,
      listingUrl: `${upstream.origin}/`,
    },
    {
      url: `${remote.origin}/published`,
      lastModified: null,
      listingUrl: `${remote.origin}/feed`,
    },
  ]);
  assert.deepEqual(failures(entries), []);
});

test('a feed on a crawled page keeps the caller reason on cancellation', async (t) => {
  const entered = Promise.withResolvers<void>();
  const closed = Promise.withResolvers<void>();
  await using upstream = await new HttpServer((request, response) => {
    if (request.url === '/')
      response
        .writeHead(200, { 'content-type': 'text/html' })
        .end('<a href="/article">Article</a>');
    else if (request.url === '/article')
      response
        .writeHead(200, { 'content-type': 'text/html' })
        .end(
          '<link rel="alternate" type="application/rss+xml" href="/slow-feed">',
        );
    else if (request.url === '/slow-feed') {
      entered.resolve();
      response.on('close', () => closed.resolve());
    } else response.writeHead(404).end();
  }).serve(new TcpEndpoint());
  await using clock = new TestClock(t, start);
  const stop = new AbortController(),
    reason = new Error('stop feed');
  const result = clock.until(
    Array.fromAsync(
      allReaders(clock, { maxDepth: 3, maxPages: 100 }).crawl(
        [upstream.origin],
        null,
        {
          signal: stop.signal,
        },
      ),
    ),
  );
  try {
    // A crawl that fails before it requests the feed ends the test with its failure.
    await Promise.race([entered.promise, result]);
    stop.abort(reason);
    await assert.rejects(result, (error) => error === reason);
    await closed.promise;
  } finally {
    stop.abort(reason);
  }
});

void test.each(['missing', 'malformed'], (listing) =>
  test(`a ${listing} declared sitemap is handed out with its URL while pages continue`, async (t) => {
    const bytes = new Uint8Array([0, 255, 1, 128]);
    const requests: string[] = [];
    await using _server = site(
      http.get('https://site.test/*', ({ request }) => {
        const path = new URL(request.url).pathname;
        requests.push(path);
        if (path === '/')
          return HttpResponse.html(
            '<link rel="sitemap" href="/broken"><a href="/binary">Binary</a>',
          );
        if (path === '/broken')
          return listing === 'missing'
            ? new HttpResponse(null, { status: 404 })
            : HttpResponse.xml(
                '<urlset><url><lastmod>2026-10-25</lastmod></url></urlset>',
              );
        if (path === '/robots.txt')
          return new HttpResponse(null, { status: 404 });
        return new HttpResponse(bytes, {
          headers: { 'content-type': 'application/octet-stream' },
        });
      }),
    );
    await using clock = new TestClock(t, start);
    const entries = await clock.until(
      crawl(
        allReaders(clock, { maxDepth: 1, maxPages: 100 }),
        'https://site.test/',
        t.signal,
      ),
    );
    const [failure, ...others] = failures(entries);
    assert.equal(others.length, 0);
    assert.equal(failure?.url, 'https://site.test/broken');
    assert.equal(failure.listingUrl, 'https://site.test/');
    if (listing === 'malformed') assert.match(failure.error.message, /loc/);
    const binary = entries.find(
      (entry): entry is CrawledPage => !('error' in entry),
    );
    assert.equal(binary?.url, 'https://site.test/binary');
    assert.deepEqual(binary.response.rawBody, bytes);
    // A declared sitemap, even a failing one, means no /sitemap.xml guess.
    assert.ok(!requests.includes('/sitemap.xml'));
  }),
);

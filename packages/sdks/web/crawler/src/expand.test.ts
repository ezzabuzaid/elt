import assert from 'node:assert/strict';
import type { IncomingMessage, ServerResponse } from 'node:http';
import type { SocketAddress } from 'node:net';
import type { TestContext } from 'node:test';

import { TcpEndpoint } from '@zukhruf/net';
import { HttpServer, type HttpServing } from '@zukhruf/net/http';
import { test } from '@zukhruf/parameterized-test';
import { TestClock } from '@zukhruf/testing/clock';
import got from 'got';

import {
  AdaptiveRevisit,
  ArchiveReader,
  type Crawl,
  LinkReader,
  ListingReader,
  Origins,
  PaginationReader,
  applySnapshot,
} from './index.ts';

const now = Date.UTC(2026, 0, 1);

// Got retries no network error, so a test's failure is its first answer.
const noRetries = got.extend({ retry: { limit: 0 } });

// As the startup-credits app: a list of programs links the home page of each
// company, and the program page is elsewhere on that website or on another one.
function programs(
  clock: TestClock,
  link: {
    readonly maxDepth: number;
    readonly maxPages: number;
  },
) {
  return new Origins(noRetries, null, clock).crawler(
    noRetries,
    [
      new PaginationReader({ strategy: 'all' }),
      new ListingReader(),
      new LinkReader(link),
    ],
    new AdaptiveRevisit(),
  );
}

const expand = [new URLPattern({ pathname: '*start*' })] as const;

// The URLs that a crawl hands back as pages; a failure fails the test.
async function handed(crawl: Crawl) {
  const urls: string[] = [];
  for await (const entry of crawl) {
    if ('error' in entry) throw entry.error;
    if ('response' in entry) urls.push(entry.url);
  }
  return urls.toSorted();
}

// A website that records the paths it is asked for and answers each path with
// its HTML, its own content type, or 404.
function website(
  requests: string[],
  paths: () => Record<string, string | { type: string; body: string }>,
) {
  return (request: IncomingMessage, response: ServerResponse) => {
    requests.push(request.url ?? '');
    const answer = paths()[request.url ?? ''];
    if (answer === undefined) response.writeHead(404).end();
    else if (typeof answer === 'string')
      response.writeHead(200, { 'content-type': 'text/html' }).end(answer);
    else
      response.writeHead(200, { 'content-type': answer.type }).end(answer.body);
  };
}

const xml = (body: string) => ({ type: 'application/xml', body });

test('the home page that a list links on another website gives its links on every origin that match the expand patterns, and not the others', async (t) => {
  const third: string[] = [];
  await using elsewhere = await new HttpServer(
    website(third, () => ({
      '/cloud/start-ups': '<p>Akamai for start-ups.</p>',
      '/cloud/pricing': '<p>Prices.</p>',
    })),
  ).serve(new TcpEndpoint());
  const company: string[] = [];
  await using site = await new HttpServer(
    website(company, () => ({
      '/': `<nav><a href="/startups">Startups</a><a href="/pricing">Pricing</a></nav><a href="${elsewhere.origin}/cloud/start-ups">Start-ups</a><a href="${elsewhere.origin}/cloud/pricing">Cloud</a>`,
      '/startups': '<p>Credits.</p>',
      '/pricing': '<p>Prices.</p>',
    })),
  ).serve(new TcpEndpoint());
  await using list = await new HttpServer(
    website([], () => ({
      '/programs': `<main><a href="${site.origin}/">Company</a></main>`,
    })),
  ).serve(new TcpEndpoint());
  await using clock = new TestClock(t, now);

  const pages = await clock.until(
    handed(
      programs(clock, { maxDepth: 0, maxPages: 0 }).crawl(
        [`${list.origin}/programs`],
        null,
        {
          signal: t.signal,
          include: [
            new URLPattern(`${site.origin}/*`),
            new URLPattern(`${elsewhere.origin}/*`),
          ],
          expand,
        },
      ),
    ),
  );

  assert.deepEqual(
    pages,
    [
      `${site.origin}/`,
      `${site.origin}/startups`,
      `${elsewhere.origin}/cloud/start-ups`,
    ].toSorted(),
  );
  assert.ok(!company.includes('/pricing'), company.join(' '));
  assert.ok(!third.includes('/cloud/pricing'), third.join(' '));
});

test('the sitemaps that the robots.txt of a linked home page declares give only the pages that match the expand patterns', async (t) => {
  const company: string[] = [];
  // The handler reads this serving's origin, so TypeScript cannot infer the
  // type of serve's generic call from its own initializer (TS7022).
  await using site: HttpServing<SocketAddress> = await new HttpServer(
    website(company, () => ({
      '/': '<p>A company.</p>',
      '/robots.txt': {
        type: 'text/plain',
        body: `Sitemap: ${site.origin}/sitemap-index.xml`,
      },
      '/sitemap-index.xml': xml(
        `<sitemapindex><sitemap><loc>${site.origin}/sitemap-pages.xml</loc></sitemap></sitemapindex>`,
      ),
      '/sitemap-pages.xml': xml(
        `<urlset><url><loc>${site.origin}/startup-program/</loc></url><url><loc>${site.origin}/blog/launch</loc></url></urlset>`,
      ),
      '/startup-program/': '<p>Credits.</p>',
      '/blog/launch': '<p>A post.</p>',
    })),
  ).serve(new TcpEndpoint());
  await using list = await new HttpServer(
    website([], () => ({
      '/programs': `<main><a href="${site.origin}/">Company</a></main>`,
    })),
  ).serve(new TcpEndpoint());
  await using clock = new TestClock(t, now);

  const pages = await clock.until(
    handed(
      programs(clock, { maxDepth: 0, maxPages: 0 }).crawl(
        [`${list.origin}/programs`],
        null,
        {
          signal: t.signal,
          include: [new URLPattern(`${site.origin}/*`)],
          expand,
        },
      ),
    ),
  );

  assert.deepEqual(
    pages,
    [`${site.origin}/`, `${site.origin}/startup-program/`].toSorted(),
  );
  assert.ok(company.includes('/sitemap-pages.xml'), company.join(' '));
  assert.ok(!company.includes('/blog/launch'), company.join(' '));
});

test('a page that an expansion finds is not expanded again: its links and the sitemaps of its own website are not read', async (t) => {
  const third: string[] = [];
  await using elsewhere: HttpServing<SocketAddress> = await new HttpServer(
    website(third, () => ({
      '/start-ups': `<a href="/start-ups/apply">Apply</a>`,
      '/start-ups/apply': '<p>Apply.</p>',
      '/robots.txt': {
        type: 'text/plain',
        body: `Sitemap: ${elsewhere.origin}/startup-sitemap.xml`,
      },
      '/startup-sitemap.xml': xml(
        `<urlset><url><loc>${elsewhere.origin}/startup-deep</loc></url></urlset>`,
      ),
    })),
  ).serve(new TcpEndpoint());
  const company: string[] = [];
  await using site = await new HttpServer(
    website(company, () => ({
      '/': `<a href="/startups">Startups</a><a href="${elsewhere.origin}/start-ups">Start-ups</a>`,
      '/startups': '<a href="/startups/apply">Apply</a>',
      '/startups/apply': '<p>Apply.</p>',
    })),
  ).serve(new TcpEndpoint());
  await using list = await new HttpServer(
    website([], () => ({
      '/programs': `<main><a href="${site.origin}/">Company</a></main>`,
    })),
  ).serve(new TcpEndpoint());
  await using clock = new TestClock(t, now);

  // LinkReader follows links three hops deep on the starting website, so a
  // website that the crawl expanded whole would give the apply pages.
  const pages = await clock.until(
    handed(
      programs(clock, { maxDepth: 3, maxPages: 100 }).crawl(
        [`${list.origin}/programs`],
        null,
        {
          signal: t.signal,
          include: [
            new URLPattern(`${site.origin}/*`),
            new URLPattern(`${elsewhere.origin}/*`),
          ],
          expand,
        },
      ),
    ),
  );

  assert.deepEqual(
    pages,
    [
      `${site.origin}/`,
      `${site.origin}/startups`,
      `${elsewhere.origin}/start-ups`,
    ].toSorted(),
  );
  assert.ok(!company.includes('/startups/apply'), company.join(' '));
  assert.ok(!third.includes('/start-ups/apply'), third.join(' '));
  assert.ok(!third.includes('/startup-sitemap.xml'), third.join(' '));
});

test('a list that an expansion finds hands back only the pages that match, and expands none of them', async (t) => {
  const fourth: string[] = [];
  await using elsewhere = await new HttpServer(
    website(fourth, () => ({
      '/startup-hub': `<a href="/startups-apply">Apply</a>`,
      '/startups-apply': '<p>Apply.</p>',
    })),
  ).serve(new TcpEndpoint());
  await using site = await new HttpServer(
    website([], () => ({
      '/': '<a rel="archives" href="/startups/2024/">2024</a>',
      '/startups/2024/': `<main><a href="/startups/one">One</a><a href="/blog/launch">Launch</a><a href="${elsewhere.origin}/startup-hub">Hub</a></main>`,
      '/startups/one': '<p>One.</p>',
      '/blog/launch': '<p>A post.</p>',
    })),
  ).serve(new TcpEndpoint());
  await using list = await new HttpServer(
    website([], () => ({
      '/programs': `<main><a href="${site.origin}/">Company</a></main>`,
    })),
  ).serve(new TcpEndpoint());
  await using clock = new TestClock(t, now);

  const pages = await clock.until(
    handed(
      new Origins(noRetries, null, clock)
        .crawler(
          noRetries,
          [
            new PaginationReader({ strategy: 'all' }),
            new ArchiveReader(),
            new ListingReader(),
            new LinkReader({ maxDepth: 0, maxPages: 0 }),
          ],
          new AdaptiveRevisit(),
        )
        .crawl([`${list.origin}/programs`], null, {
          signal: t.signal,
          include: [
            new URLPattern(`${site.origin}/*`),
            new URLPattern(`${elsewhere.origin}/*`),
          ],
          expand,
        }),
    ),
  );

  assert.deepEqual(
    pages,
    [
      `${site.origin}/`,
      // A link of the expanded page, and a list too.
      `${site.origin}/startups/2024/`,
      `${site.origin}/startups/one`,
      `${elsewhere.origin}/startup-hub`,
    ].toSorted(),
  );
  assert.ok(!fourth.includes('/startups-apply'), fourth.join(' '));
});

void test.each(
  [
    { name: 'a sitemap', start: '/sitemap.xml' },
    { name: 'a feed', start: '/feed.xml' },
  ] as const,
  ({ name, start }) =>
    test(`a page that ${name} lists on another website is not expanded`, async (t) => {
      const company: string[] = [];
      await using site: HttpServing<SocketAddress> = await new HttpServer(
        website(company, () => ({
          '/': '<a href="/startups">Startups</a>',
          '/startups': '<p>Credits.</p>',
          '/robots.txt': {
            type: 'text/plain',
            body: `Sitemap: ${site.origin}/sitemap.xml`,
          },
          '/sitemap.xml': xml(
            `<urlset><url><loc>${site.origin}/startup-program/</loc></url></urlset>`,
          ),
          '/startup-program/': '<p>Credits.</p>',
        })),
      ).serve(new TcpEndpoint());
      await using listing = await new HttpServer(
        website([], () => ({
          '/sitemap.xml': xml(
            `<urlset><url><loc>${site.origin}/</loc></url></urlset>`,
          ),
          '/feed.xml': {
            type: 'application/rss+xml',
            body: `<rss><channel><item><link>${site.origin}/</link></item></channel></rss>`,
          },
        })),
      ).serve(new TcpEndpoint());
      await using clock = new TestClock(t, now);

      const pages = await clock.until(
        handed(
          programs(clock, { maxDepth: 0, maxPages: 0 }).crawl(
            [`${listing.origin}${start}`],
            null,
            {
              signal: t.signal,
              include: [new URLPattern(`${site.origin}/*`)],
              expand,
            },
          ),
        ),
      );

      assert.deepEqual(pages, [`${site.origin}/`], start);
      assert.deepEqual(company, ['/robots.txt', '/'], start);
    }),
);

// The sitemap names the home page first. The first page of the list names it
// while it is pending; the second page names it after its download.
void test.each(
  [
    [
      'first page',
      (origin: string) => `<main><a href="${origin}/">Company</a></main>`,
    ],
    ['second page', () => '<link rel="next" href="/programs?page=2">'],
  ] as const,
  ([later, firstPage]) =>
    test(`a page that a sitemap and a list both name is expanded when the ${later} of the list names it`, async (t) => {
      await using site = await new HttpServer(
        website([], () => ({
          '/': '<a href="/startups">Startups</a>',
          '/startups': '<p>Credits.</p>',
        })),
      ).serve(new TcpEndpoint());
      await using list = await new HttpServer(
        website([], () => ({
          '/sitemap.xml': xml(
            `<urlset><url><loc>${site.origin}/</loc></url></urlset>`,
          ),
          '/programs': firstPage(site.origin),
          '/programs?page=2': `<main><a href="${site.origin}/">Company</a></main>`,
        })),
      ).serve(new TcpEndpoint());
      await using clock = new TestClock(t, now);

      const pages = await clock.until(
        handed(
          programs(clock, { maxDepth: 0, maxPages: 0 }).crawl(
            [`${list.origin}/sitemap.xml`, `${list.origin}/programs`],
            null,
            {
              signal: t.signal,
              include: [new URLPattern(`${site.origin}/*`)],
              expand,
            },
          ),
        ),
      );

      assert.deepEqual(
        pages,
        [`${site.origin}/`, `${site.origin}/startups`],
        later,
      );
    }),
);

test('without expand patterns, the home page that a list links on another website is handed back and not expanded', async (t) => {
  const company: string[] = [];
  await using site: HttpServing<SocketAddress> = await new HttpServer(
    website(company, () => ({
      '/': '<a href="/startups">Startups</a>',
      '/startups': '<p>Credits.</p>',
      '/robots.txt': {
        type: 'text/plain',
        body: `Sitemap: ${site.origin}/sitemap.xml`,
      },
      '/sitemap.xml': xml(
        `<urlset><url><loc>${site.origin}/startup-program/</loc></url></urlset>`,
      ),
    })),
  ).serve(new TcpEndpoint());
  await using list = await new HttpServer(
    website([], () => ({
      '/programs': `<main><a href="${site.origin}/">Company</a></main>`,
    })),
  ).serve(new TcpEndpoint());
  await using clock = new TestClock(t, now);

  const pages = await clock.until(
    handed(
      programs(clock, { maxDepth: 3, maxPages: 100 }).crawl(
        [`${list.origin}/programs`],
        null,
        {
          signal: t.signal,
          include: [new URLPattern(`${site.origin}/*`)],
        },
      ),
    ),
  );

  assert.deepEqual(pages, [`${site.origin}/`]);
  assert.deepEqual(company, ['/robots.txt', '/']);
});

test('a crawl stopped at any entry and resumed from its snapshot expands the same pages, and still not the pages of the starting website', async (t) => {
  await using site: HttpServing<SocketAddress> = await new HttpServer(
    website([], () => ({
      '/': '<a href="/startups">Startups</a>',
      '/startups': '<p>Credits.</p>',
      '/startups-from-own': '<p>Credits.</p>',
      '/robots.txt': {
        type: 'text/plain',
        body: `Sitemap: ${site.origin}/sitemap-index.xml`,
      },
      '/sitemap-index.xml': xml(
        `<sitemapindex><sitemap><loc>${site.origin}/sitemap-pages.xml</loc></sitemap></sitemapindex>`,
      ),
      '/sitemap-pages.xml': xml(
        `<urlset><url><loc>${site.origin}/startup-program/</loc></url><url><loc>${site.origin}/blog/launch</loc></url></urlset>`,
      ),
      '/startup-program/': '<p>Credits.</p>',
      '/blog/launch': '<p>A post.</p>',
    })),
  ).serve(new TcpEndpoint());
  // The second page of the list links a page of the list's own website,
  // which a crawl that forgot its starting origins would expand: its link to
  // the company would then come back.
  await using list = await new HttpServer(
    website([], () => ({
      '/programs': `<link rel="next" href="/programs?page=2"><main><a href="${site.origin}/">Company</a></main>`,
      '/programs?page=2': '<main><a href="/own">Own</a></main>',
      '/own': `<a href="${site.origin}/startups-from-own">Startups</a>`,
    })),
  ).serve(new TcpEndpoint());
  await using clock = new TestClock(t, now);
  // Each crawl is a read of its own, with its own origins' records.
  const crawler = () => programs(clock, { maxDepth: 0, maxPages: 0 });
  const options = {
    include: [
      new URLPattern(`${site.origin}/*`),
      new URLPattern(`${list.origin}/own`),
    ],
    expand,
  } as const;
  const expected = [
    `${site.origin}/`,
    `${site.origin}/startups`,
    `${site.origin}/startup-program/`,
    `${list.origin}/own`,
  ].toSorted();
  const whole = await clock.until(
    handed(
      crawler().crawl([`${list.origin}/programs`], null, {
        ...options,
        signal: t.signal,
      }),
    ),
  );
  assert.deepEqual(whole, expected);

  // One stop after each entry, until a crawl ends before its stop, so a
  // snapshot holds each URL pending once.
  for (let stop = 1, stopped = true; stopped; stop++) {
    const first = crawler().crawl([`${list.origin}/programs`], null, {
      ...options,
      signal: t.signal,
    });
    const pages = new Set<string>();
    stopped = await clock.until(
      (async () => {
        let seen = 0;
        for await (const entry of first) {
          if ('response' in entry) pages.add(entry.url);
          if (++seen === stop) return true;
        }
        return false;
      })(),
    );
    const snapshot = applySnapshot(null, first.snapshot());
    for (const url of await clock.until(
      handed(
        crawler().crawl([], snapshot, {
          ...options,
          signal: t.signal,
        }),
      ),
    ))
      pages.add(url);

    assert.deepEqual([...pages].toSorted(), expected, `stop ${stop}`);
  }
});

// A sitemap names the company's home page, and the second page of a list on
// another origin names it after that download, as a one-step page, so the crawl
// downloads it again. Gives what the crawl handed out for it, in order.
async function namedAgain(
  t: TestContext,
  home: (downloads: number) => Record<string, string>,
) {
  const company: string[] = [];
  const downloads = () => company.filter((path) => path === '/').length;
  await using site = await new HttpServer(
    website(company, () => home(downloads())),
  ).serve(new TcpEndpoint());
  await using list = await new HttpServer(
    website([], () => ({
      '/sitemap.xml': xml(
        `<urlset><url><loc>${site.origin}/</loc></url></urlset>`,
      ),
      '/programs': '<link rel="next" href="/programs?page=2">',
      '/programs?page=2': `<main><a href="${site.origin}/">Company</a></main>`,
    })),
  ).serve(new TcpEndpoint());
  await using clock = new TestClock(t, now);
  const handedOut: string[] = [];
  const read = async () => {
    const crawl = programs(clock, { maxDepth: 0, maxPages: 0 }).crawl(
      [`${list.origin}/sitemap.xml`, `${list.origin}/programs`],
      null,
      {
        signal: t.signal,
        include: [new URLPattern(`${site.origin}/*`)],
        expand,
      },
    );
    for await (const entry of crawl) {
      if ('error' in entry) handedOut.push(`failure ${entry.error.url}`);
      else if ('gone' in entry) handedOut.push(`gone ${entry.gone.url}`);
      else if ('response' in entry) handedOut.push(`page ${entry.url}`);
    }
  };
  await clock.until(read());
  return {
    handedOut: handedOut.map((line) => line.replace(site.origin, '')),
    downloads: downloads(),
  };
}

test('a gone page that a list on another origin names after its download, which adds the step role, is downloaded again and handed out as gone once, and never as a failure', async (t) => {
  assert.deepEqual(await namedAgain(t, () => ({})), {
    handedOut: ['gone /'],
    downloads: 2,
  });
});

test('a page that is gone when the crawl downloads it again for a role it adds, after it handed the page back, is no failure', async (t) => {
  const home = (downloads: number): Record<string, string> =>
    downloads === 1 ? { '/': '<p>The company.</p>' } : {};

  assert.deepEqual(await namedAgain(t, home), {
    handedOut: ['page /'],
    downloads: 2,
  });
});

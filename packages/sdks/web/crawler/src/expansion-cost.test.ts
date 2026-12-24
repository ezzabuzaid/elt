import assert from 'node:assert/strict';
import type { IncomingMessage, ServerResponse } from 'node:http';
import type { SocketAddress } from 'node:net';
import { test } from 'node:test';

import { TcpEndpoint } from '@zukhruf/net';
import { HttpServer, type HttpServing } from '@zukhruf/net/http';
import { TestClock } from '@zukhruf/testing/clock';
import got from 'got';

import {
  AdaptiveRevisit,
  type Crawl,
  FixedRevisit,
  LinkReader,
  ListingReader,
  Origins,
  PaginationReader,
  type SavedCrawl,
  applySnapshot,
  hour,
} from './index.ts';

const start = Date.UTC(2026, 0, 1);

// Got retries no network error, so a test's failure is its first answer.
const noRetries = got.extend({ retry: { limit: 0 } });

// As the startup-credits app: a list of programs links the home page of each
// company, and the crawl searches the home page one step for a program page.
function programs(origins: Origins) {
  return origins.crawler(
    noRetries,
    [
      new PaginationReader({ strategy: 'all' }),
      new ListingReader(),
      new LinkReader({ maxDepth: 0, maxPages: 0 }),
    ],
    new AdaptiveRevisit(),
  );
}

const expand = [new URLPattern({ pathname: '*startup*' })] as const;

// A website that logs "host path" for each request it is asked for and
// answers each path with its HTML, its own content type, or 404.
function website(
  log: string[],
  paths: () => Record<string, string | { type: string; body: string }>,
) {
  return (request: IncomingMessage, response: ServerResponse) => {
    log.push(`${String(request.headers.host)} ${String(request.url)}`);
    const answer = paths()[request.url ?? ''];
    if (answer === undefined) response.writeHead(404).end();
    else if (typeof answer === 'string')
      response.writeHead(200, { 'content-type': 'text/html' }).end(answer);
    else
      response.writeHead(200, { 'content-type': answer.type }).end(answer.body);
  };
}

const xml = (body: string) => ({ type: 'application/xml', body });

// A website whose robots.txt names a sitemap index of many child sitemaps,
// each with one page that expand does not match; only the last child lists
// a program page, as www.microsoft.com and aws.amazon.com do.
function large(origin: () => string, children: number) {
  const paths: Record<string, string | { type: string; body: string }> = {
    '/': '<p>A large company.</p>',
    '/robots.txt': {
      type: 'text/plain',
      body: `Sitemap: ${origin()}/sitemap-index.xml`,
    },
    '/sitemap-index.xml': xml(
      `<sitemapindex>${Array.from({ length: children }, (_, child) => `<sitemap><loc>${origin()}/sitemaps/${child}.xml</loc></sitemap>`).join('')}</sitemapindex>`,
    ),
    '/startups': '<p>Credits.</p>',
  };
  for (let child = 0; child < children; child++) {
    paths[`/sitemaps/${child}.xml`] = xml(
      `<urlset><url><loc>${origin()}/${child === children - 1 ? 'startups' : `product-${child}`}</loc></url></urlset>`,
    );
    paths[`/product-${child}`] = '<p>A product.</p>';
  }
  return paths;
}

// A website whose program page is only in the sitemap that its robots.txt names.
function small(origin: () => string) {
  return {
    '/': '<p>A small company.</p>',
    '/robots.txt': {
      type: 'text/plain',
      body: `Sitemap: ${origin()}/sitemap.xml`,
    },
    '/sitemap.xml': xml(
      `<urlset><url><loc>${origin()}/startup-program</loc></url></urlset>`,
    ),
    '/startup-program': '<p>Credits.</p>',
  };
}

// Each run of a crawl: the pages it handed back, and the log of every
// request and every handed-back page, "page URL", in order.
async function run(crawl: Crawl, log: string[]) {
  const pages: string[] = [];
  for await (const entry of crawl) {
    if ('error' in entry) throw entry.error;
    if ('response' in entry) {
      pages.push(entry.url);
      log.push(`page ${entry.url}`);
    }
  }
  return pages;
}

test("a small site's program page comes back in the first run, before the large site's child sitemaps are all read", async (t) => {
  const log: string[] = [];
  // The handler reads this serving's origin, so TypeScript cannot infer the
  // type of serve's generic call from its own initializer (TS7022).
  await using microsoft: HttpServing<SocketAddress> = await new HttpServer(
    website(log, () => large(() => microsoft.origin, 40)),
  ).serve(new TcpEndpoint());
  await using vercel: HttpServing<SocketAddress> = await new HttpServer(
    website(log, () => small(() => vercel.origin)),
  ).serve(new TcpEndpoint());
  await using list = await new HttpServer(
    website(log, () => ({
      '/programs': `<main><a href="${microsoft.origin}/">Microsoft</a><a href="${vercel.origin}/">Vercel</a></main>`,
    })),
  ).serve(new TcpEndpoint());
  await using clock = new TestClock(t, start);

  const pages = await clock.until(
    run(
      programs(new Origins(noRetries, null, clock)).crawl(
        [`${list.origin}/programs`],
        null,
        {
          signal: t.signal,
          include: [
            new URLPattern(`${microsoft.origin}/*`),
            new URLPattern(`${vercel.origin}/*`),
          ],
          expand,
        },
      ),
      log,
    ),
  );

  assert.ok(pages.includes(`${vercel.origin}/startup-program`), pages.join());
  const children = log.filter((line) => line.includes(' /sitemaps/'));
  assert.ok(children.length < 40, `${children.length} child sitemaps`);
});

test("the large site's other child sitemaps are read in later runs, each once, until its program page comes back, and their routes are recorded", async (t) => {
  const log: string[] = [];
  await using microsoft: HttpServing<SocketAddress> = await new HttpServer(
    website(log, () => large(() => microsoft.origin, 40)),
  ).serve(new TcpEndpoint());
  await using list = await new HttpServer(
    website(log, () => ({
      '/programs': `<main><a href="${microsoft.origin}/">Microsoft</a></main>`,
    })),
  ).serve(new TcpEndpoint());
  await using clock = new TestClock(t, start);
  const options = {
    signal: t.signal,
    include: [new URLPattern(`${microsoft.origin}/*`)] as const,
    expand,
  };
  const pages: string[] = [];
  const routes: string[] = [];
  const listingsWithoutNames: string[] = [];
  const sitemapsReadTwice: string[] = [];
  // Of each unfinished run that is not due again at once.
  const laterDues: (number | null)[] = [];
  let kept: SavedCrawl | null = null;
  let complete: boolean;
  let runs = 0;
  // Each run is a read of its own: its origins' records start from the last
  // read's, and each read spends a new expansion budget.
  let origins = new Origins(noRetries, null, clock);
  do {
    origins = new Origins(noRetries, origins.snapshot(), clock);
    const crawl = programs(origins).crawl(
      [`${list.origin}/programs`],
      kept,
      options,
    );
    await clock.until(
      (async () => {
        for await (const entry of crawl) {
          if ('error' in entry) throw entry.error;
          if ('response' in entry) pages.push(entry.url);
          if ('routes' in entry)
            for (const { listingUrl, readers } of entry.routes) {
              if (readers.includes(null)) listingsWithoutNames.push(listingUrl);
              for (const { url } of readers.flatMap((named) => named ?? []))
                routes.push(
                  `${new URL(listingUrl).pathname} ${new URL(url).pathname}`,
                );
            }
        }
      })(),
    );
    kept = applySnapshot(kept, crawl.snapshot());
    ({ complete } = crawl);
    runs++;
    // A crawl that the budget left unfinished is due again at once.
    const due = crawl.nextDue();
    if (!complete && (due === null || due > clock.Date.now()))
      laterDues.push(due);
    // Each run requests each child sitemap at most once.
    const children = log.filter((line) => line.includes(' /sitemaps/'));
    sitemapsReadTwice.push(
      ...children.filter((line, index) => children.indexOf(line) !== index),
    );
    log.length = 0;
  } while (!complete && runs < 20);

  assert.ok(complete, 'the crawl never completes');
  assert.deepEqual(listingsWithoutNames, []);
  assert.deepEqual(laterDues, []);
  assert.deepEqual(sitemapsReadTwice, []);
  assert.ok(runs > 1, `${runs} runs`);
  assert.ok(pages.includes(`${microsoft.origin}/startups`), pages.join());
  const indexed = Array.from(
    { length: 40 },
    (_, child) => `/sitemap-index.xml /sitemaps/${child}.xml`,
  );
  assert.deepEqual(
    indexed.filter((route) => !routes.includes(route)),
    [],
  );
  assert.ok(routes.includes('/sitemaps/39.xml /startups'), routes.join('\n'));
});

test("origins take turns: one starting site's many child sitemaps do not hold up another site's page", async (t) => {
  const log: string[] = [];
  await using microsoft: HttpServing<SocketAddress> = await new HttpServer(
    website(log, () => large(() => microsoft.origin, 40)),
  ).serve(new TcpEndpoint());
  await using vercel: HttpServing<SocketAddress> = await new HttpServer(
    website(log, () => ({
      '/sitemap-index.xml': xml(
        `<sitemapindex><sitemap><loc>${vercel.origin}/pages.xml</loc></sitemap></sitemapindex>`,
      ),
      '/pages.xml': xml(
        `<urlset><url><loc>${vercel.origin}/startups</loc></url></urlset>`,
      ),
      '/startups': '<p>Credits.</p>',
    })),
  ).serve(new TcpEndpoint());
  await using clock = new TestClock(t, start);

  // Starting origins are not budgeted, so the large site's index is read
  // whole in this run.
  await clock.until(
    run(
      new Origins(noRetries, null, clock)
        .crawler(noRetries, [new ListingReader()], new AdaptiveRevisit())
        .crawl(
          [
            `${microsoft.origin}/sitemap-index.xml`,
            `${vercel.origin}/sitemap-index.xml`,
          ],
          null,
          {
            signal: t.signal,
            include: [new URLPattern(`${vercel.origin}/*`)],
          },
        ),
      log,
    ),
  );

  const handed = log.indexOf(`page ${vercel.origin}/startups`);
  const lastChild = log.indexOf(
    `${new URL(microsoft.origin).host} /sitemaps/39.xml`,
  );
  assert.notStrictEqual(handed, -1, log.join('\n'));
  assert.notStrictEqual(lastChild, -1, log.join('\n'));
  assert.ok(handed < lastChild, log.join('\n'));
});

test('a second expanded site whose robots.txt names no sitemap gets its /sitemap.xml guess, after another site read a sitemap', async (t) => {
  await using vercel: HttpServing<SocketAddress> = await new HttpServer(
    website([], () => small(() => vercel.origin)),
  ).serve(new TcpEndpoint());
  await using pinecone: HttpServing<SocketAddress> = await new HttpServer(
    website([], () => ({
      '/': '<p>Pinecone.</p>',
      '/robots.txt': { type: 'text/plain', body: 'User-agent: *\nAllow: /' },
      '/sitemap.xml': xml(
        `<urlset><url><loc>${pinecone.origin}/startup-program/</loc></url></urlset>`,
      ),
      '/startup-program/': '<p>Credits.</p>',
    })),
  ).serve(new TcpEndpoint());
  await using list = await new HttpServer(
    website([], () => ({
      '/programs': `<main><a href="${vercel.origin}/">Vercel</a><a href="${pinecone.origin}/">Pinecone</a></main>`,
    })),
  ).serve(new TcpEndpoint());
  await using clock = new TestClock(t, start);

  const pages = await clock.until(
    run(
      programs(new Origins(noRetries, null, clock)).crawl(
        [`${list.origin}/programs`],
        null,
        {
          signal: t.signal,
          include: [
            new URLPattern(`${vercel.origin}/*`),
            new URLPattern(`${pinecone.origin}/*`),
          ],
          expand,
        },
      ),
      [],
    ),
  );

  assert.ok(
    pages.includes(`${pinecone.origin}/startup-program/`),
    pages.join(),
  );
});

test('a run that continues a crawl held back by the budget reads its list again when the list is due, and the new row comes back before the held sitemaps are read', async (t) => {
  const log: string[] = [];
  await using microsoft: HttpServing<SocketAddress> = await new HttpServer(
    website(log, () => large(() => microsoft.origin, 40)),
  ).serve(new TcpEndpoint());
  await using vercel: HttpServing<SocketAddress> = await new HttpServer(
    website(log, () => small(() => vercel.origin)),
  ).serve(new TcpEndpoint());
  let rows = `<a href="${microsoft.origin}/">Microsoft</a>`;
  await using list = await new HttpServer(
    website(log, () => ({ '/programs': `<main>${rows}</main>` })),
  ).serve(new TcpEndpoint());
  await using clock = new TestClock(t, start);
  // The list is due every hour, as the startup-credits app reads its lists.
  const crawler = new Origins(noRetries, null, clock).crawler(
    noRetries,
    [
      new PaginationReader({ strategy: 'all' }),
      new ListingReader(),
      new LinkReader({ maxDepth: 0, maxPages: 0 }),
    ],
    new FixedRevisit({ every: hour }),
  );
  const options = {
    signal: t.signal,
    include: [
      new URLPattern(`${microsoft.origin}/*`),
      new URLPattern(`${vercel.origin}/*`),
    ] as const,
    expand,
  };
  const first = crawler.crawl([`${list.origin}/programs`], null, options);
  await clock.until(run(first, log));
  const kept = applySnapshot(null, first.snapshot());
  assert.equal(first.complete, false);
  // An hour later, the list has a new row.
  await clock.setSystemTime(clock.Date.now() + hour);
  rows += `<a href="${vercel.origin}/">Vercel</a>`;
  log.length = 0;

  const second = crawler.crawl([`${list.origin}/programs`], kept, options);
  const pages = await clock.until(run(second, log));

  assert.ok(pages.includes(`${vercel.origin}/startup-program`), pages.join());
  assert.equal(second.complete, false, 'the held sitemaps remain');
  // The list is due again an hour after the run that read it, not after the
  // run that started the crawl.
  await clock.setSystemTime(clock.Date.now() + 60_000);
  log.length = 0;
  await clock.until(
    run(
      crawler.crawl(
        [`${list.origin}/programs`],
        applySnapshot(kept, second.snapshot()),
        options,
      ),
      log,
    ),
  );
  assert.ok(!log.some((line) => line.endsWith(' /programs')), log.join('\n'));
});

test('a run that continues a crawl at once does not read its list again before the list is due', async (t) => {
  const log: string[] = [];
  await using microsoft: HttpServing<SocketAddress> = await new HttpServer(
    website(log, () => large(() => microsoft.origin, 40)),
  ).serve(new TcpEndpoint());
  await using list = await new HttpServer(
    website(log, () => ({
      '/programs': `<main><a href="${microsoft.origin}/">Microsoft</a></main>`,
    })),
  ).serve(new TcpEndpoint());
  await using clock = new TestClock(t, start);
  const crawler = new Origins(noRetries, null, clock).crawler(
    noRetries,
    [
      new PaginationReader({ strategy: 'all' }),
      new ListingReader(),
      new LinkReader({ maxDepth: 0, maxPages: 0 }),
    ],
    new FixedRevisit({ every: hour }),
  );
  const options = {
    signal: t.signal,
    include: [new URLPattern(`${microsoft.origin}/*`)] as const,
    expand,
  };
  const first = crawler.crawl([`${list.origin}/programs`], null, options);
  await clock.until(run(first, log));
  log.length = 0;

  await clock.until(
    run(
      crawler.crawl(
        [`${list.origin}/programs`],
        applySnapshot(null, first.snapshot()),
        options,
      ),
      log,
    ),
  );

  assert.ok(!log.some((line) => line.endsWith(' /programs')), log.join('\n'));
});

import assert from 'node:assert/strict';
import type { IncomingMessage, ServerResponse } from 'node:http';
import type { SocketAddress } from 'node:net';
import { test } from 'node:test';

import { TcpEndpoint } from '@zukhruf/net';
import { HttpServer, type HttpServing } from '@zukhruf/net/http';
import got from 'got';

import {
  type Crawl,
  FixedRevisit,
  LinkReader,
  ListingReader,
  Origins,
  PaginationReader,
  applySnapshot,
  day,
  hour,
} from './index.ts';

// The real timers and a wall time of the test's own, which the test moves.
// The tests of one file run at the same time, so none mocks the global Date.
function wallClock(time = 0) {
  const clock = {
    time,
    Date: { now: () => clock.time },
    performance,
    setTimeout,
    clearTimeout,
  };
  return clock;
}

// Got retries no network error, so a test's failure is its first answer.
const noRetries = got.extend({ retry: { limit: 0 } });

// A website that logs "host path" for each request it is asked for and
// answers each path with its HTML, its own content type, or 404.
function website(
  log: string[],
  paths: () => Record<string, string | { type: string; body: string }>,
) {
  return (request: IncomingMessage, response: ServerResponse) => {
    log.push(`${request.headers.host} ${request.url}`);
    const answer = paths()[request.url ?? ''];
    if (answer === undefined) response.writeHead(404).end();
    else if (typeof answer === 'string')
      response.writeHead(200, { 'content-type': 'text/html' }).end(answer);
    else
      response.writeHead(200, { 'content-type': answer.type }).end(answer.body);
  };
}

const xml = (body: string) => ({ type: 'application/xml', body });

async function drain(crawl: Crawl) {
  for await (const entry of crawl) if ('error' in entry) throw entry.error;
}

test('a page that is due every hour is requested again in the next run while the expansion budget keeps the crawl unfinished', async (t) => {
  const clock = wallClock(Date.now());
  const log: string[] = [];
  // A large site whose robots.txt names 40 child sitemaps.
  await using microsoft = await new HttpServer(
    website(log, () => {
      const paths: Record<string, string | { type: string; body: string }> = {
        '/': '<p>A large company.</p>',
        '/robots.txt': {
          type: 'text/plain',
          body: `Sitemap: ${microsoft.origin}/sitemap-index.xml`,
        },
        '/sitemap-index.xml': xml(
          `<sitemapindex>${Array.from({ length: 40 }, (_, child) => `<sitemap><loc>${microsoft.origin}/sitemaps/${child}.xml</loc></sitemap>`).join('')}</sitemapindex>`,
        ),
      };
      for (let child = 0; child < 40; child++)
        paths[`/sitemaps/${child}.xml`] = xml('<urlset></urlset>');
      return paths;
    }),
  ).serve(new TcpEndpoint());
  await using news = await new HttpServer(
    website(log, () => ({ '/credits': '<p>Credits.</p>' })),
  ).serve(new TcpEndpoint());
  await using list = await new HttpServer(
    website(log, () => ({
      '/programs': `<main><a href="${microsoft.origin}/">Microsoft</a><a href="${news.origin}/credits">Credits</a></main>`,
    })),
  ).serve(new TcpEndpoint());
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
      new URLPattern(`${news.origin}/*`),
    ] as const,
    expand: [new URLPattern({ pathname: '*startup*' })] as const,
  };
  const first = crawler.crawl([`${list.origin}/programs`], null, options);
  await drain(first);
  assert.equal(first.complete, false);
  clock.time += hour;
  log.length = 0;

  const second = crawler.crawl(
    [`${list.origin}/programs`],
    applySnapshot(null, first.snapshot()),
    options,
  );
  await drain(second);

  assert.ok(
    log.includes(`${new URL(news.origin).host} /credits`),
    log.join('\n'),
  );
  assert.equal(second.complete, false, 'the held sitemaps remain');
});

test('a new crawl does not request a starting URL that is not due', async (t) => {
  const log: string[] = [];
  // The handler reads this serving's origin, so TypeScript cannot infer the
  // type of serve's generic call from its own initializer (TS7022).
  await using site: HttpServing<SocketAddress> = await new HttpServer(
    website(log, () => ({
      '/sitemap.xml': xml(
        `<urlset><url><loc>${site.origin}/post</loc></url></urlset>`,
      ),
      '/post': '<p>A post.</p>',
    })),
  ).serve(new TcpEndpoint());
  const crawler = new Origins(noRetries, null, globalThis).crawler(
    noRetries,
    [new ListingReader()],
    new FixedRevisit({ every: day }),
  );
  const options = { signal: t.signal };
  const first = crawler.crawl([`${site.origin}/sitemap.xml`], null, options);
  await drain(first);
  assert.equal(first.complete, true);
  log.length = 0;

  await drain(
    crawler.crawl(
      [`${site.origin}/sitemap.xml`],
      applySnapshot(null, first.snapshot()),
      options,
    ),
  );

  assert.deepEqual(log, []);
});

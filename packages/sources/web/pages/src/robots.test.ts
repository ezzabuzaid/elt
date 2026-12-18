import assert from 'node:assert/strict';
import type { ServerResponse } from 'node:http';
import { join } from 'node:path';
import { test } from 'node:test';

import { SemaphoreSlim } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { TcpEndpoint } from '@zukhruf/net';
import { HttpServer } from '@zukhruf/net/http';
import { Sqlite } from '@zukhruf/testing/sqlite';

import { Connection, Copy, Pipeline } from '@eltjs/elt';
import { SQLiteDestination, SQLiteSyncHistory } from '@eltjs/elt-sqlite';
import { AlwaysRevisit, ListingReader } from '@eltjs/sdk-web-crawler';

import { ArticleExtractor } from './article-extractor.ts';
import { withWarehouse } from './testing/warehouse.ts';
import { WebSource } from './web-source.ts';
import { WebStream } from './web-stream.ts';

const userAgent =
  'WhatIsGoingOn/0.1 (+https://github.com/ezzabuzaid/what-is-going-on)';

test('every request carries the user agent that the host gives', async (t) => {
  await using cache = await new TemporaryFiles().directory('web-cache-');
  const agents = new Map<string, string | undefined>();
  await using upstream = await new HttpServer((request, response) => {
    assert.ok(request.url);
    agents.set(request.url, request.headers['user-agent']);
    site(request.url, response, 'User-agent: *\nAllow: /\n');
  }).serve(new TcpEndpoint());
  await using database = await new Sqlite().database();

  const result = await crawl(
    upstream.origin,
    cache.path,
    database.path,
    userAgent,
    t.signal,
  );

  assert.equal(result, 1);
  assert.deepEqual(Object.fromEntries(agents), {
    '/robots.txt': userAgent,
    '/feed.xml': userAgent,
    '/report': userAgent,
  });
});

test('omitting the user agent sends no header and follows the default robots.txt group', async (t) => {
  await using cache = await new TemporaryFiles().directory('web-cache-');
  const agents = new Map<string, string | undefined>();
  await using upstream = await new HttpServer((request, response) => {
    assert.ok(request.url);
    agents.set(request.url, request.headers['user-agent']);
    site(
      request.url,
      response,
      'User-agent: WhatIsGoingOn\nAllow: /\n\nUser-agent: *\nDisallow: /report\n',
    );
  }).serve(new TcpEndpoint());
  await using database = await new Sqlite().database();

  const result = await crawl(
    upstream.origin,
    cache.path,
    database.path,
    undefined,
    t.signal,
  );

  assert.equal(result, 0);
  assert.deepEqual(Object.fromEntries(agents), {
    '/robots.txt': undefined,
    '/feed.xml': undefined,
  });
});

test('a robots.txt group for the product token disallows the crawl, although the * group allows it', async (t) => {
  await using cache = await new TemporaryFiles().directory('web-cache-');
  const requests: string[] = [];
  await using upstream = await new HttpServer((request, response) => {
    assert.ok(request.url);
    requests.push(request.url);
    site(
      request.url,
      response,
      'User-agent: WhatIsGoingOn\nDisallow: /\n\nUser-agent: *\nAllow: /\n',
    );
  }).serve(new TcpEndpoint());
  await using database = await new Sqlite().database();

  const result = await crawl(
    upstream.origin,
    cache.path,
    database.path,
    userAgent,
    t.signal,
  );

  assert.equal(result, 0);
  assert.deepEqual(requests, ['/robots.txt']);
});

test('a robots.txt group for another crawler only does not stop the crawl', async (t) => {
  await using cache = await new TemporaryFiles().directory('web-cache-');
  const requests: string[] = [];
  await using upstream = await new HttpServer((request, response) => {
    assert.ok(request.url);
    requests.push(request.url);
    site(request.url, response, 'User-agent: ClaudeBot\nDisallow: /\n');
  }).serve(new TcpEndpoint());
  await using database = await new Sqlite().database();

  const result = await crawl(
    upstream.origin,
    cache.path,
    database.path,
    userAgent,
    t.signal,
  );

  assert.equal(result, 1);
  assert.deepEqual(requests, ['/robots.txt', '/feed.xml', '/report']);
});

test('Content-Signal search=no in the * group leaves the whole origin out', async (t) => {
  await using cache = await new TemporaryFiles().directory('web-cache-');
  const requests: string[] = [];
  await using upstream = await new HttpServer((request, response) => {
    assert.ok(request.url);
    requests.push(request.url);
    site(
      request.url,
      response,
      'User-agent: *\nContent-Signal: search=no\nAllow: /\n',
    );
  }).serve(new TcpEndpoint());
  await using database = await new Sqlite().database();

  const result = await crawl(
    upstream.origin,
    cache.path,
    database.path,
    userAgent,
    t.signal,
  );

  assert.equal(result, 0);
  assert.deepEqual(requests, ['/robots.txt']);
});

test('Content-Signal that allows search and refuses AI training does not stop the crawl', async (t) => {
  await using cache = await new TemporaryFiles().directory('web-cache-');
  const requests: string[] = [];
  await using upstream = await new HttpServer((request, response) => {
    assert.ok(request.url);
    requests.push(request.url);
    site(
      request.url,
      response,
      'User-agent: *\nContent-Signal: search=yes, ai-train=no\nAllow: /\n',
    );
  }).serve(new TcpEndpoint());
  await using database = await new Sqlite().database();

  const result = await crawl(
    upstream.origin,
    cache.path,
    database.path,
    userAgent,
    t.signal,
  );

  assert.equal(result, 1);
  assert.deepEqual(requests, ['/robots.txt', '/feed.xml', '/report']);
});

// A site whose feed lists one article, and whose robots.txt is the given text.
function site(url: string, response: ServerResponse, robots: string) {
  if (url === '/robots.txt')
    response.writeHead(200, { 'content-type': 'text/plain' }).end(robots);
  else if (url === '/feed.xml')
    response
      .writeHead(200, { 'content-type': 'application/rss+xml' })
      .end('<rss><channel><item><link>/report</link></item></channel></rss>');
  else if (url === '/report')
    response
      .writeHead(200, { 'content-type': 'text/html' })
      .end(
        '<article><p>The field report explains the published observations in full.</p></article>',
      );
  else response.writeHead(404).end();
}

// One incremental run over the site's feed; the count of records it wrote.
async function crawl(
  origin: string,
  cache: string,
  database: string,
  agent: string | undefined,
  signal: AbortSignal,
) {
  const source = new WebSource({
    cachePath: join(cache, 'web-http.sqlite'),
    userAgent: agent,
    streams: [
      {
        stream: new WebStream({
          name: 'articles',
          primaryKey: ['pageUrl'],
          readers: [new ListingReader()],
          revisit: new AlwaysRevisit(),
          extractor: new ArticleExtractor(),
        }),
        inputs: [`${origin}/feed.xml`],
      },
    ],
  });
  const destination = withWarehouse(new SQLiteDestination({ path: database }));
  const [result] = await new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name: 'web',
        source,
        destination,
        steps: (await source.discover({ signal })).streams.map(
          (stream) =>
            new Copy(stream, destination.table(stream.name), {
              id: `web:${stream.name}`,
              syncMode: 'incremental',
              destinationSyncMode: 'append_dedup',
            }),
        ),
      }),
    ],
    admission: new SemaphoreSlim(1),
  }).run();
  return result?.count;
}

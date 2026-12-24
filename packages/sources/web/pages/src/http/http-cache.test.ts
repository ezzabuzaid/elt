import assert from 'node:assert/strict';
import { readdir, stat } from 'node:fs/promises';
import { join } from 'node:path';
import { gzipSync } from 'node:zlib';

import { TemporaryFiles } from '@zukhruf/fs';
import { TcpEndpoint } from '@zukhruf/net';
import { HttpServer } from '@zukhruf/net/http';
import { test } from '@zukhruf/parameterized-test';
import { Command, ExitError } from '@zukhruf/process';
import { RollbackJournal, open } from '@zukhruf/sqlite-open';
import { Sqlite } from '@zukhruf/testing/sqlite';

// Runs a program in a Node process of its own, in cwd, and gives what it
// printed. The signal of the test ends the process at the test's limit.
async function node(
  args: readonly string[],
  cwd: string,
  signal: AbortSignal,
): Promise<string> {
  const run = await new Command(process.execPath, args, {
    name: 'node',
    env: process.env,
    clock: globalThis,
    cwd,
  }).run({ signal });
  if (run.exitCode !== 0) throw new ExitError('node', run);
  return run.stdout;
}

// A new Node process for each scan proves the production cache survives restart.
const scan = `
import { SemaphoreSlim } from ${JSON.stringify(import.meta.resolve('@zukhruf/async'))};
import { ArticleExtractor } from ${JSON.stringify(import.meta.resolve('@eltjs/source-web-pages/article-extractor'))};
import { WebSource } from ${JSON.stringify(import.meta.resolve('@eltjs/source-web-pages/web-source'))};
import { WebStream } from ${JSON.stringify(import.meta.resolve('@eltjs/source-web-pages/web-stream'))};
import { AlwaysRevisit, ArchiveReader, LinkReader, ListingReader, PaginationReader } from ${JSON.stringify(import.meta.resolve('@eltjs/sdk-web-crawler'))};
import { Connection, Copy, Pipeline } from ${JSON.stringify(import.meta.resolve('@eltjs/elt'))};
import { SQLiteDestination, SQLiteSyncHistory, warehouse } from ${JSON.stringify(import.meta.resolve('@eltjs/elt-sqlite'))};
import { open } from ${JSON.stringify(import.meta.resolve('@zukhruf/sqlite-open'))};
const [input, path, id, syncMode, cachePath] = process.argv.slice(1);
const stream = new WebStream({
  name: 'articles',
  primaryKey: ['pageUrl'],
  readers: [new ListingReader(), new ArchiveReader(), new PaginationReader(), new LinkReader({ maxDepth: 3, maxPages: 100 })],
  revisit: new AlwaysRevisit(),
  extractor: new ArticleExtractor(),
});
const source = new WebSource({ streams: [{ stream, inputs: [input] }], cachePath, userAgent: 'elt-test/1.0' });
const destination = new SQLiteDestination({ path });
{ using database = open(destination.path); warehouse.apply(database, { rows: 'keep' }); }
const history = new SQLiteSyncHistory();
const result = await new Pipeline({ admission: new SemaphoreSlim(1), clock: globalThis, history, connections: [new Connection({
  name: 'web', source, destination,
  steps: [new Copy({ name: 'articles' }, destination.table('articles'), {
    id, syncMode, destinationSyncMode: syncMode === 'full_refresh' ? 'overwrite' : 'append_dedup',
  })],
})] }).run();
process.stdout.write(JSON.stringify(result.map(row => row.count)));
`;

test('HTTP resource scope exit cancels a request that waits for its origin, without caller cancellation', async (t) => {
  const requests: string[] = [];
  await using upstream = await new HttpServer((request, response) => {
    assert.ok(request.url);
    requests.push(request.url);
    response.end('ready');
  }).serve(new TcpEndpoint());
  await using directory = await new TemporaryFiles().directory('web-http-');
  await node(
    [
      '--input-type=module',
      '--eval',
      `
import assert from 'node:assert/strict';
import { setImmediate } from 'node:timers/promises';
import { WebClient } from ${JSON.stringify(new URL('./web-http.ts', import.meta.url).href)};
const [origin, cachePath] = process.argv.slice(1);
const rejected = [];
{
  await using client = await WebClient.open(cachePath, 'elt-test/1.0', undefined, globalThis);
  assert.equal(client.signal.aborted, false);
  await client.http(origin + '/first', { signal: client.signal });
  await client.http(origin + '/second', { signal: client.signal });
  rejected.push(assert.rejects(
    client.http(origin + '/queued', { signal: client.signal }),
    { name: 'AbortError' },
  ));
  await setImmediate();
}
await Promise.all(rejected);
`,
      upstream.origin,
      join(directory.path, 'web-http.sqlite'),
    ],
    directory.path,
    t.signal,
  );
  // The client reads the origin's robots.txt first; the third request waits the origin's delay when the scope ends.
  assert.deepEqual(requests, ['/robots.txt', '/first', '/second']);
});

test('production cache survives process restarts, revalidates fresh responses and rebuilds fresh checkpoints', async (t) => {
  let revision = 1;
  let freshness = 3600;
  let storable = true;
  const requests: {
    path: string;
    conditional: string | undefined;
    status: number;
  }[] = [];
  await using upstream = await new HttpServer((request, response) => {
    const path = request.url ?? '/';
    const modified = new Date(Date.UTC(2026, 9, revision)).toUTCString();
    const etag = `"${revision}"`;
    response.setHeader(
      'cache-control',
      path === '/private' || !storable
        ? 'no-store'
        : `public, max-age=${freshness}`,
    );
    // The site has no robots.txt.
    if (path === '/robots.txt') {
      response.writeHead(404).end();
      return;
    }
    if (path === '/modified') response.setHeader('last-modified', modified);
    else if (path !== '/unvalidated') response.setHeader('etag', etag);
    const conditional =
      request.headers['if-none-match'] ?? request.headers['if-modified-since'];
    assert.ok(!Array.isArray(conditional));
    const unchanged =
      storable &&
      (path === '/modified' ? conditional === modified : conditional === etag);
    const status = unchanged ? 304 : 200;
    requests.push({ path, conditional, status });
    if (unchanged) response.writeHead(304).end();
    else if (path === '/feed.xml')
      response
        .writeHead(200, { 'content-type': 'application/rss+xml' })
        .end(
          '<rss><channel>' +
            ['/etag', '/modified', '/unvalidated', '/private', '/empty']
              .map((url) => '<item><link>' + url + '</link></item>')
              .join('') +
            '</channel></rss>',
        );
    else if (path === '/empty')
      response.writeHead(200, { 'content-type': 'text/html' }).end();
    else {
      const body = `<article><h1>${path}</h1><p>Published report revision ${revision}.</p></article>`;
      if (path === '/etag') response.setHeader('content-encoding', 'gzip');
      response
        .writeHead(200, { 'content-type': 'text/html' })
        .end(path === '/etag' ? gzipSync(body) : body);
    }
  }).serve(new TcpEndpoint());
  await using database = await new Sqlite().database();
  await using directory = await new TemporaryFiles().directory('web-cache-');
  await using cwd = await new TemporaryFiles().directory('web-cwd-');
  const cachePath = join(directory.path, 'http', 'web-http.sqlite');
  // A run into the file at path, which keeps the copy's checkpoint.
  async function run(
    path = database.path,
    syncMode = 'incremental',
  ): Promise<unknown> {
    requests.length = 0;
    const printed = await node(
      [
        '--input-type=module',
        '--eval',
        scan,
        `${upstream.origin}/feed.xml`,
        path,
        'articles',
        syncMode,
        cachePath,
      ],
      cwd.path,
      t.signal,
    );
    assert.equal(requests.length, 6);
    return JSON.parse(printed);
  }
  assert.deepEqual(await run(), [4]);
  assert.ok(
    requests.every(
      (row) => row.status === 200 && row.conditional === undefined,
    ),
  );
  assert.equal((await stat(cachePath)).mode & 0o777, 0o600);
  assert.equal((await stat(join(directory.path, 'http'))).mode & 0o777, 0o700);
  // The host chose where the cache lives, so nothing lands in the working directory.
  assert.deepEqual(await readdir(cwd.path), []);
  using cache = open(cachePath, { journal: new RollbackJournal() });
  freshness = 7200;
  assert.deepEqual(await run(), [0]);
  for (const row of cache.prepare('SELECT value FROM keyv').all()) {
    assert.strictEqual(typeof row.value, 'string');
    const value = String(row.value);
    // The rules of robots.txt last 24 hours, so this run does not revalidate it.
    if (value.includes('/robots.txt"')) continue;
    assert.match(value, /public, max-age=7200/);
  }
  for (const path of ['/feed.xml', '/etag', '/modified', '/empty'])
    assert.equal(requests.find((row) => row.path === path)?.status, 304);
  for (const path of ['/unvalidated', '/private']) {
    assert.equal(requests.find((row) => row.path === path)?.status, 200);
    assert.equal(
      requests.find((row) => row.path === path)?.conditional,
      undefined,
    );
  }
  assert.deepEqual(await run(`${database.path}.fresh`), [4]);
  assert.equal(requests.find((row) => row.path === '/etag')?.status, 304);
  assert.deepEqual(await run(database.path, 'full_refresh'), [4]);
  revision++;
  assert.deepEqual(await run(), [4]);
  assert.ok(requests.every((row) => row.status === 200));
  for (const row of database.connection
    .prepare('SELECT textContent FROM articles')
    .all()) {
    assert.strictEqual(typeof row.textContent, 'string');
    assert.match(String(row.textContent), /Published report revision 2\.$/);
  }
  storable = false;
  assert.deepEqual(await run(), [0]);
  // The rules of robots.txt last 24 hours, so its response is not asked again and stays.
  assert.equal(
    cache
      .prepare(
        `SELECT count(*) AS count FROM keyv WHERE value NOT LIKE '%/robots.txt"%'`,
      )
      .get()?.count,
    0,
  );
  assert.deepEqual(await run(), [0]);
  assert.ok(
    requests.every(
      (row) => row.status === 200 && row.conditional === undefined,
    ),
  );
});

test('persistent HTTP cache respects negotiated Markdown and HTML metadata', async (t) => {
  let date = '2026-10-24';
  await using upstream = await new HttpServer((request, response) => {
    response.setHeader('cache-control', 'public, max-age=3600');
    if (request.url === '/feed.xml') {
      response
        .writeHead(200, { 'content-type': 'application/rss+xml' })
        .end(
          '<rss><channel><item><link>/article</link></item></channel></rss>',
        );
      return;
    }
    const native = request.headers.accept?.startsWith('text/markdown');
    const etag = native ? '"native"' : `"${date}"`;
    response.setHeader('vary', 'Accept');
    response.setHeader('etag', etag);
    if (request.headers['if-none-match'] === etag)
      response.writeHead(304).end();
    else if (native)
      response
        .writeHead(200, { 'content-type': 'text/markdown' })
        .end('# Field report\n\nPublisher Markdown.');
    else
      response
        .writeHead(200, { 'content-type': 'text/html' })
        .end(
          `<html><head><meta name="author" content="Lina"><meta property="article:published_time" content="${date}"></head><body><article><p>Publisher Markdown.</p></article></body></html>`,
        );
  }).serve(new TcpEndpoint());
  await using database = await new Sqlite().database();
  await using directory = await new TemporaryFiles().directory('web-cache-');
  for (const expected of [1, 0, 1]) {
    const printed = await node(
      [
        '--input-type=module',
        '--eval',
        scan,
        `${upstream.origin}/feed.xml`,
        database.path,
        'articles',
        'incremental',
        join(directory.path, 'web-http.sqlite'),
      ],
      directory.path,
      t.signal,
    );
    assert.deepEqual(JSON.parse(printed), [expected]);
    const article = database.connection
      .prepare('SELECT markdown, byline, publishedTime FROM articles')
      .get();
    assert.equal(article?.markdown, '# Field report\n\nPublisher Markdown.');
    assert.equal(article?.byline, 'Lina');
    assert.equal(article?.publishedTime, date);
    if (expected === 0) date = '2026-10-25';
  }
});

void test.each([false, true], (revalidate) =>
  test(`a shared cache write failure fails a ${revalidate ? '304' : 'cold'} scan`, async (t) => {
    let fail = !revalidate;
    await using database = await new Sqlite().database();
    await using directory = await new TemporaryFiles().directory('web-cache-');
    await using upstream = await new HttpServer((request, response) => {
      response.setHeader('cache-control', 'public, max-age=3600');
      if (request.url === '/feed.xml') {
        response
          .writeHead(200, { 'content-type': 'application/rss+xml' })
          .end(
            '<rss><channel><item><link>/article</link></item></channel></rss>',
          );
      } else {
        // A real schema fault at the storage boundary while the HTTP request is in flight.
        if (fail) {
          assert.equal(
            request.headers['if-none-match'],
            revalidate ? '"article"' : undefined,
          );
          using cache = open(join(directory.path, 'web-http.sqlite'), {
            journal: new RollbackJournal(),
          });
          cache.exec('DROP TABLE keyv');
        }
        response.setHeader('etag', '"article"');
        if (request.headers['if-none-match'] === '"article"') {
          response.writeHead(304).end();
          return;
        }
        response
          .writeHead(200, { 'content-type': 'text/html' })
          .end('<article><p>The article itself is readable.</p></article>');
      }
    }).serve(new TcpEndpoint());
    const run = () =>
      node(
        [
          '--input-type=module',
          '--eval',
          scan,
          `${upstream.origin}/feed.xml`,
          database.path,
          'articles',
          'incremental',
          join(directory.path, 'web-http.sqlite'),
        ],
        directory.path,
        t.signal,
      );
    if (revalidate) {
      await run();
      fail = true;
    }
    await assert.rejects(run(), {
      message: /no such table: keyv/,
      stderr: /PipelineError/,
    });
  }),
);

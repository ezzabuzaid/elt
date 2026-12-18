import assert from 'node:assert/strict';
import { join } from 'node:path';
import { test } from 'node:test';

import { SemaphoreSlim } from '@zukhruf/async';
import { CheckpointStore, ConsumerGroup } from '@zukhruf/checkpoint';
import { SqliteDatabase } from '@zukhruf/database/sqlite';
import { TemporaryFiles } from '@zukhruf/fs';
import { TcpEndpoint } from '@zukhruf/net';
import { HttpServer } from '@zukhruf/net/http';
import {
  type GroupedSnapshotIndex,
  MemoryGroupedSnapshotIndex,
} from '@zukhruf/snapshot-differential';
import { open } from '@zukhruf/sqlite-open';
import { Sqlite } from '@zukhruf/testing/sqlite';
import got, { type Got } from 'got';

import {
  Connection,
  Copy,
  CopyConfiguration,
  Pipeline,
  diffGroupedSnapshot,
  resumeGroupedSnapshot,
} from '@eltjs/elt';
import { SQLiteDestination, SQLiteSyncHistory } from '@eltjs/elt-sqlite';
import {
  type ArticlePage,
  HTMLExtraction,
  WebArticle,
} from '@eltjs/sdk-web-article';
import {
  AlwaysRevisit,
  ArchiveReader,
  LinkReader,
  ListingReader,
  PaginationReader,
} from '@eltjs/sdk-web-crawler';

import { ArticleExtractor } from './article-extractor.ts';
import { ListedPages } from './listed-pages.ts';
import { type ExtractorRun } from './record-extractor.ts';
import { withWarehouse } from './testing/warehouse.ts';
import { WebSource } from './web-source.ts';
import { WebStream } from './web-stream.ts';

test('committed groups skip extraction after 304 and identical 200, but fresh and full scans extract', async (t) => {
  await using cache = await new TemporaryFiles().directory('web-cache-');
  let revision = 1;
  let extractions = 0;
  let revalidated = 0;
  class CountedHTML extends HTMLExtraction {
    override async extract(page: ArticlePage, signal: AbortSignal) {
      extractions++;
      return super.extract(page, signal);
    }
  }
  await using upstream = await new HttpServer((request, response) => {
    response.setHeader('etag', `"${revision}"`);
    response.setHeader('cache-control', 'no-cache');
    if (request.headers['if-none-match'] === `"${revision}"`) {
      revalidated++;
      response.writeHead(304).end();
    } else {
      response
        .writeHead(200, { 'content-type': 'text/html' })
        .end(
          `<article><p>Published report revision ${revision}.</p></article>`,
        );
    }
  }).serve(new TcpEndpoint());
  const source = new WebSource({
    cachePath: join(cache.path, 'web-http.sqlite'),
    userAgent: 'elt-test/1.0',
    streams: [{ stream: articles(), inputs: [upstream.origin] }],
  });
  const stream = (await source.discover({ signal: t.signal })).get('articles');
  const incremental = new CopyConfiguration(stream, {
    syncMode: 'incremental',
    destinationSyncMode: 'append_dedup',
  });
  const full = new CopyConfiguration(stream, {
    syncMode: 'full_refresh',
    destinationSyncMode: 'overwrite',
  });
  const http = got.extend({
    cache: new Map(),
    headers: { 'cache-control': 'no-cache' },
  });
  const signal = t.signal;
  // The stream's checkpoint in a memory store: each scan claims it, and a
  // scan's STATE commits its map states.
  const group = new ConsumerGroup(
    'test',
    new CheckpointStore(new SqliteDatabase(open(':memory:'))),
  );
  const claim = () =>
    group.claim(
      { stream: 'articles', partition: '0' },
      { version: 1, encode: () => null, decode: () => null },
    );
  async function scan(
    snapshot: GroupedSnapshotIndex,
    configuration = incremental,
    client = http,
  ) {
    const states = await claim();
    const download = await new WebArticle([new CountedHTML()], client).download(
      upstream.origin,
      signal,
    );
    let committed = false;
    let records = 0;
    for await (const message of diffGroupedSnapshot(
      configuration,
      [
        {
          key: upstream.origin,
          fingerprint: download.fingerprint,
          async *records() {
            const article = await download.extract();
            if (article)
              yield {
                ...article,
                inputUrl: upstream.origin,
                pageUrl: upstream.origin,
                articleUrl: upstream.origin,
              };
          },
        },
      ],
      snapshot,
      states,
      // The web stream emits deletions, with the policy its source gives.
      { signal, policy: new ListedPages() },
    )) {
      if ('type' in message && message.type === 'STATE') {
        committed = true;
        await states.commit(null);
      }
      if ('data' in message) records++;
    }
    return { committed, records };
  }
  await using empty = new MemoryGroupedSnapshotIndex();
  const first = await scan(empty);
  assert.equal(first.records, 1);
  assert.equal(extractions, 1);
  assert.ok(first.committed);
  // The map states that the first STATE committed, read back from the store.
  await using resumed = await resumeGroupedSnapshot(incremental, await claim());
  const unchanged = await scan(resumed);
  assert.equal(unchanged.records, 0);
  assert.equal(extractions, 1);
  assert.equal(revalidated, 1);
  // Each diff leaves the snapshot of its scan in the index it was given.
  assert.equal((await scan(resumed, incremental, got)).records, 0);
  assert.equal(extractions, 1);
  revision++;
  const edited = await scan(resumed);
  assert.equal(edited.records, 1);
  assert.equal(extractions, 2);
  await using another = new MemoryGroupedSnapshotIndex();
  assert.equal((await scan(another)).records, 1);
  assert.equal(extractions, 3);
  assert.equal((await scan(resumed, full)).records, 1);
  assert.equal(extractions, 4);
});

test('restarted source keeps unchanged rows and detects listing metadata and article edits', async (t) => {
  await using cache = await new TemporaryFiles().directory('web-cache-');
  let lastModified = '2026-10-01';
  let revision = 1;
  await using upstream = await new HttpServer((request, response) => {
    if (request.url === '/sitemap.xml') {
      response
        .writeHead(200, { 'content-type': 'application/xml' })
        .end(
          `<urlset><url><loc>http://${request.headers.host}/article</loc><lastmod>${lastModified}</lastmod></url></urlset>`,
        );
    } else {
      response
        .writeHead(200, { 'content-type': 'text/html' })
        .end(
          `<article><p>Published report revision ${revision}.</p></article>`,
        );
    }
  }).serve(new TcpEndpoint());
  await using database = await new Sqlite().database();
  async function run() {
    const source = new WebSource({
      cachePath: join(cache.path, 'web-http.sqlite'),
      userAgent: 'elt-test/1.0',
      streams: [
        { stream: articles(), inputs: [`${upstream.origin}/sitemap.xml`] },
      ],
    });
    const destination = withWarehouse(
      new SQLiteDestination({ path: database.path }),
    );
    const history = new SQLiteSyncHistory();
    return new Pipeline({
      clock: globalThis,
      history,
      connections: [
        new Connection({
          name: 'web',
          source,
          destination,
          steps: [
            new Copy(
              (await source.discover({ signal: t.signal })).get('articles'),
              destination.table('articles'),
              {
                id: 'web:articles',
                syncMode: 'incremental',
                destinationSyncMode: 'append_dedup',
              },
            ),
          ],
        }),
      ],
      admission: new SemaphoreSlim(1),
    }).run();
  }
  assert.equal((await run())[0]?.count, 1);
  assert.equal((await run())[0]?.count, 0);
  lastModified = '2026-10-02';
  assert.equal((await run())[0]?.count, 1);
  assert.equal(
    database.connection.prepare('SELECT lastModified FROM articles').get()
      ?.lastModified,
    lastModified,
  );
  revision++;
  assert.equal((await run())[0]?.count, 1);
  assert.equal(
    database.connection.prepare('SELECT textContent FROM articles').get()
      ?.textContent,
    'Published report revision 2.',
  );
  assert.equal((await run())[0]?.count, 0);
});

test('an unchanged native-Markdown page requested again on a due visit loads nothing and is not extracted again', async (t) => {
  await using cache = await new TemporaryFiles().directory('web-cache-');
  const requests: string[] = [];
  let extractions = 0;
  class CountedArticles extends ArticleExtractor {
    override open(http: Got): ExtractorRun {
      const run = super.open(http);
      return {
        negotiation: run.negotiation,
        async read(response, signal) {
          const output = await run.read(response, signal);
          return {
            fingerprint: output.fingerprint,
            records() {
              extractions++;
              return output.records();
            },
          };
        },
      };
    }
  }
  await using upstream = await new HttpServer((request, response) => {
    if (request.url === '/robots.txt') response.writeHead(404).end();
    else if (request.url === '/sitemap.xml')
      response
        .writeHead(200, { 'content-type': 'application/xml' })
        .end(
          `<urlset><url><loc>http://${request.headers.host}/article</loc></url></urlset>`,
        );
    else if (request.headers.accept?.startsWith('text/markdown')) {
      requests.push('markdown');
      response
        .writeHead(200, { 'content-type': 'text/markdown' })
        .end('# Field report\n\nPublished observations.');
    } else {
      requests.push('html');
      response
        .writeHead(200, { 'content-type': 'text/html' })
        .end(
          '<meta name="author" content="Lina"><article><p>Published observations.</p></article>',
        );
    }
  }).serve(new TcpEndpoint());
  await using database = await new Sqlite().database();
  async function run() {
    const source = new WebSource({
      cachePath: join(cache.path, 'web-http.sqlite'),
      userAgent: 'elt-test/1.0',
      streams: [
        {
          stream: articles(new CountedArticles()),
          inputs: [`${upstream.origin}/sitemap.xml`],
        },
      ],
    });
    const destination = withWarehouse(
      new SQLiteDestination({ path: database.path }),
    );
    const history = new SQLiteSyncHistory();
    return new Pipeline({
      clock: globalThis,
      history,
      connections: [
        new Connection({
          name: 'web',
          source,
          destination,
          steps: [
            new Copy(
              (await source.discover({ signal: t.signal })).get('articles'),
              destination.table('articles'),
              {
                id: 'web:articles',
                syncMode: 'incremental',
                destinationSyncMode: 'append_dedup',
              },
            ),
          ],
        }),
      ],
      admission: new SemaphoreSlim(1),
    }).run();
  }
  assert.equal((await run())[0]?.count, 1);
  assert.equal(extractions, 1);
  assert.deepEqual(requests, ['markdown', 'html']);
  assert.equal(
    database.connection.prepare('SELECT byline FROM articles').get()?.byline,
    'Lina',
  );
  assert.equal((await run())[0]?.count, 0);
  assert.equal(extractions, 1);
  assert.deepEqual(requests, ['markdown', 'html', 'markdown', 'html']);
});

function articles(extractor = new ArticleExtractor()) {
  return new WebStream({
    name: 'articles',
    primaryKey: ['pageUrl'],
    readers: [
      new ListingReader(),
      new ArchiveReader(),
      new PaginationReader(),
      new LinkReader({ maxDepth: 3, maxPages: 100 }),
    ],
    // These tests are about one crawl's pages, so every crawl requests every page.
    revisit: new AlwaysRevisit(),
    extractor,
  });
}

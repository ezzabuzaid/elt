# Recipe: Sync again the next day

**Use case.** You load the posts of a blog today. Tomorrow you sync again. The second pipeline run must not extract every post again. It must load the posts that changed, and keep the rows of the others.

**What you need.** A `WebSource` in a pipeline whose destination keeps its checkpoints. The checkpoint keeps the crawl memento in the state of the source and a record of each URL in its `crawl` map state, so the next pipeline run knows each URL that the last crawl visited. The default revisit policy is `AdaptiveRevisit`.

## What the second pipeline run does

1. **The input is due as each other URL is.** With `AdaptiveRevisit`, the input is due one day after its last visit. Then the crawl downloads the sitemap or the feed again, and its readers find the pages.
2. **A page that is not due is a deferred page.** The crawl does not request it, and its rows stay. With `AdaptiveRevisit`, a page is due one day after its first visit. The interval then grows while the page does not change, up to 14 days. It moves toward one hour while the page changes.
3. **A sitemap can make a page due at once.** When the sitemap gives a page another `lastmod`, the crawl requests the page in this crawl.
4. **A due page uses the HTTP cache.** When the server gave an ETag or a `Last-Modified` date, the client asks the server whether the page changed. When the answer is 304, or the fingerprint is the same, the extractor does not extract the records again.
5. **A page that changed goes to the extractor.** Its records replace the old records of the page.

## The program

A blog has two posts, and its sitemap gives the date when each post last changed. On day 2, post 1 has a new version and a new `lastmod`. The pipeline reads the time on its clock, so the program gives a clock that is one day later on day 2.

```ts title="sync-again.ts"
import { once } from 'node:events';
import { createServer } from 'node:http';
import { join } from 'node:path';

import { SemaphoreSlim } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { open } from '@zukhruf/sqlite-open';

import { Connection, Copy, Pipeline } from '@eltjs/elt';
import {
  SQLiteDestination,
  SQLiteSyncHistory,
  warehouse,
} from '@eltjs/elt-sqlite';
import { ListingReader } from '@eltjs/sdk-web-crawler';
import { ArticleExtractor } from '@eltjs/source-web-pages/article-extractor';
import { WebSource } from '@eltjs/source-web-pages/web-source';
import { WebStream } from '@eltjs/source-web-pages/web-stream';

// A blog whose sitemap gives the date when each post last changed.
const posts = new Map([
  ['/posts/1', { lastmod: '2026-10-27', text: 'The first version of post 1.' }],
  ['/posts/2', { lastmod: '2026-10-27', text: 'Post 2 does not change.' }],
]);
let requested: string[] = [];
const server = createServer((request, response) => {
  const { pathname } = new URL(request.url ?? '/', origin);
  requested.push(pathname);
  const post = posts.get(pathname);
  if (pathname === '/sitemap.xml') {
    response.setHeader('content-type', 'application/xml');
    response.end(
      `<?xml version="1.0"?><urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">${[
        ...posts,
      ]
        .map(
          ([path, { lastmod }]) =>
            `<url><loc>${origin}${path}</loc><lastmod>${lastmod}</lastmod></url>`,
        )
        .join('')}</urlset>`,
    );
  } else if (post) {
    response.setHeader('content-type', 'text/html');
    response.end(
      `<title>${pathname}</title><article><p>${post.text} The blog keeps it for its readers.</p></article>`,
    );
  } else response.writeHead(404).end();
}).listen(0, '127.0.0.1');
await once(server, 'listening');
const address = server.address();
if (address === null || typeof address === 'string') throw new Error('No port');
const origin = `http://127.0.0.1:${address.port}`;

await using folder = await new TemporaryFiles().directory('web-');
const articles = join(folder.path, 'articles.sqlite');
const destination = new SQLiteDestination({ path: articles });
// The host applies the warehouse declaration before the first pass.
{
  using database = open(destination.path);
  warehouse.apply(database, { rows: 'keep' });
}
const source = new WebSource({
  streams: [
    {
      stream: new WebStream({
        name: 'articles',
        primaryKey: ['pageUrl'],
        readers: [new ListingReader()],
        extractor: new ArticleExtractor(),
      }),
      inputs: [`${origin}/sitemap.xml`],
    },
  ],
  cachePath: join(folder.path, 'web-http.sqlite'),
  userAgent: 'ExampleReader/1.0 (+https://example.com/contact)',
});
// The pipeline's clock. Day 2 is one day after day 1.
let days = 0;
const clock = {
  setTimeout,
  clearTimeout,
  performance,
  Date: { now: () => Date.now() + days * 86_400_000 },
};
const pipeline = new Pipeline({
  history: new SQLiteSyncHistory(),
  connections: [
    new Connection({
      name: 'web',
      source,
      destination,
      steps: [
        new Copy(
          (await source.discover()).get('articles'),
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
  clock,
  admission: new SemaphoreSlim(1),
});

async function sync(name: string) {
  requested = [];
  const [result] = await pipeline.run();
  const database = open(articles, { readOnly: true });
  const rows = database
    .prepare('SELECT pageUrl, textContent FROM articles ORDER BY pageUrl')
    .all()
    .map(
      (row) =>
        `${new URL(String(row.pageUrl)).pathname}: ${String(row.textContent).split('.')[0]}`,
    );
  database.close();
  console.log(name, { requested, loaded: result?.count, rows });
}

await sync('day 1');
days = 1;
posts.set('/posts/1', {
  lastmod: '2026-10-28',
  text: 'The second version of post 1.',
});
await sync('day 2');
server.close();
```

Output:

```
day 1 {
  requested: [ '/robots.txt', '/sitemap.xml', '/posts/1', '/posts/2' ],
  loaded: 2,
  rows: [
    '/posts/1: The first version of post 1',
    '/posts/2: Post 2 does not change'
  ]
}
day 2 {
  requested: [ '/robots.txt', '/sitemap.xml', '/posts/1', '/posts/2' ],
  loaded: 1,
  rows: [
    '/posts/1: The second version of post 1',
    '/posts/2: Post 2 does not change'
  ]
}
```

## Why it works

On day 2, the crawl knew both posts from their URL records in the checkpoint. One day had gone by, so the sitemap and both posts were due, and `robots.txt` was 24 hours old. Post 1 had changed, so the extractor read its new version. Post 2 had the same fingerprint, so the extractor did not extract its records again, and its row stayed. This blog gives no ETag and no `Last-Modified` date, so the crawl downloaded post 2 again. A page that is not due yet, for example one hour after its visit, is a deferred page: the crawl does not request it.

## Things to know

- **The host applies the warehouse declaration before the first pass.** `warehouse.apply(database, { rows: 'keep' })` of elt-sqlite makes the fixed tables and views of the file: the commit numbering, the sync history and the catalog. The checkpoint store makes its own two tables at the first load. A load, the sync history and the refresh of a view or computed dataset only check them, and throw `SchemaDriftError` when one is missing or stale ([elt-sqlite](../../../../../destinations/sqlite/README.md#checkpoints)).
- **A page that is gone, or read again, replaces its rows.** A page that answers 404 or 410 has its rows deleted, and a page that is read again loses the rows of the records it no longer gives. See [ADR 0019](../adr/0019-a-page-is-a-partition-whose-records-a-read-replaces.md).
- **A page that a listing no longer names keeps its rows.** It can still exist, so the crawl still requests it when it is due, and it loses its rows only once it is gone. See [ADR 0005](../adr/0005-an-absent-page-is-not-a-deletion.md). Each row has `loaded_at`, the time when elt last wrote it. A page that did not change is not written again, so `loaded_at` does not show when a crawl last saw the page.
- **An interrupted pipeline run continues.** The checkpoint keeps the crawl memento and the URL records of the frontier. The next pipeline run continues the same crawl, and it hands back the page that was in progress again. See [Resume an interrupted crawl](../../../../../sdks/web/crawler/docs/recipes/resume-an-interrupted-crawl.md).
- **A failed page keeps its rows.** The revisit policy makes it due again two hours later.
- **The state is in the checkpoint.** If you reset the copy, the next pipeline run requests every page again, and each revisit interval starts again from one day.
- **A full refresh requests every page.** With `syncMode: 'full_refresh'`, a read has no state, so its crawl knows no URL. The `revisit` policy of the web stream still says when the stream is due again.
- **To change when pages are due, give `revisit` to the web stream.** See the policies in the [crawler README](../../../../../sdks/web/crawler/README.md#revisits) and [Check some pages every hour and the rest by change](../../../../../sdks/web/crawler/docs/recipes/check-some-pages-every-hour.md).
- **The source does not sync by itself.** Your host starts each pipeline run. See [Refresh from a Sync button or a watch](./refresh-from-a-sync-button-or-a-watch.md).

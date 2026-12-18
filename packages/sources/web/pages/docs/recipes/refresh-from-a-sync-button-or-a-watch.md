# Recipe: Refresh from a Sync button or a watch

**Use case.** You want your copy of a website to stay current. You must select who starts each pipeline run: the user, a scheduler of the operating system, or a process that runs all the time. The source and its revisit policy do not start a pipeline run, and they use no cron.

**What you need.** A pipeline with a `WebSource`. Use `pipeline.run()` for one pipeline run. Use `pipeline.watch({ signal })` for a process that starts each pipeline run when a URL is due.

## Select how to start a pipeline run

| Trigger         | Call                                                       | When the next crawl starts                                                                                      |
| --------------- | ---------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------- |
| A Sync button   | `pipeline.run()`                                           | When the user presses the button. A due page waits until then.                                                  |
| cron or launchd | `pipeline.run()` in a short process                        | At the time that the schedule gives, for example each hour. A page that is not due yet stays out of that crawl. |
| A watch         | `pipeline.watch({ signal })` in a process that stays alive | At `crawl.nextDue()` of each input: the earliest time when a known URL is due, or when a block ends.            |

The revisit policy only gives each URL the time when it is due. A crawl requests the URLs that are due when it starts, whoever starts it.

## The program

A blog has two posts. Post 1 changes at each visit, and post 2 never changes. The web stream uses `FixedRevisit({ every: 10_000 })`, so each URL is due ten seconds after its visit. The crawl waits one second between two requests to the blog, so one crawl of the blog takes about three seconds. The program does one pipeline run, as a Sync button does. Then it watches for two passes, and stops the watch.

```ts title="sync-or-watch.ts"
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
import { FixedRevisit, ListingReader } from '@eltjs/sdk-web-crawler';
import { ArticleExtractor } from '@eltjs/source-web-pages/article-extractor';
import { WebSource } from '@eltjs/source-web-pages/web-source';
import { WebStream } from '@eltjs/source-web-pages/web-stream';

// A blog whose post 1 changes at each visit.
let edits = 0;
const server = createServer((request, response) => {
  const { pathname } = new URL(request.url ?? '/', origin);
  if (pathname === '/feed.json') {
    response.setHeader('content-type', 'application/feed+json');
    response.end(
      JSON.stringify({
        version: 'https://jsonfeed.org/version/1.1',
        title: 'Blog',
        items: [1, 2].map((n) => ({ id: `${n}`, url: `${origin}/posts/${n}` })),
      }),
    );
  } else if (pathname === '/posts/1' || pathname === '/posts/2') {
    const text =
      pathname === '/posts/1'
        ? `Post 1 has had ${++edits} edits.`
        : 'Post 2 does not change.';
    response.setHeader('content-type', 'text/html');
    response.end(
      `<title>${pathname}</title><article><p>${text} The blog keeps it for its readers.</p></article>`,
    );
  } else response.writeHead(404).end();
}).listen(0, '127.0.0.1');
await once(server, 'listening');
const address = server.address();
if (address === null || typeof address === 'string') throw new Error('No port');
const origin = `http://127.0.0.1:${address.port}`;

await using folder = await new TemporaryFiles().directory('web-');
const destination = new SQLiteDestination({
  path: join(folder.path, 'articles.sqlite'),
});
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
        revisit: new FixedRevisit({ every: 10_000 }),
        extractor: new ArticleExtractor(),
      }),
      inputs: [`${origin}/feed.json`],
    },
  ],
  cachePath: join(folder.path, 'web-http.sqlite'),
  userAgent: 'ExampleReader/1.0 (+https://example.com/contact)',
});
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
  clock: globalThis,
  admission: new SemaphoreSlim(1),
});

const started = performance.now();
const seconds = () => Math.round((performance.now() - started) / 1000);

// One pipeline run, as a Sync button starts it.
const [result] = await pipeline.run();
console.log(`sync button, at ${seconds()} s: ${result?.count} records`);

// A watch: it starts a pass at once, then each time a URL is due.
const stop = new AbortController();
let passes = 0;
for await (const event of pipeline.watch({ signal: stop.signal })) {
  if (event.kind !== 'pass') continue;
  passes++;
  console.log(
    `watch pass ${passes}, at ${seconds()} s: ${event.outcomes[0]?.count} records`,
  );
  if (passes === 2) stop.abort();
}
server.close();
```

Output (the times change from run to run):

```
sync button, at 3 s: 2 records
watch pass 1, at 3 s: 0 records
watch pass 2, at 12 s: 1 records
```

## Why it works

`pipeline.run()` does one pass and returns. Nothing starts the next pass until you call it again.

`pipeline.watch()` asks the source when to start each pass. `WebSource` starts with one pass for all its inputs. After each crawl, it reads `crawl.nextDue()`. The watch checks each second whether the earliest due time of all its inputs has passed, and then starts a pass. When the source has more than one web stream, each stream has its own due time, and a pass reads only the streams that are due.

The first watch pass started at once, just after the pass of the Sync button. No URL was due, so the pass requested nothing and loaded no records. The second watch pass started when the feed was due, ten seconds after its last visit. Post 1 had changed, so the pass loaded its new record. Post 2 had not changed, so the extractor did not extract its records again.

## Things to know

- **The host applies the warehouse declaration before the first pass.** `warehouse.apply(database, { rows: 'keep' })` of elt-sqlite makes the fixed tables and views of the file: the commit numbering, the sync history and the catalog. The checkpoint store makes its own two tables at the first load. A load, the sync history and the refresh of a view or computed dataset only check them, and throw `SchemaDriftError` when one is missing or stale ([elt-sqlite](../../../../../destinations/sqlite/README.md#checkpoints)).
- **Every pass requests only the URLs that are due.** With the default `AdaptiveRevisit`, a watch does not crawl again soon after a crawl. Its first wait is one day.
- **A watch does not wake for `AlwaysRevisit`.** Its URLs are due in every crawl, but they have no due time of their own. Only a failed or gone URL wakes the watch. Use `FixedRevisit` for a page that a watch must read on an interval.
- **A watch also waits out a block.** After a 429, `crawl.nextDue()` gives the end of the block. See [Crawl a website that rate-limits you](../../../../../sdks/web/crawler/docs/recipes/crawl-a-website-that-rate-limits-you.md).
- **A watch needs a process that stays alive.** If the process stops, the state still has each due time. The next `run()` or `watch()` reads them.
- **A pass that a scheduler starts too early does little.** It requests only the URLs that are due, and the input is a URL as the others are. The other pages are deferred pages, and their rows stay.

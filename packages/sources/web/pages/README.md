# Web pages

`WebSource` crawls chosen websites, sitemaps and feeds and extracts records from the pages it finds into its streams. A `WebStream` configures one stream: its name and primary key, the crawler readers that navigate, the URL patterns of the pages to extract, and the `RecordExtractor` that turns each page into records. This is the shape of Airbyte's `DeclarativeStream`: a configured instance with a paginator for navigation and a record extractor for behavior. The host gives each web stream its own inputs, and one source can give many web streams, as an Airbyte declarative source has many streams ([ADR 0010](./docs/adr/0010-a-web-source-gives-many-web-streams.md)). `ArticleExtractor` extracts one readable article per page, and `ProductExtractor` one product per shop page.

The words in these documents have one meaning each. See the glossary in [CONTEXT.md](./CONTEXT.md).

```ts
import { SemaphoreSlim } from '@zukhruf/async';
import { open } from '@zukhruf/sqlite-open';

import { Connection, Copy, Pipeline } from '@eltjs/elt';
import {
  SQLiteDestination,
  SQLiteSyncHistory,
  warehouse,
} from '@eltjs/elt-sqlite';
import {
  ArchiveReader,
  LinkReader,
  ListingReader,
  PaginationReader,
} from '@eltjs/sdk-web-crawler';
import { ArticleExtractor } from '@eltjs/source-web-pages/article-extractor';
import { WebSource } from '@eltjs/source-web-pages/web-source';
import { WebStream } from '@eltjs/source-web-pages/web-stream';

const source = new WebSource({
  streams: [
    {
      stream: new WebStream({
        name: 'articles',
        primaryKey: ['pageUrl'],
        readers: [
          new ListingReader(),
          new ArchiveReader(),
          new PaginationReader(),
          new LinkReader({ maxDepth: 3, maxPages: 100 }),
        ],
        include: [new URLPattern('https://www.anthropic.com/news/*')],
        extractor: new ArticleExtractor(),
      }),
      inputs: ['https://www.anthropic.com/'],
    },
  ],
  cachePath: './web-http.sqlite',
  userAgent: 'ExampleReader/1.0 (+https://example.com/contact)',
});
const destination = new SQLiteDestination({ path: './articles.sqlite' });
// The host applies the warehouse declaration before the first pass.
{
  using database = open(destination.path, { timeout: 30_000 });
  warehouse.apply(database, { rows: 'keep' });
}
const history = new SQLiteSyncHistory();

const pipeline = new Pipeline({
  clock: globalThis,
  history,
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
  admission: new SemaphoreSlim(1),
});

await pipeline.run({ signal: AbortSignal.timeout(120_000) });
```

Each web stream is its own stream of the catalog, with its own inputs as partitions, its own coverage and its own target. A marketplace, for example, gives a stream of its categories, read from its home page, and a stream of the listings of the categories that a user chose. Each input of a stream is crawled separately, and all the crawls of a read share the HTTP cache, the user agent and the record of each origin ([ADR 0014](./docs/adr/0014-the-crawls-of-a-read-share-the-record-of-each-origin.md)). A watch reads again only the streams that have a page due. A web stream takes its inputs as a list of URLs, or as a function that gives a `ReadonlySet<WebInput>`, which the source calls as each read opens and at each check of a watch; a host whose inputs change gives a function over its own store, and an input that it adds is crawled from its start in the pass that the next check asks for, after a pass that runs then ([ADR 0018](./docs/adr/0018-a-web-stream-reads-its-inputs-from-its-host-at-each-check.md)). Only `webInput(href)` makes a `WebInput`: an http or https URL in the form that the URL standard gives it. A stream may have no inputs, and then reads nothing. An input that is not an http or https URL makes the constructor or `webInput` throw `InputError`. The user chooses the inputs, so `failureType` gives `config` for it.

The example's publisher and path are caller configuration. The source contains no publisher rules. Omit `include` to extract every crawled page; a given `include` has at least one pattern. This filters extraction; the crawler still reads listings and downloads the link pages it admits. Give `expand` patterns when a list links home pages and the pages you want are on their websites or one link away: the crawler expands each such page one step and keeps only what matches `expand` (see [Search inside the sites a list links](../../../sdks/web/crawler/docs/recipes/search-inside-the-sites-a-list-links.md)). Omit `expand` to expand only the inputs' websites. The coverage of a stream names its `inputs`, its `include` and its `expand` patterns, each by the parts of the pattern, so a reader can tell that a page on another website came from expansion.

Every record of the stream carries the page's provenance: `inputUrl`, the chosen input and the partition key; `pageUrl`, the page URL as found; `listingUrl`, the listing that first supplied it; `lastModified`, the raw modification hint of that listing, such as a sitemap `lastmod` or an Atom `updated`; and `published`, the time that the listing says the page was published, such as an RSS `pubDate` or an Atom `published`, as a `date-time` in UTC, or null when the listing gives no date that `Date` can read ([ADR 0009](./docs/adr/0009-a-feed-gives-the-publication-time-as-provenance.md)). `listedVersions` is the language copies that the listing declares for the page, such as a sitemap's `<xhtml:link rel="alternate" hreflang>` elements, each `{ language, url }`; `ArticleExtractor` keeps the copies that the page itself declares in `localizedVersions`. A host joins the two lists to group a page with its copies ([ADR 0016](./docs/adr/0016-a-page-keeps-the-language-copies-that-it-and-its-listing-declare.md)). `published` is not the date of the page itself: `ArticleExtractor` keeps the date that the page declares, raw, in `publishedTime`, and the date that Defuddle finds in the page, the declared date or a date in the text near the title, in `inferredPublished`, as a `date-time` in UTC or null ([sdk-web-article ADR 0011](../../../sdks/web/article/docs/adr/0011-the-inferred-publication-time-is-defuddles-date-in-its-own-field.md)). A host that sorts by date can take `publishedTime`, then `published`, then `inferredPublished`. The stream's key is `inputUrl` followed by the `WebStream` primary key, so the same page selected through two inputs has one row per input. The `WebStream` primary key must be an identity that the crawl or the page enforces: the crawl hands back each URL once, so `pageUrl` is one for an extractor that gives one record for each page ([elt ADR 0022](../../../elt/docs/adr/0022-a-stream-s-key-is-an-identity-its-upstream-enforces.md)).

Each web stream also gives a routes stream, named `<name>_routes`, such as `articles_routes` ([ADR 0011](./docs/adr/0011-a-web-stream-gives-its-routes-as-a-second-stream.md)). It has one row for each route that a crawl found: a listing named a URL, at each place where a reader of the web stream found it. Its columns are `inputUrl`, `listingUrl`, `reader`, `position`, `url`, `how` and `text`, and its primary key is `inputUrl`, `listingUrl`, `reader` and `position`: a page does not keep its links unique, so a list that links one URL twice gives two rows, and `url` is a column ([elt ADR 0022](../../../elt/docs/adr/0022-a-stream-s-key-is-an-identity-its-upstream-enforces.md)). `reader` is the position of the reader among the web stream's readers, and the number of readers for a redirect, which the crawl follows itself. `how` tells how the listing named the URL, such as `list-item`, `link`, `robots-sitemap`, `sitemap-entry`, `feed-item` or `redirect`. `text` is the anchor text of the link or the list item, or the title of the feed item. A record's `listingUrl` names only the first route to its page; follow the routes stream for every route. A listing that a crawl reads again replaces the rows of each reader that read it: a route that the reader no longer names loses its row. A reader that threw or skipped the response, such as `LinkReader` on a linked page that it does not admit, keeps its rows. A listing that a run does not read keeps its rows. The routes stream reads only incrementally and loads into a deduplicating target (`append_dedup`), because it gives deletions. Select it in the same connection as its web stream: it reads beside the web stream, from the same crawl, and loads the routes of each checkpoint of the web stream while the crawl goes on ([ADR 0012](./docs/adr/0012-a-routes-stream-reads-beside-its-web-stream.md)). A read that does not select the web stream gives no routes. Add a copy of it to load it:

```ts
new Copy(
  (await source.discover()).get('articles_routes'),
  destination.table('articles_routes'),
  {
    id: 'web:articles_routes',
    syncMode: 'incremental',
    destinationSyncMode: 'append_dedup',
  },
);
```

Each web stream also gives a crawls stream, named `<name>_crawls`, such as `articles_crawls` ([ADR 0013](./docs/adr/0013-a-crawls-stream-tells-when-the-crawl-of-an-input-is-complete.md)). It has one row for each input, keyed by `inputUrl`. `complete` is true when the last crawl of the input reached its end, and false while an expansion budget or a blocked host leaves pages for a later run. A failed page does not keep it false: it is due again later, and a reader that needs it waits for that page. `since` is when the crawl that first gave this value ended. A reader that concludes from an absence, such as a page that no route reaches, waits until the inputs that it reads are complete. The crawls stream reads only incrementally, after its web stream, and gives a row only when `complete` changes. Load it with a copy as the routes stream above, with `append_dedup`, and read it, for example, as `SELECT inputUrl, since FROM articles_crawls WHERE complete`.

Each web stream also gives a failures stream, named `<name>_failures`, such as `articles_failures`: its dead-letter output ([ADR 0015](./docs/adr/0015-a-failures-stream-is-the-dead-letter-output-of-a-web-stream.md)). It has one row for each input and page whose last visit failed, keyed by `inputUrl` and `url`. A page leaves once a visit of it succeeds; a document that failed, such as a sitemap, is no row. A reader that concludes from an absence behind the crawls stream waits only for these pages: a page with no record and no row here was read and gave no record. The failures stream reads only incrementally, after its web stream, and replaces the rows of each input whose crawl ran. Load it with a copy as the routes stream above, with `append_dedup`.

A failure that the crawl reports is a `CrawlError` from `@eltjs/sdk-web-crawler`. Its `url` is the URL that failed, and its `page` is true for a page that the crawl would have handed back and false for a starting URL or a document, such as a broken sitemap. A failure of the extractor is the extractor's own error, such as an `ArticleError`, and is always a page. The run's `PipelineError` holds them in an `AggregateError` for each input.

A `RecordExtractor` declares the JSON Schema `properties` of its records, without the provenance columns, and `open(http)` returns one run per input crawl: the run's `negotiation` gives the Accept header for the pages that the crawl hands back and the `afterResponse` hook that marks a redirect that `read()` needs to know of, or is null for the client's default; `open` gets the client of the origins' records, so each extra request of the extractor passes the `robots.txt`, the delay and the block of its origin, and `read(response, signal)` returns the page's `fingerprint` and a `records()` function. The fingerprint is known before records are extracted, so an unchanged page skips extraction; it is null when other responses can change the output. An error that the extractor throws for a page is a failure of that page.

`ArticleExtractor` stores sanitized HTML (`content`), Markdown (`markdown`), readable text (`textContent`), extraction metadata, the discovered and final response URLs, the declared canonical URL, and listing provenance. The source prioritizes native Markdown through HTTP content negotiation and advertised alternatives, then falls back to HTML. Native `markdown` retains the publisher’s body after removing front matter. A readable HTML counterpart supplies normalized `content` and `textContent` and fills missing metadata; advertised alternatives reuse HTML already downloaded, while negotiated Markdown requires one additional HTML request. If that optional counterpart is unavailable, HTML and text are sanitized derivatives of the native body. For HTML-only responses, Markdown is converted from the sanitized selected article. Raw native Markdown can retain publisher boilerplate or raw HTML even when the normalized fields are clean, so later renderers must sanitize it. Its `articleUrl` is the declared canonical URL, or the final URL when the page declares none. It is a column, not a key: many pages can declare one canonical URL, so two URLs of one article, such as with and without a trailing slash, give a record each, keyed by `pageUrl`, and a reader groups them by `articleUrl` ([elt ADR 0022](../../../elt/docs/adr/0022-a-stream-s-key-is-an-identity-its-upstream-enforces.md)).

`ProductExtractor` gives one record for each page that declares a product in schema.org JSON-LD or microdata, read by [`@eltjs/sdk-web-product`](../../../sdks/web/product/README.md), and none for a page that declares none, such as a category page. So one stream reads any shop, WooCommerce, Shopify, OpenCart or Odoo, through its sitemap: `new WebStream({ name: 'products', primaryKey: ['pageUrl'], readers: [new ListingReader()], revisit: new AdaptiveRevisit(), extractor: new ProductExtractor() })`. The record holds the product's name, URL, the canonical URL that the page declares, description, brand, category, identifiers (`sku`, `mpn`, `model`, `productId` and the `gtins`), images, colour, size, rating, its price as Google's merchant listings read it (`price`, `regularPrice`, `currency`, and an `AggregateOffer`'s `lowPrice` and `highPrice`, each an exact decimal), availability, condition, its `variants` and the syntax that it was read from. A price is read at the time of the response's `Date` header, else of its request, because a price specification holds only between its `validFrom` and `validThrough`. Two limits of elt's field types shape the record: an item of `variants` holds scalars only, so a variant keeps its first barcode number in `gtin` and its first image in `image`; and a field cannot be a free-form object, so the product's object as the page declares it, which the SDK gives as `data`, is not stored. The fingerprint is a hash of the page's URL and the product that it reads, so an ad or a timestamp elsewhere in the page is no change, and a price or a stock change is one.

The stream's readers decide what the crawler finds. With the readers in the example, the crawler reads sitemaps, feeds and HTML archives completely, wherever they are declared, and follows same-origin links in HTML and Markdown pages within three hops and 100 admitted linked pages per input crawl. It downloads each found URL once and hands back only pages that match the stream's `include` patterns; other pages are downloaded only to follow their links. Pages handed back ask with the extractor's `negotiation`; `ArticleExtractor` asks for native Markdown first, and asks a page again as a browser asks when a redirect that `Vary` says Accept chose gives no Markdown. An interrupted crawl resumes from its memento. A known page is requested again when the stream's revisit policy says it is due; see [ADR 0008](./docs/adr/0008-a-known-page-is-requested-again-when-its-revisit-policy-says.md) and the [crawler rules](../../../sdks/web/crawler/README.md).

The HTTP module keeps a persistent SQLite cache in the file that the host gives as `cachePath`, and it creates the directory of that file automatically with mode 0700. The host selects the location, because only the host knows where its data is kept. Each crawl opens and closes its own cache connection; crawls with the same `cachePath` reuse cached responses across runs and process restarts. Got and Keyv retain response bodies and HTTP cache policy for crawl and article requests. Every poll revalidates with `Cache-Control: no-cache`, including responses with a future freshness lifetime. Where the server supplies ETag or Last-Modified, an unchanged response can return 304 without a body; Got restores the cached response before the SDK sees it. The official `@keyv/sqlite` adapter uses Node’s built-in SQLite driver to persist cached responses, including policy updates after revalidation. Responses without validators are downloaded again, and `no-store` responses are not persisted. The cache is separate from checkpoints and can be deleted to force cold HTTP requests.

Incremental reruns revalidate the selected pages that are due, then use `diffGroupedSnapshot` to skip extraction when the extractor's fingerprint, the `listingUrl`, the `lastModified`, the `published` and the listed copies match the last committed group. `ArticleExtractor` fingerprints every response that the extraction reads: the page, and its HTML counterpart or its advertised alternatives, each by its final URL, Content-Type and bytes. It requests those responses before the fingerprint, so an unchanged native-Markdown page is not extracted again. New or changed inputs are extracted and only new or changed records are emitted. A failed page does not stop other pages: successful pages are committed, and `Pipeline.run()` reports the failures together through `PipelineError` after the crawl. The crawler keeps failed pages, with their `listingUrl` and `lastModified`, in their URL records, even if they disappear from the feed. Got's normal HTTP retries happen within a run; a URL that still fails is due again two hours later. A page that the extractor cannot read is failed back to the crawler, so it is due again too.

Each page is a partition of its web stream, as a dlt `merge_key` is ([ADR 0019](./docs/adr/0019-a-page-is-a-partition-whose-records-a-read-replaces.md)). A page that the crawl reads again replaces its records: an incremental copy deletes the row of each record that the page no longer gives. A page that answers 404 or 410, or whose third visit in a row fails, is gone: it gives no records, so its rows are deleted, and it is no failure, so a shop that removes one product does not fail the read. A page that only left its listings keeps its rows ([ADR 0005](./docs/adr/0005-an-absent-page-is-not-a-deletion.md)): the crawl still knows it, so it requests it when it is due, and the page loses its rows only once it is gone. A page whose visit failed keeps its rows until a visit reads it again or finds it gone. The web stream emits deletions, so its incremental copies use `append_dedup`.

An interrupted crawl resumes from its saved memento and from its URL records, which the checkpoint keeps in the map state `crawl` of the input (elt ADR 0038), and the page handed out last is handed out again. Each save writes the URL records that changed since the last save, not every URL that the crawl knows. The run also reads again each input that its revisit policy makes due, so its new pages enter the crawl. Progress through listings and archives is saved at most once a second, so an interruption there repeats at most about a second of work. A completed crawl keeps only its known URLs, so the next refresh starts a new crawl and can find new URLs anywhere. `WebStream`'s `revisit` sets when a known page is due; the default, the crawler's `AdaptiveRevisit`, requests an unchanged page again after one day and then after longer intervals, up to 14 days, and a page whose sitemap `lastModified` changed at once. A page that is not due keeps its row: the crawl hands it out as deferred, and the scan keeps its group unread, so once due it is extracted again only when it changed. Failed pages are due again even after they leave every listing. A change of a stream's `include` or `expand` is a change of what its crawl keeps, so the next run reads every listing of each input at once and requests the pages that the new patterns select, whether or not the listings are due; the pages already stored keep their due times (`@eltjs/sdk-web-crawler` [ADR 0012](../../../sdks/web/crawler/docs/adr/0012-a-crawl-under-another-scope-makes-every-listing-due-at-once.md)). A new input has a checkpoint of its own, so its crawl starts from its starting URL. A full refresh reads with no state, as Airbyte's does, so its crawl knows no URL and requests every page; the stream's `revisit` still says when the stream is due again. Feed rollover and empty extraction do not delete previously loaded records. Full refresh attempts the selected pages but replaces the collection only after a successful pass. It keeps nothing of a failed pass: one page that fails after Got's retries discards the pass, and the next run starts the crawl again from its starting URLs, as Airbyte's Full Refresh | Overwrite does from one sync to the next. For a crawl that must continue after a failure or an interruption, such as a large site on a laptop that sleeps, use an incremental copy: it commits each page, the next run continues an interrupted crawl, and a failed page is requested again once it is due.

`Pipeline.watch({ signal })` checks again when the earliest known URL of an input is due, as its last crawl left it, using the same extraction and checkpoint path. A crawl that fails for a reason that is not a page's, such as a record that the schema rejects or a full disk, is retried by the watch's own back-off first, and its input is due again when its starting URLs are due as failed ones, two hours later by default, so a watch never stops reading an input. A read that fails before its crawl begins, such as one whose extractor does not open or whose saved state does not parse, is due again in the same way. A watched full refresh crawls again when the stream's `revisit` makes a page due, as an Airbyte full refresh runs at each scheduled sync and not in a loop. `AlwaysRevisit` gives a page that a download read no due time of its own, so a watch does not wake for it: give a page that a watch must read on an interval `FixedRevisit`. One-shot `run()` does not start a watcher. The host chooses SQLite, Postgres, or another destination.

Within each input, the crawler downloads one page at a time. Every crawl of a read asks one record of each origin, which the source opens with the read ([ADR 0014](./docs/adr/0014-the-crawls-of-a-read-share-the-record-of-each-origin.md)): two requests to one origin start at least one second apart, or its `Crawl-delay` apart, listings, redirect targets and the extractor's own requests included, and two web streams can crawl at once, because the record spaces the requests of both. Got retries network errors and a 408, with a 30-second timeout per HTTP attempt: Heritrix allows 20 seconds of socket silence and Nutch 10, and one attempt includes its whole body, such as a large sitemap. It also retries `EADDRNOTAVAIL`, which a socket gets when its local address goes away, as when the Mac sleeps. Got retries no refusal, a 429 or a 5xx: the record of the origin handles it, and the revisit policy makes the URL due again. The caller’s abort signal bounds the whole run; cancellation and stopping consumption cancel queued and in-flight downloads. A failed listing or page is recorded and the crawl continues; validation and persistence failures stop the run. An origin that answers 429, a 503 with `Retry-After`, or three 403s in a row is blocked until its `Retry-After`, at most one day later, or for one hour without one: no crawl of the read requests anything more there, the crawl that met it reports the block once through `PipelineError`, and the pages already loaded stay. A second input on that origin holds its URLs and fails nothing. The scan does not end, so the next run after the block continues the crawl and loads only the pages it did not reach. A watch checks again when the block ends. A crawl that the crawler's expansion budget leaves unfinished, such as one that a site with hundreds of sitemaps holds up, ends its run the same way, and the next run continues it at once (see the crawler's ADR 0005). An origin that answers 429 or 5xx also gets a slowdown: the crawler waits longer between two requests to it, from one second up to one minute more than its delay. The source keeps the `robots.txt` rules of each origin with the time it read them, its block and its slowdown in the file of the HTTP cache, in the table `origins`, after each commit, so a block and a slowdown outlive the process, and a read asks `robots.txt` again only after 24 hours (RFC 9309 §2.4). These records belong to one read; separate pipelines on separate cache files keep their own. A host that also reads pages on demand opens one `WebClient` from `@eltjs/source-web-pages/web-client` and gives it as `client`, in place of `cachePath` and `userAgent`: every read of the source and the host's own requests, such as `WebArticle` of `@eltjs/sdk-web-article` through `client.http`, then pass one record of each origin. A read through the host's client also stops with its own signal, saves the records when it ends, and leaves the client open; the host closes it ([ADR 0017](./docs/adr/0017-a-host-can-share-the-client-of-every-read.md)). The optional `userAgent` sets the `User-Agent` header on every request. If the host omits it, requests send no `User-Agent` header, including no Got default. The host selects a name such as `WhatIsGoingOn/0.1 (+https://github.com/ezzabuzaid/what-is-going-on)` when it wants to identify its crawler. The crawler follows each origin's `robots.txt` (RFC 9309) for the product token of that user agent, `WhatIsGoingOn`, or for `*` when no group names the token or no header is sent: it does not request an origin whose group has `Content-Signal: search=no`, it does not request a disallowed URL, it waits out a `Crawl-delay` of up to 60 seconds between two requests to an origin, it asks the `robots.txt` of the origin that a redirect leads to before it requests the target, and an origin whose `robots.txt` answers 429 or 5xx, or cannot be reached, is blocked as for a 429. HTML extraction retains the SDK's limitations, including no JavaScript rendering. Each save of the state grows with the listing; backlog item 2920 records this.

## Diagnostics channel

The source publishes each page that it read on `pageChannels.extract` (`elt:web.extract`), a `node:diagnostics_channel` channel, as the crawler publishes its requests on `crawlChannels`. The message is a `PageExtracted`: the `crawl` that handed out the page, the `stream` and the `url`, how long the extractor took to `read` the page and give its fingerprint, and what it `extracted`: the number of `records` and the `duration` of their extraction, or null when the fingerprint was the one of the last read, so the source extracted no records. Import it from `@eltjs/source-web-pages/page-channels`.

## Documentation

**Recipes**: one use case each, with a full program that you can run.

1. [Sync again the next day](./docs/recipes/sync-again-the-next-day.md)
2. [Refresh from a Sync button or a watch](./docs/recipes/refresh-from-a-sync-button-or-a-watch.md)
3. [Resume an interrupted crawl](../../../sdks/web/crawler/docs/recipes/resume-an-interrupted-crawl.md), with `@eltjs/sdk-web-crawler`
4. [Check some pages every hour and the rest by change](../../../sdks/web/crawler/docs/recipes/check-some-pages-every-hour.md), with `@eltjs/sdk-web-crawler`
5. [Write your own revisit policy](../../../sdks/web/crawler/docs/recipes/write-your-own-revisit-policy.md), with `@eltjs/sdk-web-crawler`
6. [Crawl a website that rate-limits you](../../../sdks/web/crawler/docs/recipes/crawl-a-website-that-rate-limits-you.md), with `@eltjs/sdk-web-crawler`

**Decisions**: the architecture decision records tell why the design is as it is.

- [ADR 0001: A page is extracted again only when its fingerprint changes](./docs/adr/0001-a-page-is-extracted-again-only-when-its-fingerprint-changes.md)
- [ADR 0002: The crawler owns the frontier](./docs/adr/0002-the-crawler-owns-the-frontier.md)
- [ADR 0003: The state has diff, crawl and retry](./docs/adr/0003-the-state-has-diff-crawl-and-retry.md)
- [ADR 0004: A failed page is tried again on the next run](./docs/adr/0004-a-failed-page-is-tried-again-on-the-next-run.md)
- [ADR 0005: An absent page is not a deletion](./docs/adr/0005-an-absent-page-is-not-a-deletion.md)
- [ADR 0006: The HTTP cache is Keyv on Node's SQLite driver](./docs/adr/0006-the-http-cache-is-keyv-on-node-sqlite.md)
- [ADR 0007: An article is keyed by its canonical URL](./docs/adr/0007-an-article-is-keyed-by-its-canonical-url.md)
- [ADR 0008: A known page is requested again when its revisit policy says](./docs/adr/0008-a-known-page-is-requested-again-when-its-revisit-policy-says.md)
- [ADR 0014: The crawls of a read share the record of each origin](./docs/adr/0014-the-crawls-of-a-read-share-the-record-of-each-origin.md)
- [ADR 0019: A page is a partition whose records a read replaces](./docs/adr/0019-a-page-is-a-partition-whose-records-a-read-replaces.md)

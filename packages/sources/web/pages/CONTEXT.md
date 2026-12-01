# Web pages

A user wants the records that a website shows, for example the articles of a blog or the listings of a marketplace category. The website gives no API for them. A host gives the web source one or more web streams, each with its inputs. The source crawls each input of a web stream, gives each page to the extractor of that web stream, and loads the records that the extractor returns.

## Language

**Input**:
A website, sitemap or feed URL that the host chooses, as a `WebInput`: an http or https URL in the form that the URL standard gives it. The source crawls each input separately. Each input is one partition, and `inputUrl` is the first column of the primary key. The host gives a list that does not change, or a function that the source calls as each read opens and at each check of a watch.
_Avoid_: Seed, site, source (the source is the `WebSource`)

**Crawl**:
One pass of the crawler from one input. The crawl finds URLs, downloads them and hands back the pages. A crawl that stops continues from its crawl snapshot.
_Avoid_: Scan, run (a pipeline run does one crawl for each input), sync

**Frontier**:
The URLs that the crawl must still download, and the URLs that it already knows. The crawler keeps it. The URLs of a blocked origin stay in it until the block ends.
_Avoid_: Visited set, queue

**Origin**:
The start of a URL up to its path: the scheme, the host name and the port, for example `https://shop.example`. Every crawl of a read asks one record of each origin, which reads its `robots.txt`, keeps its delay and its slowdown, and blocks requests to it.
_Avoid_: Host (the host is the program that gives the source its inputs), domain, site

**Block**:
A period in which no crawl of the read sends a request to one origin. It is a circuit breaker in the record of the origin (Nygard, _Release It!_). It starts when the origin answers 429, answers 503 with `Retry-After`, answers 403 three times in a row, or cannot give its `robots.txt` (a 429, a 5xx or a network error). It ends at the `Retry-After` time of that answer, at most a day later, or one hour later when the answer gives none. In the read where it starts, a block lasts until that read ends, even when its end time comes first. The crawl that meets it reports it once, as a failure that names the origin. The records of the origins in the cache file keep the block, and `Crawl.nextDue()` gives the earliest end of a block.
_Avoid_: Ban, throttle, rate limit

**Slowdown**:
The time that the crawl waits, beyond the origin's delay, between two requests to an origin that refused requests. Each refusal, a 429 or a 5xx answer, doubles it, from one second up to one minute. Each other answer shortens it by a tenth. The origins' records in the cache file keep it, so a later read starts slow too.
_Avoid_: Throttle, backoff (Got's backoff is the wait before a retry of a network error), rate limit

**Page**:
A URL that the crawl hands back because it matches the `include` patterns of the web stream. The extractor reads it.
_Avoid_: Article (an article is the record of `ArticleExtractor`), document (the crawler uses document for a URL that only a reader reads, such as a sitemap)

**Listing**:
A response that named a page: a sitemap, a feed, an archive or a linked page. A record's `listingUrl` keeps the URL of the listing that named the page first; the routes stream keeps every listing that named it.
_Avoid_: Index, parent

**Route**:
The fact "a listing named a URL", with how the listing named it and the text that it named the URL with. The crawler gives every route that a read found. A record's `listingUrl` is only the first route to its page.
_Avoid_: Link (a link is one kind of route), edge, parent

**Routes stream**:
The second stream of a web stream, named `<name>_routes`. It has one row for each place where a reader found a route, keyed by `inputUrl`, `listingUrl`, `reader` and `position`, with `url` as a column (elt ADR 0022). A listing that a crawl reads again replaces the rows of each reader that read it, and a reader that skipped it keeps its rows; a listing that a run does not read keeps them ([ADR 0011](./docs/adr/0011-a-web-stream-gives-its-routes-as-a-second-stream.md)). It reads beside its web stream and loads the routes of each checkpoint of the web stream ([ADR 0012](./docs/adr/0012-a-routes-stream-reads-beside-its-web-stream.md)).
_Avoid_: Links table, graph, inlinks

**Crawls stream**:
The third stream of a web stream, named `<name>_crawls`. It has one row for each input: `complete`, whether the last crawl of the input reached its end with every page read, and `since`, when the crawl that first gave that value ended ([ADR 0013](./docs/adr/0013-a-crawls-stream-tells-when-the-crawl-of-an-input-is-complete.md)).
_Avoid_: Watermark (a watermark orders events by time), status, progress

**Failures stream**:
The fourth stream of a web stream, named `<name>_failures`: its dead-letter output. It has one row for each input and page whose last visit failed, keyed by `inputUrl` and `url`. A page leaves once a visit of it succeeds; a document that failed is no row ([ADR 0015](./docs/adr/0015-a-failures-stream-is-the-dead-letter-output-of-a-web-stream.md)).
_Avoid_: Errors table, error log (the row keeps no reason), retry queue (the revisit policy schedules a failed page)

**Web stream**:
The configuration of one stream of the source: its name, its primary key, the readers of the crawler, the `include` patterns, the `expand` patterns and the extractor. The host gives each web stream its own inputs.
_Avoid_: Wrapper, site adapter, scraper

**Extractor**:
The `RecordExtractor` that reads one page. It gives the fingerprint of the page and its records.
_Avoid_: Parser, scraper, wrapper

**Record**:
One row that the extractor returns for a page. The source adds the provenance columns to it.
_Avoid_: Item, entry (the crawler hands back entries), result

**Article URL**:
The identity of an article that `ArticleExtractor` gives: the canonical URL that the page declares, or its final URL when it declares none. Two pages with one article URL are one article.
_Avoid_: Page URL (the page URL is the URL as the crawl found it), canonical URL alone (a page can declare none)

**Provenance**:
The five columns that the source adds to each record: `inputUrl`, `pageUrl`, `listingUrl`, `lastModified` and `published`.
_Avoid_: Metadata (the article extractor has its own metadata)

**Fingerprint**:
A value that changes when the records of a page can change. The extractor gives it before it extracts. A null fingerprint means that the extractor cannot know, so the source always extracts the page.
_Avoid_: Hash, ETag (an ETag is an HTTP validator), version

**Failure**:
A page that the crawl could not download, or that the extractor could not read. The crawler keeps it in its URL record, and the revisit policy makes it due again. A block is not a failure of the pages of its origin: the revisit policy does not schedule them, and the crawl requests them when the block ends.
_Avoid_: Error page, dead link

**State**:
What the source saves for one input of a web stream: in the position of its checkpoint, the crawl memento; in the map states of the input's partition, the outbox, the groups of routes that the routes stream did not commit, in `outbox` by their numbers, the diff, in `diff`, `diff:unknown` and `diff:listed`, and the crawl's URL records, in `crawl` (elt ADR 0038, ADR 0036). Each STATE commits the values that changed. The routes stream keeps the number of the first group that it did not commit in its position, and its snapshot in its map states `snapshot` and `snapshot:listed`. The destination keeps the checkpoint.
_Avoid_: Cursor (the stream has no cursor field)

**Crawl snapshot**:
The plain data of an unfinished crawl in its memento: the state of its readers and its starting origins. It is null when the crawl is complete. The frontier is in the URL records.
_Avoid_: Snapshot alone (elt uses snapshot for the records of a complete read)

**Crawl memento**:
The small part of what the crawler gives back as plain data: the crawl snapshot, the starting pages and the scope, the stream's include and expand patterns that the crawl read under. The source keeps it in its state. The record of each URL that the crawl knows or must still download, with the digest of its last body and when it is due again, is an entry of the `crawl` space, and each save writes only the records that changed.
_Avoid_: Visited set, history alone (a revisit policy has its own history of each URL)

**Revisit policy**:
The rule that decides when a known URL is due again, across crawls. The web stream gives it. A full refresh reads with no state, so its crawl knows no URL and requests every page; the policy still says when the stream is due again.
_Avoid_: Schedule alone, poll interval (a watch checks again when the earliest known URL is due)

**Deferred page**:
A known page that the crawl did not request because it is not due, and whose last download succeeded. Its row stays.
_Avoid_: Skipped page, cached page

**Gone page**:
A page that the crawl hands out as gone, because it answered 404 or 410, or its third visit in a row failed. It gives no records, so its rows are deleted. It is no failure ([ADR 0019](./docs/adr/0019-a-page-is-a-partition-whose-records-a-read-replaces.md)).
_Avoid_: Dead page, removed page, missing page (a page that only left its listings is not gone)

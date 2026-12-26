# Web crawler

A host wants the pages of the websites, sitemaps and feeds that it chooses. The crawler downloads each URL one time and hands back the pages. One engine downloads. Readers read each response and find more URLs. This glossary gives the words that the README and the decisions use.

## Language

**Crawler**:
The `WebCrawler` engine. It keeps the frontier of one list of starting URLs, and it downloads. It asks the origin record of each request first. It knows no format ([ADR 0001](./docs/adr/0001-one-engine-downloads-and-each-reader-finds-one-kind-of-url.md)).
_Avoid_: Spider, scraper, fetcher

**Origin record**:
What the crawls of one read know about one origin: its `robots.txt` rules and when they were read, the `robots.txt` answer that this read downloaded, its block, its slowdown, its run of 403 answers, the start of its last request and its expansion budget. `Origins` keeps one record for each origin, and every crawl of the read asks the same one ([ADR 0006](./docs/adr/0006-every-crawl-of-a-read-asks-one-record-of-each-origin.md)).
_Avoid_: Site state, host cache, politeness

**Read**:
The work of a host that one `Origins` serves, such as one read of the web source. `Origins` makes the crawlers of the read, so every crawl of the read asks the same records. Its crawls run one after another or at the same time.
_Avoid_: Session, batch

**Delay**:
The time between the starts of two requests to one origin: its `Crawl-delay`, or without one the delay that the host sets for the read, one second when it sets none. The slowdown adds to it.
_Avoid_: Rate limit, throttle

**Block**:
A time in which no crawl of the read requests an origin: a circuit breaker in its origin record. A 429, a 503 with `Retry-After`, three 403 answers in a row, or a `robots.txt` that cannot be read, opens it.
_Avoid_: Ban, throttle

**Slowdown**:
The time that an origin's refusals add to its delay. Each refusal, a 429 or a 5xx, doubles it, from one second up to one minute; each other answer shortens it by a tenth.
_Avoid_: Backoff alone, throttle

**Crawl**:
One pass of the crawler from its starting URLs. A crawl that stops continues from its memento and its URL records.
_Avoid_: Run, scan, job

**Memento**:
The small part of a crawl that a snapshot gives whole: the reader states and the starting origins of an unfinished crawl, the starting pages that answered with a page, and the scope that its URL records were read under.
_Avoid_: State, checkpoint (the host's words)

**URL record**:
What the crawl keeps for one URL: what its last visit got and when it is due again, its place in the frontier, or both, as Nutch's CrawlDatum and Crawlee's request record ([ADR 0011](./docs/adr/0011-a-snapshot-gives-the-url-records-that-changed.md)).
_Avoid_: Known URL alone, row, document

**Snapshot**:
The memento and the URL records that changed since the last snapshot, to put, and the URLs that left the frontier without a visit, to remove. A host applies every snapshot in order: it removes, then puts, and the memento replaces the last, as `applySnapshot` does.
_Avoid_: Dump, full state

**Frontier**:
The URLs that the crawl must still download, and the URLs that it already knows.
_Avoid_: Queue, visited set

**Turn**:
One download for one origin. Inside each priority, the origins take turns: the origin that had its turn goes to the back, and an origin that must still wait lets a ready origin go first ([ADR 0005](./docs/adr/0005-a-one-step-expansion-spends-a-budget-for-each-run.md)).
_Avoid_: Slot, share, round

**Expansion budget**:
The number of documents that the crawls of one read download for the one-step expansions on one origin that no starting URL names: 8. The other documents stay in the frontier for the next run ([ADR 0005](./docs/adr/0005-a-one-step-expansion-spends-a-budget-for-each-run.md)).
_Avoid_: Quota, cap, limit (a budget leaves nothing out)

**Redirect outcome**:
What a visit that redirected ended with: the target, whether it is permanent (301 or 308), and whether the target is the one of the last visit. The revisit policy schedules it as a visit that succeeded ([ADR 0006](./docs/adr/0006-every-crawl-of-a-read-asks-one-record-of-each-origin.md)).
_Avoid_: Redirect status, moved page

**Failed visit**:
A visit that got no answer that the crawl can use, such as a 400, a 5xx or a network error. The crawl asks the URL again two hours later. The URL record counts the failed visits since the last visit that succeeded ([ADR 0008](./docs/adr/0008-a-failure-has-a-lifecycle.md)).
_Avoid_: Error alone (an error is what a run hands out), retry

**Gone visit**:
A visit that answered 404 or 410, or the third failed visit since the last visit that succeeded and each failed visit after it. The crawl asks the URL again one day later, and half again as long after each later gone visit, to at most 90 days. A gone URL is never dropped ([ADR 0008](./docs/adr/0008-a-failure-has-a-lifecycle.md)).
_Avoid_: Dead, deleted, removed

**Reason**:
Why the crawl could not read the URL of an error, told by the last request for the URL: the site answered and the crawl could not use the answer (`http-status`, `too-many-redirects`, `incomplete-response`, `parse-failed`), a connection opened and no response came (`no-response`), no connection opened (`connection-failed`), or the crawl cannot tell (`unknown`) ([ADR 0015](./docs/adr/0015-an-error-of-the-crawl-says-why-the-url-was-not-read.md)).
_Avoid_: Cause (the cause is the error that was thrown), status (only an answer has one), unreachable (the word of a host, which decides it for a site)

**Body digest**:
The SHA-256 of the last body that a download of a URL got. A failed visit, a gone visit and a 304 keep it, so the next download compares with it. A redirect keeps none.
_Avoid_: Hash, fingerprint (a fingerprint is the web source's), signature

**Reader**:
A class that reads one response and returns the URLs that it finds there. Each reader finds one kind of URL. A reader does not download, queue or call another reader. The crawler gives each response to every reader.
_Avoid_: Parser, extractor (an extractor reads pages for a host), plugin

**Starting URL**:
A URL that the host gives to a crawl. The host chose its website. A run downloads a starting URL that it never visited or that its revisit policy makes due, and a starting URL that fails is an error.
_Avoid_: Seed, input (input is the word of the web source), entry

**Origin**:
The scheme, the host name and the port of a URL, for example `https://vercel.com`.
_Avoid_: Site, domain, host

**Starting origin**:
The origin of a starting URL.
_Avoid_: Allowed origin, seeded origin

**Page**:
A URL that a reader marks as a page. The crawl hands it back when it matches `include`, or always when the host gives no `include`.
_Avoid_: Article, record

**Second address**:
A URL that gives a page which has another URL, such as the `page.md` that a Markdown page links for `page`. The reader that finds it names the page's own URLs, and the crawl leaves it out when it knows the page by one of them ([ADR 0014](./docs/adr/0014-a-second-address-of-a-page-is-left-out-when-the-crawl-knows-the-page.md)).
_Avoid_: Twin, alias, duplicate, canonical URL (that is what a page declares)

**Document**:
A URL that only a reader reads, such as `robots.txt` or a sitemap. The crawl does not hand it back.
_Avoid_: Page, file

**List**:
A response that lists pages: an HTML page that links them, such as an archive or a category page, or a JSON page that holds their records, such as a page of WooCommerce's Store API, which is a page too. Only the reader that finds a list knows that it is one, so the reader tells the crawler.
_Avoid_: Index, hub

**Hops**:
The number of ordinary links from a starting URL, or from a page that a list, a sitemap or a feed at zero hops names.
_Avoid_: Depth (`maxDepth` is the limit, not the count), level

**Include**:
The URL patterns that select the pages that the crawl hands back. A URL that no pattern selects and that no reader wants costs its origin no request.
_Avoid_: Filter, allowlist, scope

**Expand**:
To look for URLs that no response names: to follow the ordinary links of a page, or to read the `robots.txt` of its origin for sitemaps and guess `/sitemap.xml`. The crawler marks how readers expand each request: a starting URL expands its origin, and a one-step page expands one step ([ADR 0003](./docs/adr/0003-a-page-that-a-list-hands-back-on-another-origin-is-expanded-one-step.md)).
_Avoid_: Scope, follow, crawl (a crawl is one pass)

**One-step page**:
A page that a list hands back on an origin that no starting URL names, when the host gives `expand` URL patterns. Readers find its links on every origin and the sitemaps of its origin. The crawler keeps only the pages and lists that match `expand`, and it expands none of them. A sitemap entry or a feed item is not a one-step page.
_Avoid_: Seed, promoted URL, second start

**Scope**:
The include and expand patterns of a crawl together: which URLs that a listing names the crawl keeps, as Heritrix's crawl scope. A crawl under another scope than its memento records makes every listing due at once ([ADR 0012](./docs/adr/0012-a-crawl-under-another-scope-makes-every-listing-due-at-once.md)).
_Avoid_: Include or expand alone, filter, definition

**Expand patterns**:
The URL patterns that select what a one-step page gives: its pages and lists, and the pages and lists of the sitemaps that it gives. `include` still selects the pages that the crawl hands back.
_Avoid_: Scope, filter, allowlist

**Declared URL**:
A URL that a response names for a stated job: a feed or a sitemap that a page names in a `<link>` element or an HTTP `Link` header, or a page that a list or a sitemap lists. Each reader has its own rule for the origins of declared URLs.
_Avoid_: Discovered URL, link

**Route**:
The fact "listing L named URL U". The listing is a response that a reader read, by its final URL. U is a URL in the crawl's scope that the read found, whether the crawl knows U or not. Each read gives all its routes ([ADR 0004](./docs/adr/0004-every-route-is-kept.md)).
_Avoid_: Link (a link is one kind of route), edge, provenance (`listingUrl` is the first route only), parent

**How**:
The way that a listing named the URL of a route, such as `list-item`, `link`, `robots-sitemap`, `sitemap-entry`, `feed-item` or `redirect`. The reader that found the URL gives it. `routeHows` lists every value.
_Avoid_: Kind, type, rel

**Route text**:
The text that a listing named the URL of a route with: the anchor text of a link or a list item, or the title of a feed item. It is null for a document, a sitemap entry and a link without text.
_Avoid_: Label, title alone, anchor

**`ListingReader`**:
The reader of `robots.txt`, sitemaps and feeds. It finds the feeds and sitemaps that a page declares, also on other origins, and reads each one completely. It reads `robots.txt` and guesses `/sitemap.xml` only for a starting URL and a one-step page, and it guesses only on an origin where no listing was declared or read. The child sitemaps of a sitemap index are backfill.
_Avoid_: Sitemap reader, feed reader

**`ArchiveReader`**:
The reader that guesses the archives that an HTML page links. It finds each archive as a list, and it lists no pages.
_Avoid_: Pagination reader

**`PaginationReader`**:
The reader of lists. It reads the starting URLs and the URLs that another reader found as lists. It hands back the pages that each list links outside `nav`, `footer` and navigation landmarks, because the links of a menu are not the items of a list. With the strategy `'all'`, it hands back pages on every origin. It follows the pagination of a list only on the origin of the list.
_Avoid_: Archive reader, link reader

**`LinkReader`**:
The reader of ordinary links. It follows the links of pages on the starting origins, within `maxDepth` hops and `maxPages` admitted pages. It also finds the links of a one-step page, on every origin. It names the `page.md` links of a Markdown page as second addresses.
_Avoid_: Spider, link follower

**`StartReader`**:
The reader of starting URLs. It hands back each starting URL as a page, and it finds no other URL.
_Avoid_: Seed reader, home page reader

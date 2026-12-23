# The host can set the delay of a read

Status: Accepted 2026-12-23 (backlog #9762).

Decision-makers: Ezz, asked which sites a crawl may ask faster than one page a second: "Only sites I name". The option that he chose says that elt lets each app set the wait, that one second stays normal, and that he says when a site can take more.

[ADR 0006](./0006-every-crawl-of-a-read-asks-one-record-of-each-origin.md) gave each origin a delay of one second, as a constant. For an origin that answers fast, the delay is nearly all of the time of a crawl. On 2026-12-23, developers.openai.com answered in about 0.09 seconds, and each URL of its sitemap redirected once, so a page took about 2.2 seconds, two of them delay. Its sitemap listed 1,438 URLs: about 53 minutes. A host that crawls its own site, or a site whose owner agreed, could not go faster.

The delay is a setting of the host in other crawlers: `DOWNLOAD_DELAY` in Scrapy, and `fetcher.server.delay` in Nutch and StormCrawler.

## Decision

The host can set the delay of a read, in milliseconds: `new Origins(http, memento, clock, { delay })`. Without a setting it stays one second.

- It applies to every origin of the read. A host that crawls one site faster makes one `Origins` for that site.
- A positive `Crawl-delay` in `robots.txt` replaces it, also when the host set a shorter one: the site's own answer wins.
- The slowdown still adds to it, and the breaker does not change.
- Zero is no delay. A negative or non-finite number throws a `RangeError`.

## Considered Options

- **Keep the constant.** A host then cannot crawl a site that can take more requests in less time.
- **A shorter constant for every host.** Public sites refuse a crawl that asks too fast, and one 429 without a `Retry-After` stops the origin for an hour.
- **A delay for each origin.** No host crawls a fast and a slow site in one read today, and a second `Origins` covers it.
- **Several requests to one origin at the same time.** This is another question (backlog #3517), and no host needs it now.
- **One delay for the read, set by the host.** This option was selected.

## Consequences

- A host that sets a short delay carries the risk of a refusal, which stops the origin until its `Retry-After` or for one hour.
- Below about half a second, the time to read a large page, not the delay, limits a crawl.

## Confirmation

`src/origins.test.ts` steps a fake clock: a host delay spaces the requests of a crawl and of `Origins.http`, a `Crawl-delay` replaces a shorter host delay, and -1 and NaN fail. Each test failed when its behavior was broken in memory. An older test there covers the second without a setting.

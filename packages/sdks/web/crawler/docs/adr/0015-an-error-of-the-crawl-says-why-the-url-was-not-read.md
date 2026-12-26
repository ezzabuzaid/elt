# An error of the crawl says why the URL was not read

Status: Accepted 2026-12-26.

Decision-makers: the elt session that built it, by the rule of the root `AGENTS.md` that the leading tools decide a design of the framework.

Before this decision, a `CrawlError` had only its `url`, its `page` and its `cause`. A host that must tell "the site cannot be reached" from "the site answered with an error" had to read the `response` field of the cause, which is a detail of the HTTP client of this package. The Context Compiler did so, and it also subscribed to `crawlChannels.request`, because the field alone was not sufficient.

The field can also mislead. On 2026-12-26, a probe of Got 16.1.0 against local servers showed that when a `robots.txt` redirects to an address that refuses the connection, the error has the `response` of the redirect, with status 302. The `timings` of the error are those of the last request, which got no response.

The leading crawlers record why a fetch failed as a fact of the crawl. These citations are of the default branches on 2026-12-26:

- Heritrix at 29f28172, `FetchStatusCodes.java`: the HTTP status for an answer, and negative codes without one: `S_DOMAIN_UNRESOLVABLE` (-1), `S_CONNECT_FAILED` (-2), `S_CONNECT_LOST` (-3) and `S_TIMEOUT` (-4, "before any meaningful response received").
- Scrapy at 5a327c21, `scrapy/exceptions.py`: `CannotResolveHostError`, `DownloadConnectionRefusedError`, `DownloadTimeoutError`, `DownloadFailedError` and `ResponseDataLossError` ("couldn't get a complete response"). `HttpError`, in `scrapy/spidermiddlewares/httperror.py`, holds the response.
- Nutch at bb5df9c8, `ProtocolStatus.java`: `NOTFOUND`, `GONE`, `ACCESS_DENIED` and `REDIR_EXCEEDED` for an answer, and `EXCEPTION` for each other failure. A parse that failed has a status of its own (`STATUS_PARSE_FAILED`).
- Crawlee at 81539a7a has no such class for the network. It has `BLOCKED_STATUS_CODES` (401, 403, 429), a list of statuses that a crawler can change.

## Decision

`CrawlError` has a `reason`, a discriminated union by `kind`. Each kind has only its own fields.

1. **The kinds are Heritrix's distinctions with Scrapy's fields.** An answer gives its HTTP `status`: `http-status`, `too-many-redirects`, `incomplete-response` and `parse-failed`. A failure without an answer gives the `code` of the client: `connection-failed` when no connection opened, and `no-response` when one opened. The code tells a DNS failure from a refusal, so they have no kinds of their own.
2. **The timings of the last request decide, not the `response` of the error.** Thus a redirect before a failed request does not count as its answer.
3. **The reason is about the URL of the error.** An origin that does not give its `robots.txt` has an error with the URL of the `robots.txt`, so it needs no kind.
4. **`unknown` is a kind.** An error of a hook or of the cache of the host's client tells nothing about the site. An HTTP/2 connection that does not open is also `unknown`, because Got gives no timings for it.
5. **The crawl does not judge the site.** The crawl says why it did not read one URL. The host decides what that means for a site.

## Considered Options

- **A boolean, such as `answered`.** It has no place for the status or the code, and it has no value for an error of a hook.
- **Optional `status` and `code` fields.** An error could have both or neither, and each host would have to know what that means.
- **A subclass of `CrawlError` for each kind.** Scrapy does this. A union lets TypeScript check that a host handles each kind, and `error.reason` can be stored as JSON.
- **A kind for each network failure, such as DNS, refusal and timeout.** The `code` already tells them apart, and a list of kinds would have to follow the codes of Node.js.
- **A kind for a block.** The error of a 429 is about its URL, which answered 429. `crawlChannels.block` gives the origin and the end of the block.
- **A union by `kind` on the error.** This option was selected.

## Consequences

- A host reads `error.reason` and does not need to know Got. `url`, `page`, the message and `cause` did not change.
- The constructor of `CrawlError` takes the reason as its fourth argument. Only the crawl calls it.
- A URL that `robots.txt` disallows still gives no error, and a gone page is still an answer ([ADR 0010](./0010-a-gone-page-is-handed-out-as-gone.md)).

## Confirmation

No test covers `reason` yet. On 2026-12-26, a probe ran 26 crawls through the built package against servers on 127.0.0.1 and the name `nothing.invalid`. It got each kind, and these cases gave the kind that this decision names: 403, 404, 429 and 500, an endless redirect, a body that was reset, that stalled and that was not gzip, a malformed sitemap, a reset and a timeout before an answer, a failed TLS handshake, a `robots.txt` that answered 503, never answered or redirected to a refusal, a refusal, an unknown host, and a hook and a cache that threw. Three of them ran again with the HTTP cache, and two with HTTP/2.

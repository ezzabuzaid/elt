# A crawl under another scope makes every listing due at once

Status: Accepted 2026-12-02 (backlog #3541).

Decision-makers: Ezz decided the behaviour ("a change of a stream's include (or inputs) counts as a new stream definition, so its listings are due at once", session ab798a6e, 2026-12-01). The elt session that fixed #3541 placed it in the crawler and chose what counts as a listing.

A crawl drops a URL that its scope does not keep when a listing names it: a page that `include` does not select and that no reader wants, or a finding of a one-step page that the expand patterns do not keep. The crawl keeps no record of a dropped URL. On 2026-11-01 a SiliconANGLE crawl with `include` `/2024/(07|08|09)/*` finished, and a rerun with a second pattern `/2024/06/30/*` wrote no row: `AdaptiveRevisit` said that the 12 sitemaps were not due, so no listing was read again, and the URLs that the old `include` had dropped were not seen. They came only when the sitemaps were due, a day or more later. The repro of #3541 gave the same result: the run after the change sent no request at all.

The leaders do not handle this. Scrapy and Heritrix keep only the URLs that their scope accepts, so a scope change needs a new crawl. Airbyte resets the state of a stream whose configuration changes, and reads it again from the start.

## Decision

1. **The scope of a crawl is its include and expand patterns together.** It decides which URLs that a listing names the crawl keeps, as Heritrix's crawl scope does. The memento records it as `scope`: a SHA-256 of the parts of each pattern (protocol, username, password, hostname, port, pathname, search, hash), sorted, so two lists of the same patterns in another order are one scope.
2. **A crawl whose saved memento has another scope makes every listing due at once.** A listing is a known URL that readers read for the URLs it names: a starting URL, a document such as a sitemap or a feed, a list, a one-step page, or a page that a reader admits, such as a page that `LinkReader` follows. The crawl sets the due time of each listing's record to its own start and puts the record in its next snapshot. So a run that stops before it reads every listing leaves the rest due, and the next run reads them under the same scope.
3. **Only due times change.** Every known URL stays, with its body digest, its history and its failures. A page that no reader reads keeps its own due time. A page that a listing names again and that the new scope keeps for the first time is new to the crawl, so it is requested.
4. **A memento without a scope has another scope.** A memento saved before this decision records none, so the first crawl from it reads its listings once. No memento is migrated.
5. **The starting URLs are not part of the scope.** A starting URL that the crawl never visited is due already, and a host gives each input its own saved crawl: `@eltjs/source-web-pages` keeps a checkpoint for each input, in the input's partition.

## Considered Options

- **Document a fresh checkpoint as the answer.** The URLs are lost from view until the listings are due again, and nothing tells the host. Ezz rejected a README-only answer.
- **A new checkpoint for a new stream definition.** elt keys a copy's checkpoint by its copy, source, target and selection (`@zukhruf/checkpoint` ADR 0003), and `include` could join the key. A new checkpoint knows no URL: the crawl requests every page again, and the diff of the scan starts with no group. This option was rejected.
- **The host compares the scope.** `@eltjs/source-web-pages` could save the scope beside the memento and rewrite the due times. But the URL records and their due times are the crawler's, and a host of the crawler without elt has the same fault. This option was rejected.
- **Every known URL is due.** Every stored page would be requested again. This option was rejected.
- **The memento records the scope, and every listing is due under another scope.** This option was selected.

## Consequences

- After a change of `include` or `expand`, the next run reads every sitemap, feed and list once, and requests the pages that the new scope keeps. A stream whose readers include `LinkReader` reads every page that `LinkReader` follows again, since each of them is a listing; the HTTP cache revalidates them.
- The first snapshot after the change puts the record of every listing, once.
- A change of the readers is not a change of scope: readers have no identity that the crawl could compare.
- A scope that keeps fewer URLs also reads the listings once.

## Confirmation

- `src/revisit.test.ts` of this package: under an include that selects more pages, a page that `LinkReader` read and that the old include did not hand back is requested and handed back, not deferred; under an include that selects more pages, a page of a JSON list that the crawl handed back is read again and the next page that it declares is handed back; under expand patterns that keep more, the one-step page is read again and the page that the new pattern keeps is handed back; a memento with no scope reads its listings once, and then as the revisit policy says; a run under a new include that stops after its first entry leaves a sitemap that no listing names any more due, and the next run reads it.
- `src/web-source.test.ts` of `@eltjs/source-web-pages`: a resumed incremental crawl whose include grew requests its sitemap and the two new articles an hour after the first run, and no stored article; the same patterns in another order request nothing.
- Mutation results, each mutant in memory: a crawl that never compares the scope, one that compares it always as changed, a scope that depends on the order of the patterns, a scope that ignores the expand patterns, a snapshot that does not save the scope, a memento without a scope read as the same scope, starting URLs that are not made due, no due rewrite, a rewrite that is not put in the next snapshot, and a listing without each of its four parts (document, list, one-step page, reader admission) each failed a test.

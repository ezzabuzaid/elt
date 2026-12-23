# A second address of a page is left out when the crawl knows the page

Status: Accepted 2026-12-23 (backlog #9772).

Decision-makers: Ezz, who chose on 2026-12-23 to fix the duplicates in elt. The kickoff session of #9772 in agent-plugin set the rule, from its measurement of seven docs sites. The elt session that built it chose where the rule lives.

A docs site can give each page at two URLs: `page`, and `page.md` for its Markdown. A crawl that asks for Markdown first, as `ArticleExtractor` of `@eltjs/source-web-pages` does, gets Markdown at `page` too, and the links of that Markdown end in `.md`. The sitemap names `page`, and `LinkReader` finds `page.md`, so the crawl requested each page twice and handed it back twice.

On 2026-12-23, `page` and `page.md` gave the same bytes on all seven sites that were measured: developers.openai.com, docs.stripe.com, nextjs.org, linear.app, docs.claude.com, mintlify.com and vercel.com. Only nextjs.org, linear.app and vercel.com say so, with a `Link` header of `rel="canonical"`. A crawl of `https://developers.openai.com/api/training/*` handed back the 26 pages of the sitemap, and 8 of them again as `page.md` (#9772).

## Decision

The crawl leaves out a second address of a page when it knows the page by the page's own URL.

1. **The reader names the page's own URLs.** `Finding.secondAddressOf` holds them. `LinkReader` gives it for a link of a `text/markdown` response on the response's own origin: `page.md` is a second address of `page` and `page/`, and `page/index.md` also of `page/index`. The engine still knows no format ([ADR 0001](./0001-one-engine-downloads-and-each-reader-finds-one-kind-of-url.md)).
2. **The crawl decides when the turn of the URL comes,** not when a response links it, so a page that a later listing or link names counts. It knows a page that is in the frontier or has a visit in its URL record. It then drops the second address: no request, no entry and no URL record.
3. **The crawl never changes an address.** When it does not know the page, `page.md` is a page as any other, because a website of raw Markdown files has only that URL.
4. **Every finding of the URL must say that it is a second address.** A URL that a sitemap or an HTML page also names, or that a redirect led to, is a page of its own.
5. **The host does not lose a page.** A page that `include` does not select does not replace a second address that `include` selects. A starting URL that no reader finds as a page is the same case: the crawl does not hand it back, so its `page.md` is requested.
6. **A visited URL stays.** The crawl never removes a known URL ([ADR 0011](./0011-a-snapshot-gives-the-url-records-that-changed.md)), so a `page.md` that it downloaded before it knew the page stays a page.

## Considered Options

- **Change `page.md` to `page` in `LinkReader`.** A website of raw Markdown files has no `page`, so its pages would be lost.
- **Drop the link in `LinkReader`.** The reader does not know the crawl's URLs, and a listing that names the page can come later.
- **Read `rel="canonical"` of the answer.** Four of the seven sites do not send it, and the crawl must request `page.md` to read it.
- **Compare the body digests.** The crawl must request `page.md` to get its body.
- **Leave it to each host.** Each host that asks for Markdown would hold the same rule.
- **The reader names the page's own URLs, and the engine compares them with the URLs it knows.** This option was selected.

## Consequences

- A crawl hands back fewer duplicate pages and sends fewer requests. No kind of entry changes.
- The response that links `page.md` still gives its route ([ADR 0004](./0004-every-route-is-kept.md)), so a host can see a route to a URL that the crawl never hands out, as for a URL that `robots.txt` disallows.
- `page.md` does not stand in for a page that fails. When `page` answers 404 and `page.md` does not, the crawl gives the page as gone and does not request `page.md`.
- A crawl without a listing can still get both, when it downloads `page.md` before a response names `page`.
- The URL records that a crawl saved before this decision stay valid. A `page.md` that such a crawl visited keeps its record.

## Confirmation

- `src/link-reader.test.ts`: pages of a sitemap that link each other as `page.md` and `page/index.md` are requested and handed back once, also when the sitemap names `page/`, which redirects or answers, or `page/index`, and when a link names the page after `page.md`. A `page.md` is handed back when nothing names the page, when a sitemap or an HTML page also names it, when the page redirects to it, when only it matches `include`, and when it is on another origin. A starting page that links itself as `page.md` is handed back once with `StartReader`, and as `page.md` without it. The tests of the first group failed before the change with the extra requests.
- `src/snapshot.test.ts`: a second crawl from the snapshots of the first, with every page due, requests no `page.md`, and the host keeps no record of it; a crawl stopped while a `page.md` waits leaves it out when it resumes; a `page.md` that was handed back before the crawl knew the page stays a page.
- Mutation results, each mutant in memory: every claim was caught. The mutants removed the check, each of its conditions, the merge rule, the field from the URL record, the removal of the record, the media type and origin conditions of `LinkReader`, and each of the three own URLs.

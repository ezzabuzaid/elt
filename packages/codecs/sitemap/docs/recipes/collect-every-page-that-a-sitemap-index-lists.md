# Recipe: Collect every page that a sitemap index lists

**Use case.** A large site splits its page list over many sitemaps, and a sitemap index lists those sitemaps. You want one list of all the pages. `parseSitemap` reads one file and makes no request: for an index it gives an empty `pages`, and the URLs of the child sitemaps in `sitemaps`. A program that reads only `pages` thus finds no page and gets no error. A program that follows each child without a check never stops when an index points back to itself.

**What you need.** The URL of the sitemap index, `@eltjs/codec-sitemap`, and the `fetch` of Node.js. For a whole crawl, which also downloads the pages, [`@eltjs/sdk-web-crawler`](../../../../sdks/web/crawler/README.md) follows the sitemap indexes for you.

## The steps

1. Put the URL of the index in a queue, with the depth 0.
2. Take the next URL from the queue and download it. Check the HTTP status.
3. Give the bytes to `decodeSitemap`, and the text to `parseSitemap`.
4. Keep each page of `pages` under its URL, so that a page in two sitemaps counts one time.
5. Add each URL of `sitemaps` that you did not see before to the queue, one level deeper. Stop with an error when the indexes nest too deep.
6. Do steps 2 to 5 again until the queue is empty.

## The program

The program serves a small site from `node:http`, so it needs no network. The site has an index, a gzipped url set, a text list, and a second index that points back to the first one. `collectPages` reads them all. A second call shows the error for a sitemap that does not exist.

```ts title="collect-pages.ts"
import { once } from 'node:events';
import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { gzipSync } from 'node:zlib';

import {
  type SitemapListing,
  decodeSitemap,
  parseSitemap,
} from '@eltjs/codec-sitemap';

type Page = SitemapListing['pages'][number];

const MAX_DEPTH = 3;

async function readListing(url: string): Promise<SitemapListing> {
  try {
    const response = await fetch(url, { signal: AbortSignal.timeout(60_000) });
    if (!response.ok) throw new Error(`HTTP ${response.status}`);
    return parseSitemap(
      decodeSitemap(new Uint8Array(await response.arrayBuffer())),
    );
  } catch (cause) {
    const reason = Error.isError(cause) ? cause.message : String(cause);
    throw new Error(`${url} could not be read: ${reason}`, { cause });
  }
}

async function collectPages(start: string): Promise<Map<string, Page>> {
  const pages = new Map<string, Page>();
  const seen = new Set([start]);
  const queue = [{ url: start, depth: 0 }];
  for (let next = queue.shift(); next; next = queue.shift()) {
    const listing = await readListing(next.url);
    console.log(
      `${new URL(next.url).pathname}: ${listing.pages.length} pages, ${listing.sitemaps.length} sitemaps`,
    );
    for (const page of listing.pages)
      if (!pages.has(page.url)) pages.set(page.url, page);
    for (const url of listing.sitemaps) {
      if (seen.has(url)) continue;
      if (next.depth === MAX_DEPTH)
        throw new Error(`${next.url} nests deeper than ${MAX_DEPTH} levels`);
      seen.add(url);
      queue.push({ url, depth: next.depth + 1 });
    }
  }
  return pages;
}

// The small site. It gets a free port, so each index is made for its origin.
const index = (...urls: string[]) =>
  `<sitemapindex xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">${urls
    .map((url) => `<sitemap><loc>${url}</loc></sitemap>`)
    .join('')}</sitemapindex>`;
const files: Record<string, (origin: string) => string | Uint8Array> = {
  '/sitemap.xml': (origin) =>
    index(
      `${origin}/products.xml.gz`,
      `${origin}/pages.txt`,
      `${origin}/archive.xml`,
    ),
  '/products.xml.gz': () =>
    gzipSync(`<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
  <url><loc>https://example.com/shoes</loc><lastmod>2026-12-01</lastmod></url>
  <url><loc>https://example.com/hats</loc><lastmod>2026-12-08</lastmod></url>
</urlset>`),
  '/pages.txt': () => 'https://example.com/about\nhttps://example.com/shoes\n',
  // This index points back to the first one.
  '/archive.xml': (origin) => index(`${origin}/sitemap.xml`),
};

await using server = createServer((request, response) => {
  const file = files[request.url ?? ''];
  if (file === undefined) response.writeHead(404).end();
  else response.end(file(`http://${request.headers.host}`));
});
await once(server.listen(0, '127.0.0.1'), 'listening');
const origin = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;

const pages = await collectPages(`${origin}/sitemap.xml`);
for (const { url, lastModified } of pages.values())
  console.log({ url, lastModified });

try {
  await collectPages(`${origin}/missing.xml`);
} catch (error) {
  if (!Error.isError(error)) throw error;
  console.log(error.message.replace(origin, ''));
}
```

Output:

```
/sitemap.xml: 0 pages, 3 sitemaps
/products.xml.gz: 2 pages, 0 sitemaps
/pages.txt: 2 pages, 0 sitemaps
/archive.xml: 0 pages, 1 sitemaps
{ url: 'https://example.com/shoes', lastModified: '2026-12-01' }
{ url: 'https://example.com/hats', lastModified: '2026-12-08' }
{ url: 'https://example.com/about', lastModified: null }
/missing.xml could not be read: HTTP 404
```

## Why it works

`parseSitemap` gives the same type, `SitemapListing`, for each format. The loop thus does not ask what a file is: it keeps the `pages` and follows the `sitemaps`. `decodeSitemap` finds gzip by the first two bytes, not by the file name or a header, so `products.xml.gz` needs no special case ([sitemap.ts](../../src/sitemap.ts)).

The set `seen` stops the cycle. `archive.xml` lists `sitemap.xml`, which is in the set, so the program does not download it again. The map `pages` has one entry for each URL: `https://example.com/shoes` is in two files and comes out one time.

`readListing` puts the URL of the sitemap in each error and keeps the first error as its `cause`. Without that, `HTTP 404` or a `SitemapFormatError` does not say which of the sitemaps failed.

## Things to know

- **The depth limit stops what the set cannot.** The set stops only a URL that comes back. A site that gives a new index URL each time needs the limit. Google does not support an index that lists another index ([Google Search Central](https://developers.google.com/search/docs/crawling-indexing/sitemaps/large-sitemaps)). The Search Console SDK of this repository still follows 3 levels, for sites that nest them, and the program uses the same limit ([sitemap-urls.ts](../../../../sdks/google/search-console/src/sitemap-urls.ts)).
- **One failed sitemap stops this program.** To keep the pages of the other sitemaps, catch the error of `readListing` in the loop and record it with the URL.
- **The first file that lists a page wins.** `shoes` keeps its `lastModified` because the url set comes before the text list, which has no dates. When the text list comes first, the date is lost.
- **The program does not check the host of a child.** The protocol lets an index list only sitemaps on its own site ([sitemaps.org](https://www.sitemaps.org/protocol.html)). When you do not trust the index, compare the origin of each child with the origin of the index before you download it.
- **The program downloads one file at a time, with no wait between two files.** An index can list up to 50,000 sitemaps ([sitemaps.org](https://www.sitemaps.org/protocol.html)). Add a delay for a site that limits its requests.

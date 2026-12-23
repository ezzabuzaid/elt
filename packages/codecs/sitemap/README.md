# @eltjs/codec-sitemap

A site lists its pages in a sitemap or a feed. This package reads the bytes of such a file and gives the URLs in it, with the dates, titles and language copies that the file declares. It reads XML sitemaps, sitemap indexes, RSS 2.0 feeds, Atom feeds and plain-text URL lists, gzipped or not, and gives the same type for each of them.

The package makes no network request. Your program downloads the file and gives the bytes to the package.

## Use it

```sh
npm install @eltjs/codec-sitemap
```

The package has ES modules only. This repository runs it on Node.js 26.

`decodeSitemap` changes the bytes of a file into text. `parseSitemap` changes the text into a listing.

```ts
import { gzipSync } from 'node:zlib';

import { decodeSitemap, parseSitemap } from '@eltjs/codec-sitemap';

// In your program, the bytes come from your HTTP client, such as
// new Uint8Array(await response.arrayBuffer()).
const bytes = gzipSync(`<?xml version="1.0" encoding="UTF-8"?>
<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9"
        xmlns:xhtml="http://www.w3.org/1999/xhtml">
  <url>
    <loc>https://example.com/shoes?size=42&amp;color=red</loc>
    <lastmod>2026-12-01</lastmod>
    <xhtml:link rel="alternate" hreflang="de-AT" href="https://example.com/at/schuhe"/>
  </url>
</urlset>`);

const listing = parseSitemap(decodeSitemap(bytes));
console.log(JSON.stringify(listing, null, 2));
```

Output:

```
{
  "pages": [
    {
      "url": "https://example.com/shoes?size=42&color=red",
      "lastModified": "2026-12-01",
      "published": null,
      "title": null,
      "localizedVersions": [
        {
          "language": "de-at",
          "url": "https://example.com/at/schuhe"
        }
      ]
    }
  ],
  "sitemaps": []
}
```

A value that the file does not give is `null`. A date is the text in the file, not a `Date`.

## Read a feed

Call the same function for a feed. An entry with a title and a publication date gives both.

```ts
import { parseSitemap } from '@eltjs/codec-sitemap';

const { pages } = parseSitemap(`<rss version="2.0"
     xmlns:itunes="http://www.itunes.com/dtds/podcast-1.0.dtd">
  <channel>
    <title>Example podcast</title>
    <item>
      <itunes:title>Credits</itunes:title>
      <title>Episode 2: Credits &copy; 2026</title>
      <link>https://example.com/episodes/2</link>
      <pubDate>Tue, 01 Dec 2026 10:00:00 GMT</pubDate>
    </item>
  </channel>
</rss>`);

for (const { url, title, published } of pages)
  console.log({ url, title, published });
```

Output:

```
{
  url: 'https://example.com/episodes/2',
  title: 'Episode 2: Credits © 2026',
  published: 'Tue, 01 Dec 2026 10:00:00 GMT'
}
```

The package reads the elements of a feed by their XML namespace. Thus a podcast or media feed reads whole: an `<itunes:title>`, a `<media:title>` or an `<atom:link>` in an RSS item does not change the title or the link of that item ([src/sitemap.test.ts](./src/sitemap.test.ts), #9764). A title, a date or a link that the entry has only in another namespace does not count.

## Read a sitemap index

A sitemap index lists other sitemaps, not pages. Its `pages` is empty, and `sitemaps` has the URL of each child sitemap. Download each child, and read it in the same way. The recipe [Collect every page that a sitemap index lists](./docs/recipes/collect-every-page-that-a-sitemap-index-lists.md) gives a full program.

```ts
import { parseSitemap } from '@eltjs/codec-sitemap';

const listing =
  parseSitemap(`<sitemapindex xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
  <sitemap><loc>https://example.com/pages.xml.gz</loc></sitemap>
  <sitemap><loc>https://example.com/news.xml</loc></sitemap>
</sitemapindex>`);

console.log(listing);
```

Output:

```
{
  pages: [],
  sitemaps: [
    'https://example.com/pages.xml.gz',
    'https://example.com/news.xml'
  ]
}
```

## Know what each format gives

| Format                                                             | `url`         | `lastModified` | `published`   | `title`   | `localizedVersions`                     |
| ------------------------------------------------------------------ | ------------- | -------------- | ------------- | --------- | --------------------------------------- |
| [XML sitemap](https://www.sitemaps.org/protocol.html) (`<urlset>`) | `<loc>`       | `<lastmod>`    | `null`        | `null`    | `<xhtml:link rel="alternate" hreflang>` |
| [RSS 2.0](https://www.rssboard.org/rss-specification) (`<rss>`)    | `<link>`      | `null`         | `<pubDate>`   | `<title>` | empty                                   |
| [Atom](https://www.rfc-editor.org/rfc/rfc4287) (`<feed>`)          | `<link href>` | `<updated>`    | `<published>` | `<title>` | empty                                   |
| Plain text, one URL on each line                                   | the line      | `null`         | `null`        | `null`    | empty                                   |

- For each of these formats, `sitemaps` is empty.
- An Atom link counts when its `rel` is `alternate` or absent. An RSS item or an Atom entry with two links that count gives two pages, and one with no such link gives no page.
- A title that has child elements, such as an Atom title of type `xhtml`, gives its text without the tags ([src/sitemap.test.ts](./src/sitemap.test.ts)). Markup that is escaped (`&lt;b&gt;`) or in a CDATA section is text in XML, so its tags stay in the title: `a &lt;b&gt;b&lt;/b&gt;` gives `a <b>b</b>`.
- The language of a language copy is in lower case ([ADR 0016 of the web pages source](../../sources/web/pages/docs/adr/0016-a-page-keeps-the-language-copies-that-it-and-its-listing-declare.md)). This package gives the URL of the copy as written, and does not resolve it.
- `parseSitemap` finds the format from the text, not from a file name or a content type. An empty text or an empty root element gives an empty listing.
- Numeric character references (`&#38;`) and common named entities of HTML, such as `&copy;` and `&euro;`, decode. Other named entities, such as `&eacute;`, stay as written. A reference to an internal entity of the `DOCTYPE`, such as `<!ENTITY host "…">`, stays as written, because its expansion is the billion-laughs attack ([src/sitemap.test.ts](./src/sitemap.test.ts)). An external entity or a parameter entity in the `DOCTYPE` fails the whole file: see [Errors](#errors).
- `decodeSitemap` finds gzip from the first two bytes, not from a `.gz` name. The text must be UTF-8.

## Errors

When `parseSitemap` rejects one entry of a sitemap or a sitemap index, or one line of a text list, it throws for the whole file and gives no listing. It does not reject an entry of a feed. A feed fails as a whole when its XML is malformed. The XML parser also refuses some well-formed files, feeds and sitemaps alike, such as one whose `DOCTYPE` declares an external entity.

`parseSitemap` skips these parts without an error, and gives the rest of the file:

- An RSS item that has no `<link>`, or only an empty one.
- An Atom `<link>` that has no `href`, or an empty one. An entry with no other link gives no page.
- An `<xhtml:link>` that has some of its attributes, but no `hreflang`, no `href` or no `rel="alternate"`. The page stays in the listing, without that language copy. An `<xhtml:link/>` with no attribute at all is not skipped: it fails the whole sitemap.

| Error                                               | When                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| --------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `SitemapFormatError` from `parseSitemap`            | The XML is malformed. The XML is well-formed, but its `DOCTYPE` declares an external entity (`SYSTEM` or `PUBLIC`), a parameter entity (`%`), an entity of more than 10,000 characters or more than 1,000 entities, or its elements nest too deep (the `maxNestedTags` limit of `fast-xml-parser`, 100 by default). The root element is not `urlset`, `sitemapindex`, `rss` or `feed`. A `<url>` or `<sitemap>` does not have exactly one `<loc>`. A `<url>` or `<sitemap>` has two `<lastmod>`, or an attribute on its `<loc>` or `<lastmod>`. An `<xhtml:link>` of a `<url>` has no attribute at all. A line of a text list is not a URL. |
| `SitemapFormatError` from `decodeSitemap`           | The bytes are not gzipped and are more than 50 MiB (52,428,800 bytes), the limit of the [sitemap protocol](https://www.sitemaps.org/protocol.html).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| An error of `node:zlib` from `decodeSitemap`        | The gzip data is corrupt or cut short (`Z_DATA_ERROR`, `Z_BUF_ERROR`), or its content is more than 50 MiB (`ERR_BUFFER_TOO_LARGE`).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| A `TypeError` of `TextDecoder` from `decodeSitemap` | The text is not UTF-8 (`ERR_ENCODING_INVALID_ENCODED_DATA`).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |

The errors of `node:zlib` and `TextDecoder` pass through unchanged. Thus a `catch` for `SitemapFormatError` only does not catch each file that cannot be read:

```ts
import {
  SitemapFormatError,
  decodeSitemap,
  parseSitemap,
} from '@eltjs/codec-sitemap';

const files = {
  'no-loc.xml': new TextEncoder().encode('<urlset><url></url></urlset>'),
  'corrupt.xml.gz': Uint8Array.of(0x1f, 0x8b, 1, 2, 3),
};

for (const [name, bytes] of Object.entries(files)) {
  try {
    parseSitemap(decodeSitemap(bytes));
  } catch (error) {
    if (error instanceof SitemapFormatError)
      console.log(`${name}: not a sitemap: ${error.message}`);
    else console.log(`${name}: not readable: ${error}`);
  }
}
```

Output:

```
no-loc.xml: not a sitemap: <urlset> url.0: Invalid input: expected object, received string
corrupt.xml.gz: not readable: Error: unknown compression method
```

## What the package does not do

- **It does not download.** It also does not follow a sitemap index to its children.
- **It does not check or resolve the URLs of an XML file.** A relative URL comes back as written, without the spaces around it. An empty `<loc>` gives a page with an empty URL. Only the lines of a text list must be absolute URLs.
- **It does not remove repeats.** A URL that is in the file twice is in `pages` twice.
- **It does not parse dates.** `lastModified` and `published` can hold any text.
- **It does not give `<priority>`, `<changefreq>` or the `<lastmod>` of a child sitemap.** `SitemapListing` has no field for them: a page has only the fields in [the table](#know-what-each-format-gives), and a child sitemap is only its URL.
- **It does not read JSON Feed, RDF (RSS 1.0) or the pagination of a feed.** [@eltjs/sdk-web-crawler](../../sdks/web/crawler/README.md) reads those with `feedsmith`.

## Who uses it

| Consumer                                                   | How                                                                                                                                                                                | Record                                                                                                                                                                                                         |
| ---------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [@eltjs/sdk-web-crawler](../../sdks/web/crawler/README.md) | `ListingReader` reads the sitemaps and feeds of a crawl with `decodeSitemap` and `parseSitemap`. The calls came from `sdk-web-discovery`, which the crawler replaced.              | [ADR 0001 of the crawler](../../sdks/web/crawler/docs/adr/0001-one-engine-downloads-and-each-reader-finds-one-kind-of-url.md) (commit 49b2a198). The first use is commit c9a7c5b6, which names no item for it. |
| `@eltjs/sdk-google-search-console` (not on npm)            | It downloads the sitemaps of a property, follows their indexes, and collects the page URLs. The package replaced the parser in the `sitemap-urls.ts` of the Search Console source. | Commit 101b262f, which made this package. It names no item or ADR.                                                                                                                                             |

## API

```ts
function decodeSitemap(bytes: Uint8Array): string;

function parseSitemap(text: string): SitemapListing;

type SitemapListing = {
  readonly pages: readonly {
    readonly url: string;
    readonly lastModified: string | null;
    readonly published: string | null;
    readonly title: string | null;
    readonly localizedVersions: readonly {
      readonly language: string;
      readonly url: string;
    }[];
  }[];
  readonly sitemaps: readonly string[];
};

class SitemapFormatError extends Error {
  readonly name = 'SitemapFormatError';
}
```

## Documentation

- [Collect every page that a sitemap index lists](./docs/recipes/collect-every-page-that-a-sitemap-index-lists.md)

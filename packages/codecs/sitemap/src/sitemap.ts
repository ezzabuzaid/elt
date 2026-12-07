import { gunzipSync } from 'node:zlib';

import {
  COMMON_HTML,
  CURRENCY,
  ENTITY_ACTION,
  EntityDecoder,
} from '@nodable/entities';
import { XMLParser } from 'fast-xml-parser';
import { SyntaxValidator } from 'fast-xml-validator';
import { z } from 'zod';

export class SitemapFormatError extends Error {
  override readonly name = 'SitemapFormatError';
}

export type SitemapListing = {
  readonly pages: readonly {
    readonly url: string;
    /** The raw text of a sitemap's lastmod or an Atom entry's updated: when the page last changed, not when it was published. */
    readonly lastModified: string | null;
    /** The raw text of an RSS item's pubDate or an Atom entry's published. Sitemaps and text lists have none. */
    readonly published: string | null;
    /** The text of an RSS item's title or an Atom entry's title. Sitemaps and text lists have none. */
    readonly title: string | null;
    /** The language copies of the page that a sitemap's <xhtml:link rel="alternate" hreflang> elements declare, the language in lower case and the URL as written. Feeds and text lists declare none. */
    readonly localizedVersions: readonly {
      readonly language: string;
      readonly url: string;
    }[];
  }[];
  readonly sitemaps: readonly string[];
};

// The protocol's ceiling for one sitemap file, uncompressed.
const MAX_BYTES = 50 * 1024 * 1024;

const parser = new XMLParser({
  removeNSPrefix: true,
  ignoreAttributes: false,
  attributeNamePrefix: '@',
  parseTagValue: false,
  // Numeric references (&#38;) and HTML's named entities, which feeds put in
  // titles. A DOCTYPE's own entities are blocked: no sitemap or feed format
  // declares one, and expanding them is the billion-laughs attack.
  entityDecoder: new EntityDecoder({
    namedEntities: { ...COMMON_HTML, ...CURRENCY },
    onInputEntity: () => ENTITY_ACTION.BLOCK,
  }),
  ignoreDeclaration: true,
  ignorePiTags: true,
  isArray: (name) => ['url', 'sitemap', 'item', 'entry', 'link'].includes(name),
});

/**
 * The text of a sitemap file, gzipped or not. zlib's and TextDecoder's own
 * errors pass through unchanged.
 */
export function decodeSitemap(bytes: Uint8Array): string {
  const body =
    bytes[0] === 0x1f && bytes[1] === 0x8b
      ? gunzipSync(bytes, { maxOutputLength: MAX_BYTES })
      : bytes;
  if (body.byteLength > MAX_BYTES)
    throw new SitemapFormatError(`larger than ${MAX_BYTES} bytes`);
  return new TextDecoder('utf-8', { fatal: true }).decode(body);
}

// The documents a sitemap can be, as fast-xml-parser shapes them: namespace
// prefixes removed, attributes under @, the elements isArray names always
// arrays, a repeated element it does not name an array, and an element with
// neither children nor attributes ''.
const empty = z.literal('');
const entry = z.object({ loc: z.string(), lastmod: z.string().optional() });
const alternate = z.object({
  '@rel': z.string().optional(),
  '@hreflang': z.string().optional(),
  '@href': z.string().optional(),
});
const urlset = z.object({
  url: z
    .array(entry.extend({ link: z.array(alternate).optional() }))
    .optional(),
});
const sitemapindex = z.object({ sitemap: z.array(entry).optional() });
// RSS 2.0 makes every element of an item optional, so an item may name no page.
const rss = z.object({
  channel: z
    .union([
      empty,
      z.object({
        item: z
          .array(
            z.union([
              empty,
              z.object({
                link: z.array(z.string()).optional(),
                pubDate: z.string().optional(),
                title: z.string().optional(),
              }),
            ]),
          )
          .optional(),
      }),
    ])
    .optional(),
});
const feed = z.object({
  entry: z
    .array(
      z.union([
        empty,
        z.object({
          link: z
            .array(
              z.object({
                '@href': z.string().optional(),
                '@rel': z.string().optional(),
              }),
            )
            .optional(),
          published: z.string().optional(),
          updated: z.string().optional(),
          // A title with a type attribute, such as type="html", has its text under #text.
          title: z
            .union([z.string(), z.object({ '#text': z.string().optional() })])
            .optional(),
        }),
      ]),
    )
    .optional(),
});

// The document under its root element, or every way it breaks the format,
// such as a <url> without exactly one <loc>. An empty root lists nothing.
function parseRoot<Schema extends z.ZodType>(
  root: string,
  schema: Schema,
  value: unknown,
): z.infer<Schema> | undefined {
  if (value === '') return undefined;
  const parsed = schema.safeParse(value);
  if (parsed.success) return parsed.data;
  throw new SitemapFormatError(
    `<${root}> ${parsed.error.issues.map(({ path, message }) => `${path.join('.')}: ${message}`).join('; ')}`,
  );
}

/**
 * The page URLs and child sitemaps one sitemap lists: an XML url set, a
 * sitemap index, an RSS 2.0 or Atom feed, or a plain-text list.
 */
export function parseSitemap(text: string): SitemapListing {
  if (!text.trimStart().startsWith('<')) {
    const lines = text
      .split(/\r?\n/)
      .map((line) => line.trim())
      .filter(Boolean);
    for (const line of lines)
      if (!URL.canParse(line))
        throw new SitemapFormatError(
          `line ${JSON.stringify(line)} is not a URL`,
        );
    return {
      pages: lines.map((url) => ({
        url,
        lastModified: null,
        published: null,
        title: null,
        localizedVersions: [],
      })),
      sitemaps: [],
    };
  }
  let document: unknown;
  try {
    SyntaxValidator.validate(text);
    document = parser.parse(text);
  } catch (error) {
    // fast-xml-validator and fast-xml-parser throw an Error whose message
    // names the fault.
    if (!Error.isError(error)) throw error;
    throw new SitemapFormatError(error.message);
  }
  const loc = ({ loc }: z.infer<typeof entry>) => loc.trim();
  const hint = (value: string | undefined) => value?.trim() || null;
  if (typeof document === 'object' && document !== null) {
    if ('urlset' in document) {
      const set = parseRoot('urlset', urlset, document.urlset);
      return {
        pages: (set?.url ?? []).map((page) => ({
          url: loc(page),
          lastModified: hint(page.lastmod),
          published: null,
          title: null,
          localizedVersions: (page.link ?? []).flatMap((link) => {
            const language = link['@hreflang']?.trim().toLowerCase();
            const url = link['@href']?.trim();
            return link['@rel'] === 'alternate' && language && url
              ? [{ language, url }]
              : [];
          }),
        })),
        sitemaps: [],
      };
    }
    if ('sitemapindex' in document) {
      const index = parseRoot(
        'sitemapindex',
        sitemapindex,
        document.sitemapindex,
      );
      return {
        pages: [],
        sitemaps: (index?.sitemap ?? []).map(loc),
      };
    }
    if ('rss' in document) {
      const channel = parseRoot('rss', rss, document.rss)?.channel;
      return {
        pages:
          channel === undefined || channel === ''
            ? []
            : (channel.item ?? []).flatMap((item) =>
                item === ''
                  ? []
                  : (item.link ?? []).map((url) => ({
                      url,
                      lastModified: null,
                      published: hint(item.pubDate),
                      title: hint(item.title),
                      localizedVersions: [],
                    })),
              ),
        sitemaps: [],
      };
    }
    if ('feed' in document) {
      const atom = parseRoot('feed', feed, document.feed);
      return {
        pages: (atom?.entry ?? []).flatMap((item) =>
          item === ''
            ? []
            : (item.link ?? [])
                .filter((link) => (link['@rel'] ?? 'alternate') === 'alternate')
                .flatMap((link) => link['@href'] ?? [])
                .map((url) => ({
                  url,
                  lastModified: hint(item.updated),
                  published: hint(item.published),
                  title: hint(
                    typeof item.title === 'object'
                      ? item.title['#text']
                      : item.title,
                  ),
                  localizedVersions: [],
                })),
        ),
        sitemaps: [],
      };
    }
  }
  throw new SitemapFormatError(
    'not a sitemap, sitemap index, RSS or Atom document',
  );
}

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

// Numeric references (&#38;) and HTML's named entities, which feeds put in
// titles. A DOCTYPE's own entities are blocked: no sitemap or feed format
// declares one, and expanding them is the billion-laughs attack.
const entityDecoder = new EntityDecoder({
  namedEntities: { ...COMMON_HTML, ...CURRENCY },
  onInputEntity: () => ENTITY_ACTION.BLOCK,
});

const sitemapParser = new XMLParser({
  removeNSPrefix: true,
  ignoreAttributes: false,
  attributeNamePrefix: '@',
  parseTagValue: false,
  entityDecoder,
  ignoreDeclaration: true,
  ignorePiTags: true,
  isArray: (name) => ['url', 'sitemap', 'link'].includes(name),
});

// A feed mixes the elements of its format with those of other namespaces, such
// as <title> and <itunes:title>, so each name keeps its prefix here. The nodes
// keep the order of the document, for the text of a title that has markup.
const feedParser = new XMLParser({
  preserveOrder: true,
  ignoreAttributes: false,
  attributeNamePrefix: '@',
  parseTagValue: false,
  trimValues: false,
  entityDecoder,
  ignoreDeclaration: true,
  ignorePiTags: true,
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

// A node of a feed, as fast-xml-parser shapes it with preserveOrder: the text
// under #text, or the children under the element's name as the document writes
// it, with the attributes under :@.
type FeedNode = {
  readonly ':@'?: Readonly<Record<string, string>>;
  readonly '#text'?: string;
} & Readonly<Record<string, unknown>>;

function isFeedNode(node: unknown): node is FeedNode {
  if (typeof node !== 'object' || node === null) return false;
  if ('#text' in node && typeof node['#text'] !== 'string') return false;
  if (!(':@' in node)) return true;
  const attributes = node[':@'];
  return (
    typeof attributes === 'object' &&
    attributes !== null &&
    Object.values(attributes).every((value) => typeof value === 'string')
  );
}

type FeedElement = {
  readonly prefix: string;
  readonly local: string;
  readonly attributes: Readonly<Record<string, string>>;
  /** The namespace of each prefix in scope, under the attribute that binds it, such as @xmlns:atom. */
  readonly scope: Readonly<Record<string, string>>;
  readonly children: readonly FeedNode[];
};

function elementsOf(
  nodes: readonly FeedNode[],
  outer: FeedElement['scope'] = {},
): FeedElement[] {
  return nodes.flatMap(({ ':@': attributes = {}, ...node }) =>
    Object.entries(node).flatMap(([name, children]) => {
      if (!Array.isArray(children)) return [];
      const colon = name.indexOf(':');
      return [
        {
          prefix: name.slice(0, Math.max(colon, 0)),
          local: name.slice(colon + 1),
          attributes,
          scope: { ...outer, ...attributes },
          children,
        },
      ];
    }),
  );
}

// An undeclared prefix is its own namespace.
function namespaceOf({ prefix, scope }: FeedElement): string {
  return scope[prefix === '' ? '@xmlns' : `@xmlns:${prefix}`]?.trim() ?? prefix;
}

function textOf(nodes: readonly FeedNode[]): string {
  return nodes
    .map(
      (node) =>
        node['#text'] ??
        elementsOf([node])
          .map(({ children }) => textOf(children))
          .join(''),
    )
    .join('');
}

// The text of an optional field, or null for one that holds only white space.
function hint(value: string | undefined): string | null {
  const text = value?.trim();
  return text === undefined || text === '' ? null : text;
}

// The pages of an RSS 2.0 or Atom feed that sitemapParser read without an error.
// Both formats let an item name no page.
function feedPages(text: string): SitemapListing['pages'] {
  const nodes: unknown = feedParser.parse(text);
  if (!Array.isArray(nodes) || !nodes.every(isFeedNode))
    throw new SitemapFormatError('the parser gave no nodes');
  return elementsOf(nodes).flatMap((root) => {
    // An element belongs to the format when it has the root's prefix, mostly
    // none, or another prefix of the root's namespace.
    const all = (parent: FeedElement, local: string) =>
      elementsOf(parent.children, parent.scope).filter(
        (element) =>
          element.local === local &&
          (element.prefix === root.prefix ||
            namespaceOf(element) === namespaceOf(root)),
      );
    const first = (parent: FeedElement, local: string) =>
      textOf(all(parent, local)[0]?.children ?? []).trim() || null;
    if (root.local === 'feed')
      return all(root, 'entry').flatMap((entry) =>
        all(entry, 'link')
          .filter(
            ({ attributes }) =>
              (attributes['@rel']?.trim() ?? 'alternate') === 'alternate',
          )
          .flatMap(({ attributes }) => hint(attributes['@href']) ?? [])
          .map((url) => ({
            url,
            lastModified: first(entry, 'updated'),
            published: first(entry, 'published'),
            title: first(entry, 'title'),
            localizedVersions: [],
          })),
      );
    return all(root, 'channel')
      .flatMap((channel) => all(channel, 'item'))
      .flatMap((item) =>
        all(item, 'link')
          .flatMap(({ children }) => textOf(children).trim() || [])
          .map((url) => ({
            url,
            lastModified: null,
            published: first(item, 'pubDate'),
            title: first(item, 'title'),
            localizedVersions: [],
          })),
      );
  });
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
    document = sitemapParser.parse(text);
  } catch (error) {
    // fast-xml-validator and fast-xml-parser throw an Error whose message
    // names the fault.
    if (!Error.isError(error)) throw error;
    throw new SitemapFormatError(error.message);
  }
  const loc = ({ loc }: z.infer<typeof entry>) => loc.trim();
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
            const language = hint(link['@hreflang']?.toLowerCase());
            const url = hint(link['@href']);
            return link['@rel'] === 'alternate' &&
              language !== null &&
              url !== null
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
    if ('rss' in document || 'feed' in document)
      return { pages: feedPages(text), sitemaps: [] };
  }
  throw new SitemapFormatError(
    'not a sitemap, sitemap index, RSS or Atom document',
  );
}

import { SyntaxValidator } from 'fast-xml-validator';
import {
  ParseError,
  detectAtomFeed,
  detectJsonFeed,
  detectRdfFeed,
  detectRssFeed,
  parseAtomFeed,
  parseJsonFeed,
  parseRdfFeed,
  parseRssFeed,
} from 'feedsmith';

import { type SitemapListing, parseSitemap } from '@eltjs/codec-sitemap';

export const paginationLinks = [
  'next',
  'prev',
  'prev-archive',
  'next-archive',
].map((rel) => ({ rel }));

/**
 * A listing: its pages, the sitemaps that a sitemap index lists, the other
 * pages of a feed, whether it is a feed, and for a feed the time its items
 * cover, which it rolls off later.
 */
type Listing = SitemapListing & {
  readonly pagination: readonly string[];
  readonly feed: boolean;
  readonly span: number | null;
};

export function readListing(text: string): Listing {
  if (detectJsonFeed(text)) {
    const feed = parseJsonFeed(text);
    return {
      pages: (feed.items ?? []).flatMap((item) =>
        item.url === undefined
          ? []
          : [
              {
                url: item.url,
                lastModified: item.date_modified ?? null,
                published: item.date_published ?? null,
                title: item.title ?? null,
                localizedVersions: [],
              },
            ],
      ),
      sitemaps: [],
      pagination: feed.next_url === undefined ? [] : [feed.next_url],
      feed: true,
      span: span(
        (feed.items ?? []).map(
          (item) => item.date_published ?? item.date_modified,
        ),
      ),
    };
  }
  if (detectRdfFeed(text)) {
    // Feedsmith parses RDF without asking its XML parser to validate it.
    SyntaxValidator.validate(text);
    const feed = parseRdfFeed(text);
    return {
      pages: (feed.items ?? []).flatMap((item) =>
        item.link === undefined
          ? []
          : [
              {
                url: item.link,
                lastModified: null,
                published: null,
                title: item.title ?? null,
                localizedVersions: [],
              },
            ],
      ),
      sitemaps: [],
      pagination: [],
      feed: true,
      span: null,
    };
  }
  const listing = parseSitemap(text);
  const isAtom = detectAtomFeed(text);
  const isRss = detectRssFeed(text);
  const atom = isAtom ? parsed(parseAtomFeed, text) : undefined;
  const rss =
    atom === undefined && isRss ? parsed(parseRssFeed, text) : undefined;
  const links = atom?.links ?? rss?.atom?.links;
  return {
    ...listing,
    pagination: (links ?? []).flatMap((link) =>
      link.href !== undefined &&
      link.rel !== undefined &&
      paginationLinks.some(({ rel }) => rel === link.rel)
        ? [link.href]
        : [],
    ),
    feed: isAtom || isRss,
    span: span(
      atom
        ? (atom.entries ?? []).map((entry) => entry.published ?? entry.updated)
        : (rss?.items ?? []).map((item) => item.pubDate),
    ),
  };
}

// Feedsmith refuses a feed with no items, and one whose root has the wrong
// namespace. parseSitemap read its pages, so it only tells no pagination and
// no dates.
function parsed<Feed>(
  parse: (text: string) => Feed,
  text: string,
): Feed | undefined {
  try {
    return parse(text);
  } catch (error) {
    if (error instanceof ParseError) return undefined;
    throw error;
  }
}

// From the oldest publication date to the newest; null with fewer than two dates, as a sitemap has.
function span(dates: readonly (string | undefined)[]): number | null {
  const times = dates.flatMap((date) => {
    const time = date === undefined ? Number.NaN : Date.parse(date);
    return Number.isNaN(time) ? [] : [time];
  });
  return times.length < 2 ? null : Math.max(...times) - Math.min(...times);
}

import type { Got } from 'got';

import {
  HTMLExtraction,
  MarkdownExtraction,
  WebArticle,
} from '@eltjs/sdk-web-article';

import { type ExtractorRun, RecordExtractor } from './record-extractor.ts';

const text = { type: 'string' } as const;
const nullableText = { type: ['string', 'null'] } as const;

/** One readable article per page, native Markdown first. */
export class ArticleExtractor extends RecordExtractor {
  readonly properties = {
    articleUrl: {
      ...text,
      description:
        'The declared canonical URL, or the final URL when the page declares none. Not a key: two URLs of one article, such as with and without a trailing slash, are two records with one articleUrl, and many pages can declare one canonical URL.',
    },
    url: { ...text, description: 'Final HTTP response URL after redirects.' },
    canonicalUrl: {
      ...nullableText,
      description:
        'Declared HTTP(S) canonical URL, from the head or else the Link header.',
    },
    localizedVersions: {
      type: 'array',
      items: {
        type: 'object',
        properties: {
          language: {
            type: 'string',
            description:
              'The language code, such as en or de-de, in lower case.',
          },
          url: { type: 'string', description: 'The URL of the copy.' },
        },
        required: ['language', 'url'],
      },
      description:
        'The language copies that the page declares with rel="alternate" hreflang, in its head and its Link header, itself included; empty when it declares none.',
    },
    title: { ...nullableText, description: 'Extracted article title.' },
    byline: {
      ...nullableText,
      description: 'Author metadata as supplied by the page.',
    },
    publishedTime: {
      ...nullableText,
      description:
        'Publication metadata as supplied, without date inference or conversion.',
    },
    inferredPublished: {
      type: ['string', 'null'],
      format: 'date-time',
      description:
        'The publication time that the page declares or, when it declares none, a date in the text near its title at 00:00 UTC, which is a guess; null when the page shows no date that parses.',
    },
    content: { ...text, description: 'Sanitized article HTML.' },
    markdown: {
      ...text,
      description:
        'Native Markdown body when available, otherwise converted from sanitized article HTML.',
    },
    textContent: {
      ...text,
      description: 'Readable article text, with paragraph and table structure.',
    },
    length: {
      type: 'integer',
      minimum: 0,
      description: 'Length of textContent in JavaScript string units.',
    },
    excerpt: {
      ...nullableText,
      description: 'Extracted description or first-paragraph excerpt.',
    },
    siteName: { ...nullableText, description: 'Publisher metadata.' },
    lang: { ...nullableText, description: 'Declared content language.' },
    dir: { ...nullableText, description: 'Declared content direction.' },
    list: {
      type: 'boolean',
      description:
        'The page lists other pages, such as a category, an archive or a blog index, rather than being one article: it declares a schema.org CollectionPage, or its content is two or more linked article cards that hold most of its words, or, when it declares no type, more than a third of its words link two or more pages of its origin.',
    },
    free: {
      type: ['boolean', 'null'],
      description:
        'Whether the page declares that it is free to read (schema.org isAccessibleForFree, of its article before any other item); null when it declares neither true nor false. When false, the text can be a preview.',
    },
    omitted: {
      type: ['array', 'null'],
      items: { type: 'string' },
      description:
        'The text blocks that content leaves out of the article or main that the page declares, such as a date row or a footer, in the order of the page; null when the page declares none that holds the content.',
    },
  } as const;

  open(http: Got): ExtractorRun {
    const article = new WebArticle(
      [new MarkdownExtraction(), new HTMLExtraction()],
      http,
    );
    return {
      negotiation: article.negotiation,
      async read(response, signal) {
        const download = await article.read(response, signal);
        return {
          fingerprint: download.fingerprint,
          async records() {
            const extracted = await download.extract();
            return extracted === null
              ? []
              : [
                  {
                    ...extracted,
                    articleUrl: extracted.canonicalUrl ?? extracted.url,
                    // Readability's public result permits undefined metadata; stream cells use null.
                    title: extracted.title ?? null,
                    byline: extracted.byline ?? null,
                    publishedTime: extracted.publishedTime ?? null,
                    excerpt: extracted.excerpt ?? null,
                    siteName: extracted.siteName ?? null,
                    lang: extracted.lang ?? null,
                    dir: extracted.dir ?? null,
                  },
                ];
          },
        };
      },
    };
  }
}

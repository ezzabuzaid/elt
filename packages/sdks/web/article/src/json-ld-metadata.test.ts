import assert from 'node:assert/strict';

import { TcpEndpoint } from '@zukhruf/net';
import { HttpServer } from '@zukhruf/net/http';
import { test } from '@zukhruf/parameterized-test';
import got from 'got';

import { HTMLExtraction, WebArticle } from './index.ts';

// Fortune's NewsArticle block, trimmed to the fields Readability reads; its
// @context is an array, as JSON-LD 1.1 allows.
const fortuneContext = [
  'https://schema.org',
  { stnMeta: { '@id': 'https://stnvideo.com', '@type': '@json' } },
];

void test.each(
  [
    { name: 'a string @context', context: 'https://schema.org' },
    {
      name: 'an array @context with an extra term (Fortune)',
      context: fortuneContext,
    },
    { name: 'an http @context in an array', context: ['http://schema.org/'] },
  ],
  ({ name, context }) =>
    test(`the article date and headline come from JSON-LD whatever form its schema.org @context takes: ${name}`, async (t) => {
      await using upstream = await new HttpServer((_request, response) => {
        response.writeHead(200, { 'content-type': 'text/html' }).end(`
      <html><head><title>Beef imports fall short | Fortune</title>
      <meta property="og:type" content="article">
      <script type="application/ld+json">${JSON.stringify({
        '@context': context,
        '@type': 'NewsArticle',
        headline: 'Beef imports at lower tariffs have lagged',
        datePublished: '2026-10-26T21:03:24-00:00',
        dateModified: '2026-10-27T15:44:00-00:00',
      })}</script></head><body><article>
        <h1>Beef imports at lower tariffs have lagged</h1>
        <p>Shipments have lagged and prices have not moved.</p>
      </article></body></html>`);
      }).serve(new TcpEndpoint());

      const article = await new WebArticle([new HTMLExtraction()], got).fetch(
        upstream.origin,
        t.signal,
      );

      assert.ok(article, JSON.stringify(context));
      assert.equal(
        article.publishedTime,
        '2026-10-26T21:03:24-00:00',
        JSON.stringify(context),
      );
      assert.equal(
        article.title,
        'Beef imports at lower tariffs have lagged',
        JSON.stringify(context),
      );
    }),
);

test('a JSON-LD script that is not JSON leaves the article and the date of a valid script', async (t) => {
  await using upstream = await new HttpServer((_request, response) => {
    response.writeHead(200, { 'content-type': 'text/html' }).end(`
      <html><head><title>Beef imports fall short | Fortune</title>
      <script type="application/ld+json">{"@context": ["https://schema.org",</script>
      <script type="application/ld+json">${JSON.stringify({
        '@context': fortuneContext,
        '@type': 'NewsArticle',
        headline: 'Beef imports at lower tariffs have lagged',
        datePublished: '2026-10-26T21:03:24-00:00',
      })}</script></head><body><article>
        <h1>Beef imports at lower tariffs have lagged</h1>
        <p>Shipments have lagged and prices have not moved.</p>
      </article></body></html>`);
  }).serve(new TcpEndpoint());

  const article = await new WebArticle([new HTMLExtraction()], got).fetch(
    upstream.origin,
    t.signal,
  );

  assert.ok(article);
  assert.equal(article.publishedTime, '2026-10-26T21:03:24-00:00');
  assert.match(article.textContent, /Shipments have lagged/);
});

void test.each(
  [
    {
      name: 'an article for subscribers',
      declared:
        '{"@context":"https://schema.org","@type":"NewsArticle","isAccessibleForFree":false}',
      free: false,
    },
    {
      name: 'a value written as text, in a graph',
      declared:
        '{"@context":"https://schema.org","@graph":[{"@type":"WebSite"},{"@type":"NewsArticle","isAccessibleForFree":"False"}]}',
      free: false,
    },
    {
      name: 'a free article',
      declared:
        '{"@context":"https://schema.org","@type":"NewsArticle","isAccessibleForFree":true}',
      free: true,
    },
    {
      name: 'a free article beside a product that costs money',
      declared:
        '[{"@context":"https://schema.org","@type":"NewsArticle","isAccessibleForFree":"https://schema.org/True"},{"@context":"https://schema.org","@type":"SoftwareApplication","isAccessibleForFree":false}]',
      free: true,
    },
    {
      name: 'a recipe for subscribers',
      declared:
        '{"@context":"https://schema.org","@type":"Recipe","isAccessibleForFree":false}',
      free: false,
    },
    {
      name: 'an article whose type is written as an address',
      declared:
        '[{"@type":"https://schema.org/NewsArticle","isAccessibleForFree":true},{"@context":"https://schema.org","@type":"Product","isAccessibleForFree":false}]',
      free: true,
    },
    {
      name: 'a value that says nothing',
      declared:
        '{"@context":"https://schema.org","@type":"NewsArticle","isAccessibleForFree":null}',
      free: null,
    },
    {
      name: 'no declaration',
      declared: '{"@context":"https://schema.org","@type":"NewsArticle"}',
      free: null,
    },
  ],
  ({ name, declared, free }) =>
    test(`an article tells whether its page declares that it is free to read: ${name}`, async (t) => {
      await using upstream = await new HttpServer((_request, response) => {
        response.setHeader('content-type', 'text/html; charset=utf-8');
        response.end(`<html><head><title>Dry beds</title>
          <script type="application/ld+json">${declared}</script></head><body>
          <article><h1>Dry beds</h1><p>The north beds dried faster than the south beds in the first week of the trial.</p></article></body></html>`);
      }).serve(new TcpEndpoint());

      const article = await new WebArticle([new HTMLExtraction()], got).fetch(
        upstream.origin,
        t.signal,
      );

      assert.equal(article?.free, free);
    }),
);

import assert from 'node:assert/strict';

import { test } from '@zukhruf/parameterized-test';

import { parseSitemap } from './index.ts';

test('a numeric character reference in a sitemap URL decodes', () => {
  const listing = parseSitemap(
    '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9"><url><loc>https://a.test/?x=1&#38;y=2&#x26;z=3</loc></url></urlset>',
  );

  assert.deepEqual(
    listing.pages.map(({ url }) => url),
    ['https://a.test/?x=1&y=2&z=3'],
  );
});

test("an HTML named entity in a feed item's title decodes", () => {
  const listing = parseSitemap(
    '<rss version="2.0"><channel><item><title>Credits &copy; 2026 &euro;</title><link>https://a.test/credits</link></item></channel></rss>',
  );

  assert.deepEqual(
    listing.pages.map(({ title }) => title),
    ['Credits © 2026 €'],
  );
});

test('an entity that the document declares in its own DOCTYPE stays as written', () => {
  const listing = parseSitemap(
    '<!DOCTYPE urlset [<!ENTITY host "https://elsewhere.test">]><urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9"><url><loc>https://a.test/&host;</loc></url></urlset>',
  );

  assert.deepEqual(
    listing.pages.map(({ url }) => url),
    ['https://a.test/&host;'],
  );
});

void test.each(
  [
    {
      element: '<itunes:title>',
      twin: '<itunes:title>Episode 2: the long title</itunes:title>',
    },
    {
      element: '<atom:link>',
      twin: '<atom:link rel="self" href="https://a.test/2.xml"/>',
    },
    { element: '<media:title>', twin: '<media:title>Cover</media:title>' },
  ],
  ({ element, twin }) =>
    test(`an RSS item with an ${element} before its own fields keeps its own title and link, and so does every other item`, () => {
      const listing = parseSitemap(
        `<rss version="2.0" xmlns:itunes="http://www.itunes.com/dtds/podcast-1.0.dtd" xmlns:atom="http://www.w3.org/2005/Atom" xmlns:media="http://search.yahoo.com/mrss/"><channel>
          <item><title>One</title><link>https://a.test/1</link></item>
          <item>${twin}<title>Two</title><link>https://a.test/2</link></item>
        </channel></rss>`,
      );

      assert.deepEqual(
        listing.pages.map(({ url, title }) => ({ url, title })),
        [
          { url: 'https://a.test/1', title: 'One' },
          { url: 'https://a.test/2', title: 'Two' },
        ],
      );
    }),
);

void test.each(
  [
    {
      element: '<title>',
      item: '<title type="text">One</title><link>https://a.test/1</link><pubDate>Tue, 01 Dec 2026 10:00:00 GMT</pubDate>',
    },
    {
      element: '<link>',
      item: '<title>One</title><link type="text/html">https://a.test/1</link><pubDate>Tue, 01 Dec 2026 10:00:00 GMT</pubDate>',
    },
    {
      element: '<pubDate>',
      item: '<title>One</title><link>https://a.test/1</link><pubDate zone="GMT">Tue, 01 Dec 2026 10:00:00 GMT</pubDate>',
    },
  ],
  ({ element, item }) =>
    test(`an attribute on the ${element} of an RSS item changes nothing in its page`, () => {
      const listing = parseSitemap(
        `<rss version="2.0"><channel><item>${item}</item></channel></rss>`,
      );

      assert.deepEqual(listing.pages, [
        {
          url: 'https://a.test/1',
          lastModified: null,
          published: 'Tue, 01 Dec 2026 10:00:00 GMT',
          title: 'One',
          localizedVersions: [],
        },
      ]);
    }),
);

void test.each(
  [
    {
      case: 'a <media:title> before its own title',
      fields:
        '<media:title>Cover</media:title><title>One</title><updated>2026-12-01T10:00:00Z</updated>',
    },
    {
      case: 'an attribute on its <updated>',
      fields:
        '<title>One</title><updated zone="UTC">2026-12-01T10:00:00Z</updated>',
    },
  ],
  ({ case: name, fields }) =>
    test(`an Atom entry with ${name} keeps its own title and date`, () => {
      const listing = parseSitemap(
        `<feed xmlns="http://www.w3.org/2005/Atom" xmlns:media="http://search.yahoo.com/mrss/"><entry>${fields}<link href="https://a.test/1"/></entry></feed>`,
      );

      assert.deepEqual(
        listing.pages.map(({ url, title, lastModified }) => ({
          url,
          title,
          lastModified,
        })),
        [
          {
            url: 'https://a.test/1',
            title: 'One',
            lastModified: '2026-12-01T10:00:00Z',
          },
        ],
      );
    }),
);

test('an Atom title of type xhtml gives its text in the order of the document', () => {
  const listing = parseSitemap(
    '<feed xmlns="http://www.w3.org/2005/Atom"><entry><title type="xhtml"><div xmlns="http://www.w3.org/1999/xhtml">Less <b>is</b> more &amp; better</div></title><link href="https://a.test/1"/></entry></feed>',
  );

  assert.deepEqual(
    listing.pages.map(({ title }) => title),
    ['Less is more & better'],
  );
});

test('an Atom feed that writes its elements with a prefix gives its entries', () => {
  const listing = parseSitemap(
    '<a:feed xmlns:a="http://www.w3.org/2005/Atom" xmlns:media="http://search.yahoo.com/mrss/"><a:entry><media:title>Cover</media:title><a:title>One</a:title><a:link href="https://a.test/1"/></a:entry></a:feed>',
  );

  assert.deepEqual(
    listing.pages.map(({ url, title }) => ({ url, title })),
    [{ url: 'https://a.test/1', title: 'One' }],
  );
});

test('an Atom entry that declares its own prefix for Atom gives its page', () => {
  const listing = parseSitemap(
    '<feed xmlns="http://www.w3.org/2005/Atom"><entry xmlns:atom="http://www.w3.org/2005/Atom"><atom:title>One</atom:title><atom:link href="https://a.test/1"/></entry></feed>',
  );

  assert.deepEqual(
    listing.pages.map(({ url, title }) => ({ url, title })),
    [{ url: 'https://a.test/1', title: 'One' }],
  );
});

test('an RSS item with an empty link gives no page', () => {
  const listing = parseSitemap(
    '<rss version="2.0"><channel><item><title>One</title><link></link></item><item><title>Two</title><link>https://a.test/2</link></item></channel></rss>',
  );

  assert.deepEqual(
    listing.pages.map(({ url }) => url),
    ['https://a.test/2'],
  );
});

import assert from 'node:assert/strict';
import { test } from 'node:test';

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

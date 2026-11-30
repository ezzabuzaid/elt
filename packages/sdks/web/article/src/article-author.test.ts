import assert from 'node:assert/strict';

import { TcpEndpoint } from '@zukhruf/net';
import { HttpServer } from '@zukhruf/net/http';
import { test } from '@zukhruf/parameterized-test';
import got from 'got';

import { HTMLExtraction, WebArticle } from './index.ts';

test('publication datelines do not become authors or erase dates mentioned in prose', async (t) => {
  await using upstream = await new HttpServer((_request, response) => {
    response.writeHead(200, { 'content-type': 'text/html' }).end(`
      <html><head><title>Field notes</title></head><body><article>
        <h1>Field notes</h1>
        <h6 class="dateline">Wednesday, 21 October 2026</h6>
        <p>Read the <a href="/study">field study</a>.</p>
        <p>Measurements began on 21 October 2026.</p>
      </article></body></html>`);
  }).serve(new TcpEndpoint());
  const article = await new WebArticle([new HTMLExtraction()], got).fetch(
    upstream.origin,
    t.signal,
  );
  assert.ok(article);
  assert.equal(article.byline, null);
  assert.equal(article.publishedTime, null);
  assert.match(article.textContent, /Measurements began on 21 October 2026/);
  assert.match(article.markdown, /Measurements began on 21 October 2026/);
  assert.match(article.textContent, /Read the field study/);
});

void test.each(
  [
    {
      name: 'a meta author',
      head: '<meta name="author" content="May">',
      byline: '',
      expected: 'May',
    },
    {
      name: 'JSON-LD authors over a meta author',
      head: '<meta name="author" content="Fallback name"><script type="application/ld+json">{"@context":"https://schema.org","@type":"NewsArticle","headline":"Field notes","author":[{"@type":"Person","name":"Lina"},{"@type":"Person","name":"Omar"}]}</script>',
      byline: '',
      expected: 'Lina, Omar',
    },
    {
      name: 'a rel="author" span in a dateline',
      head: '',
      byline:
        '<div class="post-dateline"><time>21 October 2026</time><span rel="author">Lina Haddad</span></div>',
      expected: 'Lina Haddad',
    },
    {
      name: 'a dateline-author class',
      head: '',
      byline: '<p class="dateline-author">June Brown</p>',
      expected: 'June Brown',
    },
    {
      name: 'a p-author class on a dateline',
      head: '',
      byline: '<p class="dateline p-author">Lina Haddad</p>',
      expected: 'Lina Haddad',
    },
    {
      name: 'an itemprop="author" dateline',
      head: '',
      byline:
        '<div id="dateline" itemprop="author"><span itemprop="name">Lina Haddad</span></div>',
      expected: 'Lina Haddad',
    },
    {
      name: 'a byline that keeps its "By"',
      head: '',
      byline: '<p class="byline">By Lina Haddad</p>',
      expected: 'By Lina Haddad',
    },
  ],
  ({ name, head, byline, expected }) =>
    test(`author metadata and author markup survive dateline normalization: ${name}`, async (t) => {
      await using upstream = await new HttpServer((_request, response) => {
        response.writeHead(200, { 'content-type': 'text/html' }).end(`
      <html><head><title>Field notes</title>${head}</head><body><article>
        <h1>Field notes</h1><h6 class="dateline">Wednesday, 21 October 2026</h6>
        ${byline}<p>Read the <a href="/study">field study</a>.</p>
      </article></body></html>`);
      }).serve(new TcpEndpoint());
      const article = await new WebArticle([new HTMLExtraction()], got).fetch(
        upstream.origin,
        t.signal,
      );
      assert.ok(article);
      assert.equal(article.byline, expected);
      assert.equal(article.publishedTime, null);
      assert.match(article.textContent, /Read the field study/);
    }),
);

void test.each(
  [
    { attributes: 'id="dateline"', date: 'mercredi 21 octobre 2026' },
    { attributes: 'class="post-dateLine muted"', date: '٢١ أكتوبر ٢٠٢٦' },
    { attributes: 'id="postDATELINE"', date: 'London — 21 October 2026' },
    { attributes: 'class="bydatelineline"', date: '21 October 2026' },
  ],
  ({ attributes, date }) =>
    test(`dateline hints in IDs and composite class names do not label localized dates as authors: ${attributes}`, async (t) => {
      await using upstream = await new HttpServer((_request, response) => {
        response.writeHead(200, { 'content-type': 'text/html' }).end(`
      <html><head><title>Field notes</title></head><body><article>
        <h1>Field notes</h1><p ${attributes}>${date}</p>
        <p>Read the <a href="/study">field study</a>.</p>
      </article></body></html>`);
      }).serve(new TcpEndpoint());
      const article = await new WebArticle([new HTMLExtraction()], got).fetch(
        upstream.origin,
        t.signal,
      );
      assert.ok(article);
      assert.equal(article.byline, null);
      assert.equal(article.publishedTime, null);
      assert.match(article.textContent, /Read the field study/);
    }),
);

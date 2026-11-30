import assert from 'node:assert/strict';

import { TcpEndpoint } from '@zukhruf/net';
import { HttpServer } from '@zukhruf/net/http';
import { test } from '@zukhruf/parameterized-test';
import got from 'got';

import { HTMLExtraction, WebArticle } from './index.ts';

void test.each(
  [
    {
      name: 'links in a div',
      html: '<html><body><div><a href="/">Home</a><a href="/login">Log in</a></div></body></html>',
    },
    {
      name: 'links in a localized list',
      html: '<html><body><ul><li><a href="/">Accueil</a></li><li><a href="/login">Connexion</a></li></ul></body></html>',
    },
    {
      name: 'links separated by whitespace and nbsp',
      html: '<html><body><div>\n&nbsp;<span><a href="/">Home</a></span>\t<span><a href="/login">Log in</a></span> </div></body></html>',
    },
  ],
  ({ name, html }) =>
    test(`unmarked link-only navigation returns no article: ${name}`, async (t) => {
      // A local page reproduces the reported markup without publisher changes.
      await using upstream = await new HttpServer((_request, response) => {
        response.setHeader('content-type', 'text/html; charset=utf-8');
        response.end(html);
      }).serve(new TcpEndpoint());

      const article = await new WebArticle([new HTMLExtraction()], got).fetch(
        upstream.origin,
        t.signal,
      );

      assert.equal(article, null);
    }),
);

test('a short linked post needs no article markup or minimum prose length', async (t) => {
  await using upstream = await new HttpServer((_request, response) => {
    response.setHeader('content-type', 'text/html; charset=utf-8');
    response.end(
      '<html><body><div>See <a href="/results">the complete results from our garden study</a>.</div></body></html>',
    );
  }).serve(new TcpEndpoint());

  const article = await new WebArticle([new HTMLExtraction()], got).fetch(
    upstream.origin,
    t.signal,
  );

  assert.ok(article);
  assert.equal(
    article.textContent,
    `See the complete results from our garden study [${upstream.origin}/results].`,
  );
  assert.ok(article.content.includes(`href="${upstream.origin}/results"`));
});

void test.each(
  [
    {
      name: 'an article element',
      html: '<html><body><article><p><a href="/first">First finding</a> <a href="/second">Second finding</a></p></article></body></html>',
    },
    {
      name: 'a div with role="article"',
      html: '<html><body><div role="article"><p><a href="/first">First finding</a> <a href="/second">Second finding</a></p></div></body></html>',
    },
  ],
  ({ name, html }) =>
    test(`declared articles retain posts consisting entirely of links: ${name}`, async (t) => {
      await using upstream = await new HttpServer((_request, response) => {
        response.setHeader('content-type', 'text/html; charset=utf-8');
        response.end(html);
      }).serve(new TcpEndpoint());

      const article = await new WebArticle([new HTMLExtraction()], got).fetch(
        upstream.origin,
        t.signal,
      );

      assert.ok(article);
      assert.equal(
        article.textContent,
        `First finding [${upstream.origin}/first] Second finding [${upstream.origin}/second]`,
      );
      assert.ok(article.content.includes(`href="${upstream.origin}/first"`));
      assert.ok(article.content.includes(`href="${upstream.origin}/second"`));
    }),
);

test('a standalone table retains cells whose entire contents are links', async (t) => {
  await using upstream = await new HttpServer((_request, response) => {
    response.setHeader('content-type', 'text/html; charset=utf-8');
    response.end(`<html><body><table>
      <tr><th><a href="/season">Season</a></th><th><a href="/rainfall">Rainfall</a></th></tr>
      <tr><td><strong><a href="/spring">Spring</a></strong></td><td><a href="/37">37 mm</a></td></tr>
      <tr><td><a href="/autumn">Autumn</a></td><td><a href="/52">52 mm</a></td></tr>
    </table></body></html>`);
  }).serve(new TcpEndpoint());

  const article = await new WebArticle([new HTMLExtraction()], got).fetch(
    upstream.origin,
    t.signal,
  );

  assert.ok(article);
  assert.match(article.textContent, /Spring.*37 mm/);
  assert.match(article.textContent, /Autumn.*52 mm/);
  assert.ok(article.content.includes(`href="${upstream.origin}/spring"`));
  assert.ok(article.content.includes(`href="${upstream.origin}/37"`));
});

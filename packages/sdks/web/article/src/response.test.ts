import assert from 'node:assert/strict';

import { TcpEndpoint } from '@zukhruf/net';
import { HttpServer } from '@zukhruf/net/http';
import { test } from '@zukhruf/parameterized-test';
import got, { HTTPError } from 'got';

import {
  ArticleError,
  type ArticlePage,
  HTMLExtraction,
  MarkdownExtraction,
  WebArticle,
} from './index.ts';

test('reading a downloaded response reuses its original bytes and defers extraction', async (t) => {
  const requests: string[] = [];
  await using upstream = await new HttpServer((request, response) => {
    requests.push(request.url ?? '');
    if (request.url === '/start')
      response.writeHead(302, { location: '/report' }).end();
    else
      response
        .writeHead(200, { 'content-type': 'text/html; charset=windows-1252' })
        .end(Buffer.from('<article><p>A café report.</p></article>', 'latin1'));
  }).serve(new TcpEndpoint());
  const signal = t.signal;
  const response = await got(`${upstream.origin}/start`, { signal });
  const originalBody = response.body;
  const extracted: ArticlePage[] = [];
  class CountedHTML extends HTMLExtraction {
    override async extract(page: ArticlePage, signal: AbortSignal) {
      extracted.push(page);
      return super.extract(page, signal);
    }
  }
  const reader = new WebArticle([new CountedHTML()], got);
  const download = await reader.read(response, signal);
  assert.equal(extracted.length, 0);
  assert.ok(download.fingerprint);
  const article = await download.extract();
  assert.equal(article?.url, `${upstream.origin}/report`);
  assert.equal(article.textContent, 'A café report.');
  assert.equal(extracted[0]?.body, response.rawBody);
  assert.equal(response.body, originalBody);
  assert.deepEqual(requests, ['/start', '/report']);
  const fetched = await reader.download(`${upstream.origin}/start`, signal);
  assert.equal(fetched.fingerprint, download.fingerprint);
});

test('a supplied Markdown response requests its HTML companion in read() and fingerprints its changes', async (t) => {
  const requests: string[] = [];
  let revision = 1;
  await using upstream = await new HttpServer((request, response) => {
    assert.equal(request.headers['x-client'], 'shared');
    if (request.headers.accept?.startsWith('text/markdown')) {
      requests.push('markdown');
      response
        .writeHead(200, { 'content-type': 'text/markdown' })
        .end('# Native title\n\nPublisher content.');
    } else {
      requests.push('html');
      response
        .writeHead(200, { 'content-type': 'text/html' })
        .end(
          `<meta name="author" content="Lina"><article><p>Companion revision ${revision}.</p></article>`,
        );
    }
  }).serve(new TcpEndpoint());
  const signal = t.signal;
  const http = got.extend({ headers: { 'x-client': 'shared' } });
  const response = await http(upstream.origin, {
    signal,
    responseType: 'buffer',
    headers: { accept: 'text/markdown' },
  });
  const reader = new WebArticle(
    [new MarkdownExtraction(), new HTMLExtraction()],
    http,
  );
  const fingerprints = new Set<string>();
  for (revision = 1; revision <= 2; revision++) {
    const download = await reader.read(response, signal);
    assert.ok(download.fingerprint);
    fingerprints.add(download.fingerprint);
    assert.equal(requests.length, revision + 1);
    const article = await download.extract();
    assert.equal(requests.length, revision + 1);
    assert.equal(article?.markdown, '# Native title\n\nPublisher content.');
    assert.equal(article.title, 'Native title');
    assert.equal(article.byline, 'Lina');
    assert.equal(article.textContent, `Companion revision ${revision}.`);
  }
  assert.equal(fingerprints.size, 2);
  assert.deepEqual(requests, ['markdown', 'html', 'html']);
});

void test.each(['header', 'markup'], (declaration) =>
  test(`supplied HTML follows advertised Markdown and keeps the original HTML as its companion: ${declaration}`, async (t) => {
    const requests: string[] = [];
    await using upstream = await new HttpServer((request, response) => {
      requests.push(request.url ?? '');
      if (request.url === '/native.md')
        response
          .writeHead(200, { 'content-type': 'text/markdown' })
          .end('# Native report\n\nOriginal Markdown.');
      else {
        if (declaration === 'header')
          response.setHeader(
            'link',
            '</native.md>; rel="alternate"; type="text/markdown"',
          );
        response
          .writeHead(200, { 'content-type': 'text/html' })
          .end(
            `${declaration === 'markup' ? '<link rel="alternate" type="text/markdown" href="/native.md">' : ''}<article><p>Readable HTML report.</p></article>`,
          );
      }
    }).serve(new TcpEndpoint());
    const signal = t.signal;
    const response = await got(upstream.origin, { signal });
    const download = await new WebArticle(
      [new MarkdownExtraction(), new HTMLExtraction()],
      got,
    ).read(response, signal);
    assert.ok(download.fingerprint);
    assert.deepEqual(requests, ['/', '/native.md']);
    const article = await download.extract();
    assert.equal(article?.url, `${upstream.origin}/native.md`);
    assert.equal(article.markdown, '# Native report\n\nOriginal Markdown.');
    assert.equal(article.textContent, 'Readable HTML report.');
    assert.deepEqual(requests, ['/', '/native.md']);
  }),
);

void test.each(['406', 'empty', 'malformed'], (mode) =>
  test(`supplied rejected and unreadable Markdown responses retain the HTML fallback: ${mode}`, async (t) => {
    const requests: string[] = [];
    await using upstream = await new HttpServer((request, response) => {
      if (request.headers.accept?.startsWith('text/markdown')) {
        requests.push('markdown');
        response
          .writeHead(mode === '406' ? 406 : 200, {
            'content-type': 'text/markdown',
          })
          .end(mode === 'malformed' ? '---\ntitle: [broken\n---\nBody' : '');
      } else {
        requests.push('html');
        response
          .writeHead(200, { 'content-type': 'text/html' })
          .end('<article><p>Readable fallback.</p></article>');
      }
    }).serve(new TcpEndpoint());
    const signal = t.signal;
    const response = await got(upstream.origin, {
      signal,
      headers: { accept: 'text/markdown' },
      throwHttpErrors: false,
    });
    const download = await new WebArticle(
      [new MarkdownExtraction(), new HTMLExtraction()],
      got,
    ).read(response, signal);
    assert.equal((await download.extract())?.textContent, 'Readable fallback.');
    assert.deepEqual(requests, ['markdown', 'html']);
  }),
);

void test.each([304, 404, 406, 500], (status) =>
  test(`supplied HTTP failures retain attribution: ${status}`, async (t) => {
    await using upstream = await new HttpServer((request, response) => {
      response
        .writeHead(Number(request.url?.slice(1)), {
          'content-type': 'text/html',
        })
        .end('<article><p>A complete report.</p></article>');
    }).serve(new TcpEndpoint());
    const signal = t.signal;
    const reader = new WebArticle([new HTMLExtraction()], got);
    const response = await got(`${upstream.origin}/${status}`, {
      signal,
      throwHttpErrors: false,
      retry: { limit: 0 },
    });
    await assert.rejects(reader.read(response, signal), (error) => {
      assert.ok(error instanceof ArticleError);
      assert.equal(error.url, response.url);
      assert.ok(error.cause instanceof HTTPError);
      assert.equal(error.cause.response, response);
      return true;
    });
  }),
);

test('cancellation of a supplied response preserves the exact reason', async (t) => {
  await using upstream = await new HttpServer((request, response) => {
    response
      .writeHead(Number(request.url?.slice(1)), { 'content-type': 'text/html' })
      .end('<article><p>A complete report.</p></article>');
  }).serve(new TcpEndpoint());
  const signal = t.signal;
  const reader = new WebArticle([new HTMLExtraction()], got);
  const response = await got(`${upstream.origin}/200`, { signal });
  const controller = new AbortController();
  const download = await reader.read(response, controller.signal);
  const reason = new Error('Stop reading');
  controller.abort(reason);
  await assert.rejects(
    reader.read(response, controller.signal),
    (error) => error === reason,
  );
  await assert.rejects(download.extract(), (error) => error === reason);
});

test('a page that the caller downloads with a client that follows redirects is asked again as a browser asks', async (t) => {
  // linear.app answered a Markdown request with a redirect to its app shell.
  await using upstream = await new HttpServer((request, response) => {
    if (request.url === '/doc' && request.headers.accept?.includes('markdown'))
      return void response
        .writeHead(302, { location: '/shell', vary: 'Accept' })
        .end();
    response.setHeader('content-type', 'text/html; charset=utf-8');
    response.end(
      request.url === '/doc'
        ? '<html><body><article><h1>Probes</h1><p>Each probe reads the soil once an hour.</p></article></body></html>'
        : '<html><body><div id="app"></div></body></html>',
    );
  }).serve(new TcpEndpoint());
  const reader = new WebArticle(
    [new MarkdownExtraction(), new HTMLExtraction()],
    got,
  );
  const { accept, beforeRedirect } = reader.negotiation;

  const response = await got(`${upstream.origin}/doc`, {
    signal: t.signal,
    responseType: 'buffer',
    headers: { accept },
    hooks: { beforeRedirect: [beforeRedirect] },
  });
  const article = await (await reader.read(response, t.signal)).extract();

  assert.match(
    article?.textContent ?? '',
    /Each probe reads the soil once an hour/,
  );
});

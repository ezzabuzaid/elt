import assert from 'node:assert/strict';
import { test } from 'node:test';

import { TcpEndpoint } from '@zukhruf/net';
import { HttpServer } from '@zukhruf/net/http';
import got from 'got';
import type { JSDOM } from 'jsdom';

import {
  type Article,
  ArticleError,
  type ArticlePage,
  Extraction,
  HTMLExtraction,
  WebArticle,
} from './index.ts';

test('an article reader requires at least one extraction', () => {
  assert.throws(
    () => new WebArticle([], got),
    /At least one article extraction/,
  );
});

test('a non-HTML extraction receives response bytes and returns its article unchanged', async (t) => {
  let requests = 0;
  await using upstream = await new HttpServer((_request, response) => {
    requests++;
    response.setHeader('content-type', 'text/markdown; charset=utf-8');
    response.end('# Café report\n\nA **short** post.');
  }).serve(new TcpEndpoint());
  const article: Article = {
    url: `${upstream.origin}/`,
    canonicalUrl: null,
    localizedVersions: [],
    title: 'Café report',
    byline: null,
    excerpt: 'A short post.',
    siteName: null,
    lang: null,
    dir: null,
    publishedTime: null,
    inferredPublished: null,
    content: '<h1>Café report</h1><p>A <strong>short</strong> post.</p>',
    markdown: '# Café report\n\nA **short** post.',
    textContent: 'Café report\n\nA short post.',
    length: 26,
    list: false,
    free: null,
    omitted: [],
  };
  // A test-local extraction verifies the public extension receives untouched bytes.
  class MarkdownExtraction extends Extraction {
    readonly mediaTypes = ['text/markdown'];

    override async extract(page: ArticlePage, signal: AbortSignal) {
      signal.throwIfAborted();
      assert.equal(page.url, `${upstream.origin}/`);
      assert.equal(page.contentType, 'text/markdown; charset=utf-8');
      assert.ok(page.body instanceof Uint8Array);
      assert.equal(
        new TextDecoder().decode(page.body),
        '# Café report\n\nA **short** post.',
      );
      return article;
    }
  }
  const result = await new WebArticle([new MarkdownExtraction()], got).fetch(
    upstream.origin,
    t.signal,
  );
  assert.deepEqual(result, article);
  assert.equal(requests, 1);
});

// HTMLExtraction cannot deliberately reject a valid page or fail at a chosen
// point; test-local subclasses exercise that public extension boundary.
test('extractions run in order on fresh DOMs, download once and stop at the first article', async (t) => {
  let requests = 0;
  const attempts: string[] = [];
  class DecliningExtraction extends HTMLExtraction {
    protected override async select(dom: JSDOM) {
      attempts.push('decline');
      dom.window.document.body.replaceChildren();
      return null;
    }
  }
  class SelectedExtraction extends HTMLExtraction {
    protected override async select(dom: JSDOM, signal: AbortSignal) {
      attempts.push('html');
      return super.select(dom, signal);
    }
  }
  class UnreachedExtraction extends Extraction {
    readonly mediaTypes = ['text/html'];

    override async extract(): Promise<never> {
      throw new Error('Extraction continued after an article was found');
    }
  }
  await using upstream = await new HttpServer((_request, response) => {
    requests++;
    response.setHeader('content-type', 'text/html');
    response.end(
      '<html><head><title>Field report</title></head><body><article><p>The independent study confirms the observations.</p></article></body></html>',
    );
  }).serve(new TcpEndpoint());
  const reader = new WebArticle(
    [
      new DecliningExtraction(),
      new SelectedExtraction(),
      new UnreachedExtraction(),
    ],
    got,
  );
  const article = await reader.fetch(upstream.origin, t.signal);
  assert.ok(article);
  assert.equal(article.title, 'Field report');
  assert.equal(
    article.markdown,
    'The independent study confirms the observations.',
  );
  assert.deepEqual(attempts, ['decline', 'html']);
  assert.equal(requests, 1);
});

test('exhausting the extraction array preserves an empty result without another download', async (t) => {
  let requests = 0;
  await using upstream = await new HttpServer((_request, response) => {
    requests++;
    response.setHeader('content-type', 'text/html');
    response.end('<nav><a href="/">Home</a></nav>');
  }).serve(new TcpEndpoint());
  const reader = new WebArticle(
    [new HTMLExtraction(), new HTMLExtraction()],
    got,
  );
  assert.equal(await reader.fetch(upstream.origin, t.signal), null);
  assert.equal(requests, 1);
});

test('extraction failures and cancellation stop the chain and preserve their cause', async (t) => {
  const failWith = async (cancelled: boolean) => {
    const controller = new AbortController();
    const reason = new Error(
      cancelled ? 'Stop this extraction' : 'Cannot select this article',
    );
    class FailingExtraction extends HTMLExtraction {
      protected override async select(): Promise<null> {
        if (cancelled) {
          controller.abort(reason);
          return null;
        }
        throw reason;
      }
    }
    await using upstream = await new HttpServer((_request, response) => {
      response.setHeader('content-type', 'text/html');
      response.end(
        '<article><p>The next extractor would accept this article.</p></article>',
      );
    }).serve(new TcpEndpoint());
    const reader = new WebArticle(
      [new FailingExtraction(), new HTMLExtraction()],
      got,
    );
    const error = await reader
      .fetch(upstream.origin, AbortSignal.any([controller.signal, t.signal]))
      .then(
        () => 'the chain gave a result',
        (failure: unknown) => failure,
      );
    return { error, reason, url: `${upstream.origin}/` };
  };

  const failed = await failWith(false);
  const cancelled = await failWith(true);

  assert.ok(failed.error instanceof ArticleError);
  assert.equal(failed.error.cause, failed.reason);
  assert.equal(failed.error.url, failed.url);
  assert.equal(cancelled.error, cancelled.reason);
});

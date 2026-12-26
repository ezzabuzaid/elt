import assert from 'node:assert/strict';

import { TcpEndpoint } from '@zukhruf/net';
import { HttpServer } from '@zukhruf/net/http';
import { test } from '@zukhruf/parameterized-test';
import got from 'got';

import { HTMLExtraction, MarkdownExtraction, WebArticle } from './index.ts';

const prose = `<p>We may change these terms when the service changes, and we tell each customer about it by email a month before the change starts.</p>
  <p>The customer can end the contract at any time. The service then keeps the data for a month, and deletes it after that month without a further question.</p>`;

void test.each(
  [
    {
      name: 'the date row and the footer of an article, not its title and nothing of the page around it',
      type: 'text/html',
      body: `<html><head><title>Terms of Service</title></head><body>
        <nav><p>Labs and docs of the company</p></nav>
        <main><p>Read our other policies in the trust center of the company.</p>
          <article><header><p><time datetime="2024-12-01">December 1, 2024</time></p><h1>Terms of Service</h1></header>${prose}
            <footer><p>Subscribe to our letter about the contract.</p></footer></article>
        </main></body></html>`,
      omitted: [
        'December 1, 2024',
        'Subscribe to our letter about the contract.',
      ],
    },
    {
      name: 'nothing of an article that is whole',
      type: 'text/html',
      body: `<html><head><title>Terms of Service</title></head><body><article><h1>Terms of Service</h1>${prose}</article></body></html>`,
      omitted: [],
    },
    {
      name: 'null for a page that does not mark its article, as nothing tells what belongs to it',
      type: 'text/html',
      body: `<html><head><title>Terms of Service</title></head><body><div><h1>Terms of Service</h1>${prose}</div></body></html>`,
      omitted: null,
    },
    {
      name: 'nothing of a Markdown page, which is kept as it is',
      type: 'text/markdown',
      body: '# Terms of Service\n\nWe may change these terms.',
      omitted: [],
    },
  ],
  ({ name, type, body, omitted }) =>
    test(`an article lists the text of its page that it leaves out: ${name}`, async (t) => {
      await using upstream = await new HttpServer((_request, response) => {
        response.setHeader('content-type', `${type}; charset=utf-8`);
        response.end(body);
      }).serve(new TcpEndpoint());

      const article = await new WebArticle(
        [new MarkdownExtraction(), new HTMLExtraction()],
        got,
      ).fetch(upstream.origin, t.signal);

      assert.ok(article);
      assert.deepEqual(article.omitted, omitted);
    }),
);

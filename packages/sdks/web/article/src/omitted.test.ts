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
      name: 'the footer of an article, in paragraphs or not, and nothing of the page around it',
      type: 'text/html',
      body: `<html><head><title>Terms of Service</title></head><body>
        <nav><p>Labs and docs of the company</p></nav>
        <main><p>Read our other policies in the trust center of the company.</p>
          <article><h1>Terms of Service</h1>${prose}
            <footer><div>Correction: the <b>figure</b> was 5, not 6.</div><ul><li>First note<ul><li>Its detail</li></ul></li></ul></footer></article>
        </main></body></html>`,
      omitted: [
        'Correction: the figure was 5, not 6.',
        'First note',
        'Its detail',
      ],
    },
    {
      name: 'nothing of an article that is whole',
      type: 'text/html',
      body: `<html><head><title>Terms of Service</title></head><body><article><h1>Terms of Service</h1>${prose}<ul><li><style>.note{color:red}</style>A note with its own style</li><li><svg><style>.dot{fill:red}</style><circle r="2"></circle></svg>A note with a drawing</li></ul></article></body></html>`,
      omitted: [],
    },
    {
      name: 'the date row of a header beside the text, and not the title there, which the article has as its title',
      type: 'text/html',
      body: `<html><head><title>Terms of Service</title></head><body><main><article class="post"><header class="entry-header"><h1 class="entry-title">Terms of Service</h1><p>December 1, 2024</p></header><div class="entry-content">${prose}${prose.replaceAll('customer', 'reader')}</div></article></main></body></html>`,
      omitted: ['December 1, 2024'],
    },
    {
      name: 'the footer of an XHTML page',
      type: 'application/xhtml+xml',
      body: `<html xmlns="http://www.w3.org/1999/xhtml"><head><title>Terms of Service</title></head><body><article><h1>Terms of Service</h1>${prose}<footer><p>Subscribe to our letter about the contract.</p></footer></article></body></html>`,
      omitted: ['Subscribe to our letter about the contract.'],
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

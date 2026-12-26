import assert from 'node:assert/strict';

import { TcpEndpoint } from '@zukhruf/net';
import { HttpServer } from '@zukhruf/net/http';
import { test } from '@zukhruf/parameterized-test';
import got from 'got';
import { JSDOM } from 'jsdom';
import { marked } from 'marked';

import { HTMLExtraction, WebArticle } from './index.ts';

test('Markdown preserves article structure and excludes the same unsafe content and footer as HTML', async (t) => {
  await using upstream = await new HttpServer((_request, response) => {
    response.setHeader('content-type', 'text/html');
    response.end(`<html><head><title>Field observations</title></head><body><article>
      <h2>Measurements</h2><p>Our field observations compare <strong>three sensors</strong>. Read the <a href="/report">full report</a> for the calibration procedure.</p>
      <ul><li>Check each cable.</li><li>Repeat the reading.</li></ul>
      <blockquote><p>Keep the original measurements.</p></blockquote>
      <table><thead><tr><th>Site</th><th>Count</th></tr></thead><tbody><tr><td>A | B</td><td>3</td></tr></tbody></table>
      <pre><code>const reading = 3;\n\n  record(reading);</code></pre>
      <p><a href="javascript:alert(1)">Unsafe link</a><img src="/sensor.png" alt="Field sensor" onerror="alert(1)"></p>
      <footer><p>Subscribe for equipment offers.</p></footer>
      <script>globalThis.unwanted = true;</script>
    </article></body></html>`);
  }).serve(new TcpEndpoint());
  const article = await new WebArticle([new HTMLExtraction()], got).fetch(
    upstream.origin,
    t.signal,
  );
  assert.ok(article);
  assert.ok('markdown' in article);
  assert.equal(typeof article.markdown, 'string');
  assert.match(article.markdown, /## Measurements/);
  assert.ok(
    article.markdown.includes(`[full report](${upstream.origin}/report)`),
  );
  assert.match(article.markdown, /\*\*three sensors\*\*/);
  assert.match(article.markdown, /\* Check each cable\./);
  assert.match(article.markdown, /> Keep the original measurements\./);
  assert.match(article.markdown, /\| A \\\| B\s*\| 3\s*\|/);
  assert.match(
    article.markdown,
    /const reading = 3;\n *\n {6}record\(reading\);/,
  );
  assert.doesNotMatch(
    article.markdown,
    /equipment offers|javascript:|onerror|globalThis/,
  );
  const rendered = JSDOM.fragment(await marked.parse(article.markdown));
  assert.deepEqual(
    [...rendered.querySelectorAll('tr')].map((row) =>
      [...row.children].map((cell) => cell.textContent),
    ),
    [
      ['Site', 'Count'],
      ['A | B', '3'],
    ],
  );
  assert.equal(
    rendered.querySelector('pre code')?.textContent,
    'const reading = 3;\n\n  record(reading);\n',
  );
});

test('Markdown keeps escaped HTML as literal prose and leaves code unchanged', async (t) => {
  await using upstream = await new HttpServer((_request, response) => {
    response.setHeader('content-type', 'text/html');
    response.end(
      '<article><p>The literal example is &lt;img src=x onerror=alert(1)&gt; and the entity text is &amp;lt;tag&amp;gt;.</p><pre><code>if (x &lt; 2 &amp;&amp; y &gt; 1) {}</code></pre></article>',
    );
  }).serve(new TcpEndpoint());
  const article = await new WebArticle([new HTMLExtraction()], got).fetch(
    upstream.origin,
    t.signal,
  );
  assert.ok(article);
  const rendered = JSDOM.fragment(await marked.parse(article.markdown));
  assert.equal(rendered.querySelector('img, script'), null);
  assert.equal(
    rendered.querySelector('p')?.textContent,
    'The literal example is <img src=x onerror=alert(1)> and the entity text is &lt;tag&gt;.',
  );
  assert.equal(
    rendered.querySelector('pre code')?.textContent,
    'if (x < 2 && y > 1) {}\n',
  );
});

test('Markdown keeps a plain ampersand and a less-than sign as they read, and escapes only what would read as an entity or a tag', async (t) => {
  await using upstream = await new HttpServer((_request, response) => {
    response.setHeader('content-type', 'text/html');
    response.end(
      '<article><h2>Need &amp; Want</h2><p><strong>Salt &amp; pepper</strong> when 2 &lt; 3, typed as &amp;amp; or &lt;b&gt;.</p></article>',
    );
  }).serve(new TcpEndpoint());
  const article = await new WebArticle([new HTMLExtraction()], got).fetch(
    upstream.origin,
    t.signal,
  );

  assert.ok(article);
  assert.equal(
    article.markdown,
    '## Need & Want\n\n**Salt & pepper** when 2 < 3, typed as \\&amp; or \\<b>.',
  );
  assert.equal(
    JSDOM.fragment(await marked.parse(article.markdown)).textContent.trim(),
    'Need & Want\nSalt & pepper when 2 < 3, typed as &amp; or <b>.',
  );
});

void test.each(
  [
    {
      name: 'a short linked post',
      body: '<p>Try this <a href="https://tools.example/viewer">small viewer</a>.</p>',
    },
    {
      name: 'a headerless table',
      body: '<table><tr><td>North</td><td>7</td></tr><tr><td>South</td><td>9</td></tr></table>',
    },
    {
      name: 'a literal code fence',
      body: '<p>The example prints a Markdown code fence.</p><pre><code>```\n  sample();\n```</code></pre>',
    },
  ],
  ({ name, body }) =>
    test(`Markdown keeps short linked posts, headerless tables and literal code fences: ${name}`, async (t) => {
      await using upstream = await new HttpServer((_request, response) => {
        response.setHeader('content-type', 'text/html');
        response.end(`<article>${body}</article>`);
      }).serve(new TcpEndpoint());
      const article = await new WebArticle([new HTMLExtraction()], got).fetch(
        upstream.origin,
        t.signal,
      );
      assert.ok(article);
      if (body.startsWith('<table>')) {
        assert.match(article.markdown, /\| North\s*\| 7\s*\|/);
        assert.match(article.markdown, /\| South\s*\| 9\s*\|/);
      } else if (body.includes('<pre>')) {
        assert.match(article.markdown, / {4}```\n {6}sample\(\);\n {4}```/);
        assert.equal(
          JSDOM.fragment(await marked.parse(article.markdown)).querySelector(
            'pre code',
          )?.textContent,
          '```\n  sample();\n```\n',
        );
      } else
        assert.equal(
          article.markdown,
          'Try this [small viewer](https://tools.example/viewer).',
        );
    }),
);

void test.each(
  [
    {
      name: 'arXiv gives TeX in alttext and in an annotation',
      math: '<math id="S1.p1.m1" class="ltx_Math" alttext="k" display="inline" intent=":literal"><semantics><mi>k</mi><annotation encoding="application/x-tex">k</annotation></semantics></math>',
      written: '$k$',
    },
    {
      name: 'KaTeX gives TeX in an annotation, beside a drawing of the formula',
      math: '<span class="katex"><span class="katex-mathml"><math><semantics><mrow><mo>(</mo><mi>ϵ</mi><mo>)</mo></mrow><annotation encoding="application/x-tex">(\\epsilon)</annotation></semantics></math></span><span class="katex-html" aria-hidden="true"><span class="mopen">(</span><span class="mord mathit">ϵ</span><span class="mclose">)</span></span></span>',
      written: '$(\\epsilon)$',
    },
    {
      name: 'a formula of its own line',
      math: '<math display="block"><semantics><mfrac><mi>D</mi><mi>n</mi></mfrac><annotation encoding="application/x-tex">t=\\frac{D}{n}</annotation></semantics></math>',
      written: '$$t=\\frac{D}{n}$$',
    },
    {
      name: 'Wikipedia gives no TeX',
      math: '<math class="mwe-math-element mwe-math-element-inline" xmlns="http://www.w3.org/1998/Math/MathML"><mi>a</mi><msup><mi>x</mi><mn>2</mn></msup><mo>=</mo><mn>0</mn></math>',
      written: '$a x^{2} = 0$',
    },
    {
      name: 'an attribute for TeX is empty',
      math: '<math alttext=""><mi>q</mi><mo>&nbsp;</mo><mi>r</mi></math>',
      written: '$q r$',
    },
    {
      name: 'a comment of TeX ends with its line',
      math: '<math><semantics><mi>a</mi><annotation encoding="application/x-tex">a % the first term\n+ b</annotation></semantics></math>',
      written: '$a + b$',
    },
    {
      name: 'a comment of TeX after a command, and a letter on the next line',
      math: '<math><semantics><mi>α</mi><annotation encoding="application/x-tex">\\alpha%\nx</annotation></semantics></math>',
      written: String.raw`$\alpha x$`,
    },
    {
      name: 'a percent sign on one line is no comment',
      math: '<math alttext="20% of x"><mi>x</mi></math>',
      written: '$20% of x$',
    },
    {
      name: 'TeX that ends with two spaces of its own',
      math: String.raw`<math alttext="b\ \ "><mi>b</mi></math>`,
      written: '$b$',
    },
    {
      name: 'TeX that ends with a space of its own',
      math: String.raw`<math alttext="a\ "><mi>a</mi></math>`,
      written: '$a$',
    },
    {
      name: 'broken MathML keeps its words, and the page its article',
      math: '<math><msup><mi>base</mi></msup></math>',
      written: 'base',
    },
  ],
  ({ name, math, written }) =>
    test(`a formula is written once, as TeX between dollar signs: ${name}`, async (t) => {
      await using upstream = await new HttpServer((_request, response) => {
        response.setHeader('content-type', 'text/html; charset=utf-8');
        response.end(`<html><head><title>Rankings</title></head><body><article>
          <h1>Rankings</h1>
          <p>A search engine gives a ranking that is abstracted as a list of ${math} and that a judge reads from the top to the bottom.</p>
          <p>Each judgment covers one document, and the judges never see the ranking of the engine before they answer.</p>
        </article></body></html>`);
      }).serve(new TcpEndpoint());

      const article = await new WebArticle([new HTMLExtraction()], got).fetch(
        upstream.origin,
        t.signal,
      );

      const sentence = `abstracted as a list of ${written} and that a judge`;
      assert.ok(article);
      assert.ok(article.markdown.includes(sentence), article.markdown);
      assert.ok(article.textContent.includes(sentence), article.textContent);
    }),
);

test('a formula in a table cell or in a link is TeX too, and a bar in it does not end the cell', async (t) => {
  await using upstream = await new HttpServer((_request, response) => {
    response.setHeader('content-type', 'text/html; charset=utf-8');
    response.end(`<html><head><title>Sizes</title></head><body><article>
      <h1>Sizes</h1>
      <p>The table gives the measured size of each set, as <a href="/proof">the proof for <math alttext="k_1"><msub><mi>k</mi><mn>1</mn></msub></math></a> needs it in its second step.</p>
      <table><thead><tr><th>Set</th><th>Size</th></tr></thead><tbody>
        <tr><td><math alttext="|A\\cap B|"><mi>A</mi><mo>∩</mo><mi>B</mi></math></td><td>3</td></tr>
        <tr><td><math alttext="\\|v\\|"><mi>v</mi></math></td><td>5</td></tr>
        <tr><td><math alttext="\\begin{array}{c|c}a&amp;b\\\\|c&amp;d\\end{array}"><mi>a</mi></math></td><td>7</td></tr>
      </tbody></table>
    </article></body></html>`);
  }).serve(new TcpEndpoint());

  const article = await new WebArticle([new HTMLExtraction()], got).fetch(
    upstream.origin,
    t.signal,
  );

  assert.ok(article);
  const rendered = JSDOM.fragment(await marked.parse(article.markdown));
  assert.equal(rendered.querySelector('a')?.textContent, 'the proof for $k_1$');
  assert.deepEqual(
    [...rendered.querySelectorAll('tr')].map((row) =>
      [...row.children].map((cell) => cell.textContent),
    ),
    [
      ['Set', 'Size'],
      [String.raw`$|A\cap B|$`, '3'],
      [String.raw`$\Vert v\Vert$`, '5'],
      // marked reads no formulas: it takes a row break for an escaped backslash.
      [String.raw`$\begin{array}{c|c}a&b\|c&d\end{array}$`, '7'],
    ],
  );
  assert.ok(
    article.markdown.includes(
      String.raw`| $\begin{array}{c\|c}a&b\\\|c&d\end{array}$ `,
    ),
    article.markdown,
  );
});

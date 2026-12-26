import assert from 'node:assert/strict';

import { TcpEndpoint } from '@zukhruf/net';
import { HttpServer } from '@zukhruf/net/http';
import { test } from '@zukhruf/parameterized-test';
import got from 'got';

import { HTMLExtraction, WebArticle } from './index.ts';

test('editorial asides retain explanations and contributor lists inside an article', async (t) => {
  // Local markup reproduces the captured editorial sidebars without relying on a publisher.

  await using upstream = await new HttpServer((_request, response) => {
    response.setHeader('content-type', 'text/html; charset=utf-8');
    response.end(`<html><head><title>Designing a field experiment</title></head><body>
      <main><article><h1>Designing a field experiment</h1>
        <p>Our garden experiment compares soil moisture across three beds. We record the weather, inspect the sensors, and repeat each measurement before drawing conclusions. This article describes the procedure and the people who checked the results.</p>
        <aside class="sidebar"><h2>A calibration exercise</h2>
          <p>Before taking measurements, place each sensor in the same sample. Differences between readings reveal calibration errors that would otherwise look like changes in the soil.</p>
          <ol><li>Record a reference reading before moving the sensor.</li><li>Repeat the measurement after cleaning the contacts.</li></ol>
        </aside>
        <p>The sensors stayed outside for six weeks. Every morning we compared their readings with handwritten observations and recorded damaged cables or unusual weather. These notes allowed the reviewers to separate equipment faults from real changes in the garden.</p>
        <aside class="post-aside--large"><h2>Meet the reviewers</h2><ul>
          <li>Lina Haddad, a field engineer who checked the calibration records.</li>
          <li>Omar Mansour, a researcher who repeated the cold weather trials.</li>
          <li>Nadia Saleh, a statistician who independently reviewed the measurements.</li>
        </ul></aside>
        <p>A second team followed the published procedure with different equipment. They reproduced the main findings and identified which observations needed a longer study. The final report includes both the successful measurements and the limitations discovered during this review.</p>
      </article></main>
      <aside><p>Subscribe to our weekly garden newsletter for exclusive offers.</p></aside>
    </body></html>`);
  }).serve(new TcpEndpoint());

  const article = await new WebArticle([new HTMLExtraction()], got).fetch(
    upstream.origin,
    t.signal,
  );
  assert.ok(article);
  assert.match(
    article.textContent,
    /Before taking measurements, place each sensor in the same sample/,
  );
  assert.match(
    article.textContent,
    /Record a reference reading before moving the sensor/,
  );
  assert.match(article.textContent, /Lina Haddad, a field engineer/);
  assert.match(article.textContent, /Omar Mansour, a researcher/);
  assert.match(article.textContent, /Nadia Saleh, a statistician/);
  assert.doesNotMatch(article.textContent, /exclusive offers/);
});

test('an article keeps the posts embedded in it, with their links', async (t) => {
  // highagency.com's markup, trimmed: X's own embed code under a heading of the article.
  await using upstream = await new HttpServer((_request, response) => {
    response.setHeader('content-type', 'text/html; charset=utf-8');
    response.end(`<html><head><title>High Agency in 30 Minutes</title></head><body><article>
      <h1>High Agency in 30 Minutes</h1>
      <p>High agency is one of those ideas that you know when you see it. Before the definition, this essay shows it in a question, in a photograph and in the lives of the people who had the most of it.</p>
      <p>The two brothers ran a bicycle shop far away from any wind. They wrote to the weather bureau, picked the place with the strongest steady wind in the country, and moved their experiments to that beach for every season until the machine flew.</p>
      <h3><strong>4. The Most High Agency Person You've Never Heard Of</strong></h3>
      <div class="w-embed w-script"><div style="display: flex; justify-content: center; width: 100%;"><blockquote class="twitter-tweet"><p lang="en" dir="ltr">Who is the most high-agency person you&#39;ve never heard of?<br><br>Rudolf Vrba.<br><br>Meet the man who saved 200,000 lives from the Nazis: <a href="https://t.co/jciFu8s7OE">pic.twitter.com/jciFu8s7OE</a></p>&mdash; George Mack (@george__mack) <a href="https://twitter.com/george__mack/status/1661426260327759902?ref_src=twsrc%5Etfw">May 24, 2023</a></blockquote><script async src="https://platform.twitter.com/widgets.js" charset="utf-8"></script></div></div>
    </article></body></html>`);
  }).serve(new TcpEndpoint());

  const article = await new WebArticle([new HTMLExtraction()], got).fetch(
    upstream.origin,
    t.signal,
  );
  assert.ok(article);
  assert.match(article.textContent, /Rudolf Vrba/);
  assert.ok(
    article.content.includes(
      'href="https://twitter.com/george__mack/status/1661426260327759902',
    ),
  );
});

test('a legal page keeps the short sections that name its terms and its contact address', async (t) => {
  // limerence.sh's markup, trimmed.
  await using upstream = await new HttpServer((_request, response) => {
    response.setHeader('content-type', 'text/html; charset=utf-8');
    response.end(`<html><head><title>Terms of Service</title></head><body><main>
      <h1>Terms of Service</h1>
      <section><h2>Acceptance of Terms</h2><p>By accessing or using the service, you agree to be bound by these Terms of Service. If you do not agree to these terms, do not use our services.</p></section>
      <section><h2>Use of Service</h2><p>The self-hosted version runs on your own infrastructure. You are responsible for its operation, its security and the backups of its data. You must follow the law that applies to you when you run it.</p>
        <p>The hosted version runs on our infrastructure. We keep it available and secure with reasonable effort, but we cannot promise that it runs without interruption, and planned maintenance is announced a week before it starts.</p></section>
      <section><h2>Changes to Terms</h2><p>We may update these terms from time to time.</p></section>
      <section><h2>Contact</h2><p>For questions about these terms, contact us at <a href="mailto:legal@example.com">legal@example.com</a></p></section>
    </main></body></html>`);
  }).serve(new TcpEndpoint());

  const article = await new WebArticle([new HTMLExtraction()], got).fetch(
    upstream.origin,
    t.signal,
  );
  assert.ok(article);
  assert.match(article.textContent, /you agree to be bound by these Terms/);
  assert.match(article.textContent, /We may update these terms/);
  assert.match(article.textContent, /contact us at legal@example\.com/);
});

test('unmarked pages still exclude class-based navigation and advertising', async (t) => {
  await using upstream = await new HttpServer((_request, response) => {
    response.setHeader('content-type', 'text/html; charset=utf-8');
    response.end(`<html><head><title>Checking the field readings</title></head><body><div id="Box">
      <div id="Banner"><a href="/">Garden Journal home page</a></div>
      <div id="Sidebar"><ul><li><a href="/archive">Browse the archive</a></li><li><a href="/contact">Contact our publisher</a></li></ul>
        <div class="ad"><p>Buy premium equipment from our advertising partner.</p></div>
      </div>
      <div id="Main"><h1>Checking the field readings</h1><div>
        <p>The field team recorded readings from three garden beds throughout the winter. Each morning, they compared the instruments with a reference sensor and wrote down the weather conditions. This procedure helped them distinguish faulty equipment from actual changes in the soil.</p>
        <p>One sensor stopped reporting after a night of heavy rain. Inspection revealed a damaged connector, which the team replaced before repeating the calibration. The repaired sensor matched the reference instrument during the remaining weeks of the trial.</p>
        <p>The final report includes the original readings and the maintenance notes. A second team repeated the experiment with different instruments, confirmed the findings, and recorded the remaining uncertainty for future studies.</p>
      </div></div>
      <div id="Footer"><p>Copyright 2026 Garden Journal. All rights reserved.</p></div>
    </div></body></html>`);
  }).serve(new TcpEndpoint());

  const article = await new WebArticle([new HTMLExtraction()], got).fetch(
    upstream.origin,
    t.signal,
  );
  assert.ok(article);
  assert.match(article.textContent, /The field team recorded readings/);
  assert.doesNotMatch(
    article.textContent,
    /Garden Journal home page|Browse the archive|Contact our publisher|advertising partner|All rights reserved/,
  );
});

test('footer cleanup preserves author metadata without emitting promotional footer prose', async (t) => {
  await using upstream = await new HttpServer((_request, response) => {
    response.setHeader('content-type', 'text/html; charset=utf-8');
    response.end(`<html><head><title>Garden measurements</title></head><body><article>
      <h1>Garden measurements</h1>
      <p>We compared soil measurements across three garden beds and checked each sensor against a reference instrument before drawing conclusions.</p>
      <p>The repeated trials revealed a faulty connector. After its replacement, the readings matched throughout the remaining field study.</p>
      <footer><span rel="author">Lina Haddad</span><p>Subscribe for equipment offers.</p></footer>
    </article></body></html>`);
  }).serve(new TcpEndpoint());

  const article = await new WebArticle([new HTMLExtraction()], got).fetch(
    upstream.origin,
    t.signal,
  );
  assert.ok(article);
  assert.equal(article.byline, 'Lina Haddad');
  assert.match(article.textContent, /We compared soil measurements/);
  assert.doesNotMatch(article.textContent, /Subscribe for equipment offers/);
});

void test.each(
  [
    ['article', 'article'],
    ['main', 'main'],
    ['div role="article"', 'div'],
    ['div role="main"', 'div'],
  ] as const,
  ([container, tag]) =>
    test(`an incidental entry widget does not replace semantic article content: ${container}`, async (t) => {
      await using upstream = await new HttpServer((_request, response) => {
        response.setHeader('content-type', 'text/html; charset=utf-8');
        response.end(`<html><head><title>Checking the garden measurements</title></head><body>
      <div class="entry"><p>A promotional entry about unrelated equipment offers.</p></div>
      <${container}><h1>Checking the garden measurements</h1>
        <p>Our team compared the sensor readings with a reference instrument every morning. We recorded the weather and checked each cable before making changes to the equipment.</p>
        <p>The repeated measurements revealed that one sensor needed calibration. After replacing its damaged connector, the readings matched the reference throughout the remaining field trial.</p>
      </${tag}>
    </body></html>`);
      }).serve(new TcpEndpoint());

      const article = await new WebArticle([new HTMLExtraction()], got).fetch(
        upstream.origin,
        t.signal,
      );
      assert.ok(article);
      assert.match(
        article.textContent,
        /Our team compared the sensor readings/,
      );
      assert.match(article.textContent, /one sensor needed calibration/);
      assert.doesNotMatch(article.textContent, /unrelated equipment offers/);
    }),
);

void test.each(
  [
    { open: '<div class="entry">', close: '</div>' },
    { open: '<div class="post"><div class="entry">', close: '</div></div>' },
  ],
  ({ open, close }) =>
    test(`a short linked post retains the outbound resource in its title row: ${open}`, async (t) => {
      // A classic WordPress theme puts the post's .entry inside its .post: still one post.
      await using upstream = await new HttpServer((_request, response) => {
        response.setHeader('content-type', 'text/html; charset=utf-8');
        response.end(`<html><head><title>Tool: Soil Viewer</title></head><body>
      ${open}<div>
        <div><a href="/category/tools">Tool</a> <span><a href="https://tools.example.org/soil-viewer">Soil Viewer</a></span></div>
        <div><p>I built this tool to compare readings from the garden sensors.</p>
          <blockquote><p>Plot the measurements on a map and highlight sudden changes.</p></blockquote>
          <p>The viewer makes it easier to find disconnected cables before the next field visit.</p>
          <p>Each sensor appears beside its most recent reading. Select a point to see the measurements from the previous week, compare nearby sensors, and inspect the notes recorded during maintenance. The chart keeps missing observations visible instead of connecting them with a line, so a failed sensor cannot look like a successful measurement.</p>
        </div>
      </div>${close}
    </body></html>`);
      }).serve(new TcpEndpoint());

      const article = await new WebArticle([new HTMLExtraction()], got).fetch(
        upstream.origin,
        t.signal,
      );
      assert.ok(article, open);
      assert.ok(
        article.content.includes(
          'href="https://tools.example.org/soil-viewer"',
        ),
        open,
      );
      assert.match(
        article.textContent,
        /Soil Viewer \[https:\/\/tools.example.org\/soil-viewer\]/,
        open,
      );
      assert.match(article.textContent, /Plot the measurements on a map/, open);
    }),
);

test('a short link post keeps its prose when a hidden link card and a members-only notice hold more words', async (t) => {
  // kottke.org's markup, trimmed: one sentence of prose, a link card that is
  // hidden from assistive technology, and a modal for non-members.
  await using upstream = await new HttpServer((_request, response) => {
    response.setHeader('content-type', 'text/html; charset=utf-8');
    response.end(`<html><head><title>Lego is considering making this fan-created Daft Punk set into an official set.</title></head><body>
      <div class="big-hug"><div class="grid-container">
        <div class="grid-item"><nav><a href="/">Home</a> <a href="/archive">Archive</a></nav></div>
        <div class="grid-item"><div class="post">
          <div class="post-meta">posted <time datetime="2025-11-06T16:20:36Z">Nov 6 @ 11:20 AM</time> by <a href="http://www.kottke.org">Jason Kottke</a></div>
          <p>Lego is considering making <a href="https://ideas.lego.com/product-ideas/4248139c">this fan-created Daft Punk set</a> into an official set. YES PLEASE.</p>
          <div class="url-card">
            <a href="https://ideas.lego.com/product-ideas/4248139c" aria-hidden="true"><div class="url-card-image"><img src="/images/unfurls/thumb-47799.jpg" alt=""></div></a>
            <a href="https://ideas.lego.com/product-ideas/4248139c" aria-hidden="true"><div class="url-card-content"><div class="url-card-title">Daft Punk Concert<span class="url-card-url"> · ideas.lego.com</span></div>
              <div class="url-card-description">4 years ago, this set won the Grand Prize in the global LEGO competition Music To Our Ears!, though it wasn’t selected to become an official set. But now we’re feeling inspired to Get Lucky and try One More Time after seeing the Daft Punk making their LEGO debut in the upcoming film Piece By Piece, robot-rocking their amazing helmets alongside Pharrell Williams.</div></div></a>
          </div>
        </div></div>
      </div></div>
      <div class="modal"><div class="modal-content"><p>In order to comment or fave, you need to be a kottke.org member. <a href="/members">Check out your membership options</a>.</p>
        <p class="smaller">Note: If you are a member and tried to log in, it didn't work, and now you're stuck in a neverending login loop of death, try disabling any ad blockers or extensions. Or try logging out and then back in. If that doesn't work, email me and we'll sort it out together.</p></div></div>
    </body></html>`);
  }).serve(new TcpEndpoint());

  const article = await new WebArticle([new HTMLExtraction()], got).fetch(
    upstream.origin,
    t.signal,
  );

  assert.ok(article);
  assert.match(
    article.textContent,
    /Lego is considering making this fan-created Daft Punk set/,
  );
  assert.doesNotMatch(article.textContent, /neverending login loop/);
});

test('a page of several posts is not taken for its first post', async (t) => {
  await using upstream = await new HttpServer((_request, response) => {
    response.setHeader('content-type', 'text/html; charset=utf-8');
    response.end(`<html><head><title>Field notes</title></head><body>
      <div class="h-entry"><h2><a href="/notes/first">First visit</a></h2><p>We measured the soil in every plot of the garden and found the moisture lower than in the spring.</p></div>
      <div class="h-entry"><h2><a href="/notes/second">Second visit</a></h2><p>The north beds dried faster than the south beds, so we moved the second probe to the shade.</p></div>
    </body></html>`);
  }).serve(new TcpEndpoint());

  const article = await new WebArticle([new HTMLExtraction()], got).fetch(
    upstream.origin,
    t.signal,
  );

  assert.ok(article);
  assert.match(article.textContent, /moisture lower than in the spring/);
  assert.match(article.textContent, /moved the second probe to the shade/);
});

void test.each(
  [
    {
      name: 'the columns beside it',
      layout: 'column',
      before: '',
      after:
        '<div class="sidebar column"><p>Subscribe to our weekly garden letter.</p></div><div class="archive column"><p><a href="/2025">Older reports</a></p></div>',
    },
    {
      name: 'the header, the menu and the footer around it',
      layout: 'container',
      before:
        '<div class="header container"><p>Garden Journal</p></div><div class="menu container"><a href="/">Home</a></div>',
      after:
        '<div class="footer container"><p>Subscribe to our weekly garden letter.</p></div>',
    },
  ],
  ({ name, layout, before, after }) =>
    test(`a post keeps its aside and its short sections when it shares a layout class with ${name}`, async (t) => {
      await using upstream = await new HttpServer((_request, response) => {
        response.setHeader('content-type', 'text/html; charset=utf-8');
        response.end(`<html><head><title>Dry beds</title></head><body><div id="page">${before}
          <div class="post ${layout}"><h1>Dry beds</h1>
            <p>The north beds dried faster than the south beds in the first week, so we moved the second probe into the shade of the wall and read it again every morning. The south beds kept their water for two days longer, because the wall gives them shade from noon until the evening.</p>
            <aside><p>Correction: the first report gave the readings of the wrong probe.</p></aside>
            <h2>Contact</h2><p>For questions about these terms, contact us at the garden office.</p></div>
          ${after}</div></body></html>`);
      }).serve(new TcpEndpoint());

      const article = await new WebArticle([new HTMLExtraction()], got).fetch(
        upstream.origin,
        t.signal,
      );
      assert.ok(article);
      assert.match(article.textContent, /gave the readings of the wrong probe/);
      assert.match(article.textContent, /contact us at the garden office/);
      assert.doesNotMatch(article.textContent, /weekly garden letter/);
    }),
);

test('an article keeps its date row and its closing reading list', async (t) => {
  await using upstream = await new HttpServer((_request, response) => {
    response.setHeader('content-type', 'text/html; charset=utf-8');
    response.end(`<html><head><title>Terms of Service</title></head><body><main>
      <p>Last updated: December 2024</p>
      <h1>Terms of Service</h1>
      <p>We may change these terms when the service changes, and we tell each customer about it by email a month before the change starts.</p>
      <p>The customer can end the contract at any time. The service then keeps the data for a month, and deletes it after that month without a further question.</p>
      <h2>Further Reading</h2>
      <p>The essay on <a href="/design">the role of design</a> tells in more detail why the contract is so short.</p>
    </main></body></html>`);
  }).serve(new TcpEndpoint());

  const article = await new WebArticle([new HTMLExtraction()], got).fetch(
    upstream.origin,
    t.signal,
  );
  assert.ok(article);
  assert.match(article.textContent, /Last updated: December 2024/);
  assert.match(article.textContent, /why the contract is so short/);
});

test('a page of several posts is not taken for the only one of them that carries a post class', async (t) => {
  // simonwillison.net's home page, trimmed: one entry among links, quotes and notes.
  await using upstream = await new HttpServer((_request, response) => {
    response.setHeader('content-type', 'text/html; charset=utf-8');
    response.end(`<html><head><title>Field weblog</title></head><body><div id="primary">
      <h2 class="overband">Recent</h2>
      <div class="quote segment"><blockquote><p>The best probe is the one that somebody still reads in the middle of the winter.</p></blockquote><p>— Lina Haddad, at the yearly meeting of the garden trust</p></div>
      <div class="note segment"><p>The north beds dried faster than the south beds, so we moved the second probe into the shade of the wall.</p></div>
      <div class="entry segment"><h3><a href="/2026/first">First visit</a></h3><p>We measured the soil in every plot of the garden and found the moisture lower than in the spring.</p></div>
      <div class="blogmark segment"><p><strong><a href="https://sensors.example.org/">A sensor that logs without power</a></strong> It stores a month of readings in a chip that needs no battery, which makes it useful for the far plots.</p></div>
    </div></body></html>`);
  }).serve(new TcpEndpoint());

  const article = await new WebArticle([new HTMLExtraction()], got).fetch(
    upstream.origin,
    t.signal,
  );
  assert.ok(article);
  assert.match(article.textContent, /moisture lower than in the spring/);
  assert.match(article.textContent, /moved the second probe into the shade/);
  assert.match(article.textContent, /stores a month of readings/);
});

void test.each(['entry', 'h-entry', 'hentry'], (postClass) =>
  test(`a short post excludes surrounding sponsorship, recommendations and site footer: ${postClass}`, async (t) => {
    await using upstream = await new HttpServer((_request, response) => {
      response.setHeader('content-type', 'text/html; charset=utf-8');
      response.end(`<html><head><title>A useful field recording</title></head><body>
      <div><strong>Supported by:</strong> Garden Instruments makes reliable sensors.
        <a href="/offer" rel="sponsored noopener">Request a demonstration</a></div>
      <div class="${postClass}"><p>This <a href="/recording">field recording</a> captures an unusual bird call. The original measurements are available in the linked research notebook.</p>
        <footer><p>Subscribe to our weekly newsletter for exclusive equipment offers.</p></footer>
      </div>
      <div><h2>Recent articles</h2><ul>
        <li><a href="/previous">Our previous report on growing vegetables</a> - October 20</li>
        <li><a href="/older">An introduction to maintaining soil sensors</a> - October 12</li>
      </ul></div>
      <footer><p>Subscribe to our weekly newsletter for exclusive equipment offers.</p></footer>
    </body></html>`);
    }).serve(new TcpEndpoint());

    const article = await new WebArticle([new HTMLExtraction()], got).fetch(
      upstream.origin,
      t.signal,
    );
    assert.ok(article);
    assert.match(article.textContent, /captures an unusual bird call/);
    assert.ok(article.content.includes(`href="${upstream.origin}/recording"`));
    assert.doesNotMatch(
      article.textContent,
      /Supported by|Garden Instruments|Request a demonstration|Recent articles|previous report|maintaining soil|exclusive equipment offers/,
    );
  }),
);

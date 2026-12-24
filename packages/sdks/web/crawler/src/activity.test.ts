import assert from 'node:assert/strict';
import type { ServerResponse } from 'node:http';
import { setImmediate } from 'node:timers/promises';

import { TcpEndpoint } from '@zukhruf/net';
import { HttpServer } from '@zukhruf/net/http';
import { test } from '@zukhruf/parameterized-test';
import { TestClock } from '@zukhruf/testing/clock';
import got from 'got';

import {
  AdaptiveRevisit,
  type Crawl,
  LinkReader,
  ListingReader,
  Origins,
} from './index.ts';

const start = Date.UTC(2026, 0, 1);

const noRetries = got.extend({ retry: { limit: 0 } });

// The TestClock, with what it does seen from outside: the requests that the
// website has in flight at each move, and the targets that it holds. A step
// of until() moves only to fire a timer.
class WatchedClock extends TestClock {
  readonly moves: number[] = [];
  targets = 0;
  readonly #website: Website;

  constructor(test: ConstructorParameters<typeof TestClock>[0], site: Website) {
    super(test, start);
    this.#website = site;
  }

  override setTimeout(callback: () => void, ms: number) {
    return super.setTimeout(() => {
      this.moves.push(this.#website.inFlight);
      callback();
    }, ms);
  }

  override async attach(target: Parameters<TestClock['attach']>[0]) {
    const attached = await super.attach(target);
    this.targets++;
    return {
      [Symbol.asyncDispose]: async () => {
        await attached[Symbol.asyncDispose]();
        this.targets--;
      },
    };
  }
}

// A home page that links /a and /b. It answers each request many turns of the
// event loop later, so a clock that did not wait for the crawl would move, or
// give up, before the answer.
class Website {
  inFlight = 0;
  readonly #answers: Record<string, (response: ServerResponse) => void>;

  // The answers of a test, by path, before those of the website.
  constructor(answers: Record<string, (response: ServerResponse) => void>) {
    this.#answers = answers;
  }

  serve() {
    return new HttpServer(async (request, response) => {
      this.inFlight++;
      response.once('close', () => {
        this.inFlight--;
      });
      for (let turn = 0; turn < 50; turn++) await setImmediate();
      const answer = this.#answers[request.url ?? ''];
      if (answer !== undefined) answer(response);
      else if (request.url === '/')
        html(response, '<a href="/a">A</a><a href="/b">B</a>');
      else if (request.url === '/a' || request.url === '/b')
        html(response, '<p>A page.</p>');
      else response.writeHead(404).end();
    }).serve(new TcpEndpoint());
  }
}

function html(response: ServerResponse, body: string) {
  response.writeHead(200, { 'content-type': 'text/html' }).end(body);
}

function crawler(origins: Origins) {
  return origins.crawler(
    noRetries,
    [new ListingReader(), new LinkReader({ maxDepth: 1, maxPages: 10 })],
    new AdaptiveRevisit(),
  );
}

// The paths of the pages that a crawl hands back; a failure fails the test.
async function handed(crawl: Crawl) {
  const paths: string[] = [];
  for await (const entry of crawl) {
    if ('error' in entry) throw entry.error;
    if ('response' in entry) paths.push(new URL(entry.url).pathname);
  }
  return paths.toSorted();
}

test('a crawl of several pages on one origin ends under a clock that its test steps, with the delay of each request on the time of the clock', async (t) => {
  const website = new Website({});
  await using site = await website.serve();
  await using clock = new WatchedClock(t, website);
  const crawl = crawler(new Origins(noRetries, null, clock)).crawl(
    [`${site.origin}/`],
    null,
    { signal: t.signal },
  );

  const pages = await clock.until(handed(crawl));

  assert.deepEqual(pages, ['/a', '/b']);
  // robots.txt, /, /sitemap.xml, /a and /b, one second apart.
  assert.equal(clock.performance.now(), 4000);
});

test('no request of a read is in flight when the clock moves, also while another crawl of the read waits for the delay of its origin', async (t) => {
  const website = new Website({});
  await using one = await website.serve();
  await using other = await website.serve();
  await using clock = new WatchedClock(t, website);
  const origins = new Origins(noRetries, null, clock);
  const crawl = (origin: string) =>
    handed(crawler(origins).crawl([`${origin}/`], null, { signal: t.signal }));

  await clock.until(Promise.all([crawl(one.origin), crawl(other.origin)]));

  assert.ok(clock.moves.length > 0);
  assert.deepEqual(
    clock.moves,
    clock.moves.map(() => 0),
  );
});

test('a redirect of robots.txt that waits for the delay of its origin does not hold the clock', async (t) => {
  const website = new Website({
    '/robots.txt': (response) => {
      response.writeHead(302, { location: '/rules.txt' }).end();
    },
  });
  await using site = await website.serve();
  await using clock = new WatchedClock(t, website);
  const crawl = crawler(new Origins(noRetries, null, clock)).crawl(
    [`${site.origin}/a`],
    null,
    { signal: t.signal },
  );

  await clock.until(handed(crawl));

  assert.ok(clock.moves.length > 0);
  assert.deepEqual(
    clock.moves,
    clock.moves.map(() => 0),
  );
});

// A reader whose work goes on for many turns of the event loop, as one that
// parses a large document.
class SlowReader extends ListingReader {
  override async read(...visit: Parameters<ListingReader['read']>) {
    for (let turn = 0; turn < 50; turn++) await setImmediate();
    return super.read(...visit);
  }
}

test('the clock waits for a reader that reads a response', async (t) => {
  const website = new Website({});
  await using site = await website.serve();
  await using clock = new WatchedClock(t, website);
  const crawl = new Origins(noRetries, null, clock)
    .crawler(
      noRetries,
      [new SlowReader(), new LinkReader({ maxDepth: 1, maxPages: 10 })],
      new AdaptiveRevisit(),
    )
    .crawl([`${site.origin}/`], null, { signal: t.signal });

  assert.deepEqual(await clock.until(handed(crawl)), ['/a', '/b']);
});

void test.each(
  [
    {
      title: 'ended',
      read: async (crawl: Crawl) => {
        for await (const _ of crawl);
      },
    },
    {
      title: 'was left early by its consumer',
      read: async (crawl: Crawl) => {
        for await (const _ of crawl) break;
      },
    },
  ],
  ({ title, read }) =>
    test(`the clock holds no target after a crawl ${title}`, async (t) => {
      const website = new Website({});
      await using site = await website.serve();
      await using clock = new WatchedClock(t, website);
      const crawl = crawler(new Origins(noRetries, null, clock)).crawl(
        [`${site.origin}/`],
        null,
        { signal: t.signal },
      );

      await clock.until(read(crawl));

      assert.equal(clock.targets, 0);
    }),
);

test('the clock holds no target after a crawl was aborted during a request', async (t) => {
  const abort = new AbortController();
  const reason = new Error('The host stops');
  const website = new Website({ '/a': () => abort.abort(reason) });
  await using site = await website.serve();
  await using clock = new WatchedClock(t, website);
  const crawl = crawler(new Origins(noRetries, null, clock)).crawl(
    [`${site.origin}/`],
    null,
    { signal: AbortSignal.any([t.signal, abort.signal]) },
  );

  await assert.rejects(clock.until(handed(crawl)), reason);

  assert.equal(clock.targets, 0);
});

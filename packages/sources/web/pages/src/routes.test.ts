import assert from 'node:assert/strict';
import type { IncomingMessage, ServerResponse } from 'node:http';
import type { SocketAddress } from 'node:net';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { test } from 'node:test';

import { Latch, SemaphoreSlim } from '@zukhruf/async';
import {
  CheckpointStore,
  ConsumerGroup,
  type Format,
  type Json,
  type PartitionContext,
} from '@zukhruf/checkpoint';
import { SqliteDatabase } from '@zukhruf/database/sqlite';
import { TemporaryFiles } from '@zukhruf/fs';
import { TcpEndpoint } from '@zukhruf/net';
import { HttpServer, type HttpServing } from '@zukhruf/net/http';
import { open } from '@zukhruf/sqlite-open';
import { waitFor } from '@zukhruf/testing/async';
import { Sqlite } from '@zukhruf/testing/sqlite';
import type { Response } from 'got';
import { z } from 'zod';

import {
  Connection,
  Copy,
  CopyConfiguration,
  Pipeline,
  type PipelineClock,
  PipelineError,
  type ReadMessage,
  type ResumedPartition,
  StreamStatus,
  lossless,
} from '@eltjs/elt';
import { SQLiteDestination, SQLiteSyncHistory, View } from '@eltjs/elt-sqlite';
import {
  AdaptiveRevisit,
  AlwaysRevisit,
  CompositeRevisit,
  CrawlError,
  FixedRevisit,
  LinkReader,
  ListingReader,
  PaginationReader,
  type RevisitPolicy,
  day,
} from '@eltjs/sdk-web-crawler';
import { InstantClock } from '@eltjs/sdk-web-crawler/testing';

import { RecordExtractor } from './record-extractor.ts';
import { withWarehouse } from './testing/warehouse.ts';
import { WebSource } from './web-source.ts';
import { WebStream } from './web-stream.ts';

// The checkpoints of the reads that a test runs as the engine does: a
// consumer group over a memory store, which claims every partition of a
// read, commits each STATE of a partition with its map states, and keeps the
// state that each partition last committed, by stream.
class Checkpoints {
  readonly #group: ConsumerGroup<'sqlite'>;
  readonly #claims = new Map<string, PartitionContext<Json, 'sqlite'>>();
  // By stream, then by partition.
  readonly committed = new Map<string, Map<string, Json>>();

  constructor(
    store = new CheckpointStore(new SqliteDatabase(open(':memory:'))),
  ) {
    this.#group = new ConsumerGroup('test', store);
  }

  // What a read of catalog resumes, after it claims each partition.
  async resumed(
    source: WebSource,
    catalog: readonly CopyConfiguration[],
  ): Promise<ReadonlyMap<string, readonly ResumedPartition[]>> {
    this.#claims.clear();
    const resumed = new Map<string, ResumedPartition[]>();
    for (const configuration of catalog) {
      const stream = configuration.stream.name;
      const partitions: ResumedPartition[] = [];
      for (const { scope, partition } of source.partitionsOf(configuration)) {
        const context = await this.#group.claim(
          { stream, partition: scope },
          position,
        );
        this.#claims.set(`${stream}\0${scope}`, context);
        partitions.push({
          scope,
          partition,
          state: context.checkpoint?.position ?? null,
          states: context,
        });
      }
      resumed.set(stream, partitions);
    }
    return resumed;
  }

  async save({
    stream,
    scope,
    state,
  }: Extract<ReadMessage, { readonly type: 'STATE' }>) {
    const context = this.#claims.get(`${stream}\0${scope}`);
    assert.ok(context, `${stream} ${scope} was not claimed`);
    assert.ok(lossless(state), 'A state is JSON');
    await context.commit(state);
    const partitions = this.committed.get(stream) ?? new Map<string, Json>();
    partitions.set(scope, state);
    this.committed.set(stream, partitions);
  }

  // The keys of the map state name of each partition of stream, as its last
  // commit left them; a new claim reads them, as the next run does.
  async keys(stream: string, name: string) {
    const keys: string[] = [];
    for await (const { partition } of this.#group.list({ stream })) {
      const context = await this.#group.claim({ stream, partition }, position);
      keys.push(
        ...(await Array.fromAsync(
          context.state(name, position).entries(),
          ([key]) => key,
        )),
      );
    }
    return keys;
  }

  // The checkpoint of each partition of stream is removed, with its map
  // states.
  async remove(stream: string) {
    await this.#group.reset({ stream });
    this.committed.delete(stream);
  }
}

// A STATE's state, which a read gives as JSON.
const position: Format<Json> = {
  version: 1,
  encode: (value) => value,
  decode: (_version, json) => json,
};

// A store in SQLite in memory whose triggers keep, for each commit of a
// stream, the bytes it writes: the position's JSON and the key and JSON of
// each map state entry that it sets, and the key of each that it deletes,
// read in the database (checkpoint ADR 0018). A commit saves its state
// changes before its position, so the position's row ends the commit.
class CountingStore {
  readonly #database = open(':memory:');
  readonly store = new CheckpointStore(new SqliteDatabase(this.#database));
  readonly written = new Map<string, number[]>();
  readonly #pending = new Map<string, number>();

  constructor() {
    this.#database.function('wrote', (stream, bytes) => {
      const name = String(stream);
      this.#pending.set(name, (this.#pending.get(name) ?? 0) + Number(bytes));
      return null;
    });
    this.#database.function('committed', (stream, bytes) => {
      const name = String(stream);
      this.written.set(name, [
        ...(this.written.get(name) ?? []),
        (this.#pending.get(name) ?? 0) + Number(bytes),
      ]);
      this.#pending.delete(name);
      return null;
    });
    // On SQLite a reset runs to its end before it returns (checkpoint ADR
    // 0020), so its provision made the store's tables for the triggers.
    void new ConsumerGroup('counting', this.store).reset({
      stream: 'counting',
    });
    this.#database.exec(`
      CREATE TRIGGER set_entry AFTER INSERT ON zukhruf_checkpoint_states
      BEGIN SELECT wrote(NEW.stream, length(CAST(NEW.key AS BLOB)) + length(CAST(NEW.value AS BLOB))); END;
      CREATE TRIGGER reset_entry AFTER UPDATE ON zukhruf_checkpoint_states
      BEGIN SELECT wrote(NEW.stream, length(CAST(NEW.key AS BLOB)) + length(CAST(NEW.value AS BLOB))); END;
      CREATE TRIGGER deleted_entry AFTER DELETE ON zukhruf_checkpoint_states
      BEGIN SELECT wrote(OLD.stream, length(CAST(OLD.key AS BLOB))); END;
      CREATE TRIGGER committed AFTER UPDATE OF position ON zukhruf_checkpoints
      WHEN NEW.position IS NOT NULL
      BEGIN SELECT committed(NEW.stream, length(CAST(NEW.position AS BLOB))); END;
    `);
  }
}

// One record for each page: its path.
class PathExtractor extends RecordExtractor {
  readonly properties = {
    path: { type: 'string', description: 'The path of the page.' },
  } as const;
  open() {
    return {
      negotiation: null,
      async read(response: Response) {
        return {
          fingerprint: null,
          async records() {
            return [{ path: new URL(response.url).pathname }];
          },
        };
      },
    };
  }
}

// As the startup-credits app: each list hands back the pages it links on
// every website, and a linked page on another website is searched one step.
function programs(include: string, revisit?: RevisitPolicy<unknown>) {
  return new WebStream({
    name: 'programs',
    primaryKey: ['path'],
    readers: [
      new PaginationReader({ strategy: 'all' }),
      new ListingReader(),
      new LinkReader({ maxDepth: 0, maxPages: 0 }),
    ],
    expand: [new URLPattern({ pathname: '*startup*' })],
    include: [new URLPattern(`${include}/*`)],
    ...(revisit === undefined ? {} : { revisit }),
    extractor: new PathExtractor(),
  });
}

// The list is read in every crawl, as the startup-credits app reads its lists
// every hour; every other URL follows the given policy.
function listEveryCrawl(list: string, revisit: RevisitPolicy<unknown>) {
  return new CompositeRevisit(
    [[new URLPattern(list), new AlwaysRevisit()]],
    revisit,
  );
}

// A website that answers each path with its HTML, its own content type, or 404.
function website(
  paths: () => Record<
    string,
    string | { type: string; body: string } | { status: number }
  >,
) {
  return (request: IncomingMessage, response: ServerResponse) => {
    const answer = paths()[request.url ?? ''];
    if (answer === undefined) response.writeHead(404).end();
    else if (typeof answer !== 'string' && 'status' in answer)
      response.writeHead(answer.status).end();
    else if (typeof answer === 'string')
      response.writeHead(200, { 'content-type': 'text/html' }).end(answer);
    else
      response.writeHead(200, { 'content-type': answer.type }).end(answer.body);
  };
}

// The host may list the routes stream's copy before its web stream's.
async function pipeline(
  source: WebSource,
  path: string,
  routesFirst: boolean,
  signal: AbortSignal,
) {
  const destination = withWarehouse(new SQLiteDestination({ path }));
  const { streams } = await source.discover({ signal });
  return new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name: 'web',
        source,
        destination,
        steps: (routesFirst ? streams.toReversed() : streams).map(
          (stream) =>
            new Copy(stream, destination.table(stream.name), {
              id: `web:${stream.name}`,
              syncMode: 'incremental',
              destinationSyncMode: 'append_dedup',
            }),
        ),
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
}

test('the routes stream stores each URL a listing named, so a walk from the home page that a list links reaches the program page that its menu and its robots.txt sitemap name', async (t) => {
  await using cache = await new TemporaryFiles().directory('web-cache-');
  // The handler reads this serving's origin, so TypeScript cannot infer the
  // type of serve's generic call from its own initializer (TS7022).
  await using site: HttpServing<SocketAddress> = await new HttpServer(
    website(() => ({
      '/': '<nav><a href="/startups">Startups</a><a href="/pricing">Pricing</a></nav>',
      '/startups': '<p>Credits.</p>',
      '/robots.txt': {
        type: 'text/plain',
        body: `Sitemap: ${site.origin}/crawled-sitemap.xml`,
      },
      '/crawled-sitemap.xml': {
        type: 'application/xml',
        body: `<urlset><url><loc>${site.origin}/startups</loc></url></urlset>`,
      },
    })),
  ).serve(new TcpEndpoint());
  await using list = await new HttpServer(
    website(() => ({
      '/programs': `<main><a href="${site.origin}/">Vercel for Startups</a></main>`,
    })),
  ).serve(new TcpEndpoint());
  await using database = await new Sqlite().database();
  const input = `${list.origin}/programs`;
  const ingestion = await pipeline(
    new WebSource({
      cachePath: join(cache.path, 'web-http.sqlite'),
      userAgent: 'elt-test/1.0',
      streams: [{ stream: programs(site.origin), inputs: [input] }],
    }),
    database.path,
    false,
    t.signal,
  );

  await ingestion.run();

  assert.deepEqual(
    routes(database.connection),
    [
      `${input} | ${input} | list-item | ${site.origin}/ | Vercel for Startups`,
      `${input} | ${input} | robots | ${list.origin}/robots.txt | -`,
      `${input} | ${list.origin}/robots.txt | sitemap-guess | ${list.origin}/sitemap.xml | -`,
      `${input} | ${site.origin}/ | link | ${site.origin}/startups | Startups`,
      `${input} | ${site.origin}/ | robots | ${site.origin}/robots.txt | -`,
      `${input} | ${site.origin}/crawled-sitemap.xml | sitemap-entry | ${site.origin}/startups | -`,
      `${input} | ${site.origin}/robots.txt | robots-sitemap | ${site.origin}/crawled-sitemap.xml | -`,
    ].toSorted(),
  );
  // The program page's record names only the listing that supplied it first,
  // the sitemap, as the crawl reads listings before pages.
  assert.deepEqual(
    database.connection
      .prepare("SELECT listingUrl FROM programs WHERE path = '/startups'")
      .all()
      .map((row) => row.listingUrl),
    [`${site.origin}/crawled-sitemap.xml`],
  );
});

test('while the crawl of an input goes on, the routes of each checkpoint reach their table and a view over the pages appears', async (t) => {
  await using cache = await new TemporaryFiles().directory('web-cache-');
  const rest = new Latch();
  await using site = await new HttpServer(async (request, response) => {
    // The program page answers only once the test saw what loaded before it.
    if (request.url === '/startups') await rest.wait();
    website(() => ({
      '/': '<nav><a href="/startups">Startups</a></nav>',
      '/startups': '<p>Credits.</p>',
      '/robots.txt': { type: 'text/plain', body: '' },
    }))(request, response);
  }).serve(new TcpEndpoint());
  await using list = await new HttpServer(
    website(() => ({
      '/programs': `<main><a href="${site.origin}/">Vercel</a></main>`,
    })),
  ).serve(new TcpEndpoint());
  await using database = await new Sqlite().database();
  const input = `${list.origin}/programs`;
  const source = new WebSource({
    cachePath: join(cache.path, 'web-http.sqlite'),
    userAgent: 'elt-test/1.0',
    streams: [{ stream: programs(site.origin), inputs: [input] }],
  });
  const destination = withWarehouse(
    new SQLiteDestination({ path: database.path }),
  );
  const ingestion = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name: 'web',
        source,
        destination,
        steps: (await source.discover({ signal: t.signal })).streams.map(
          (stream) =>
            new Copy(stream, destination.table(stream.name), {
              id: `web:${stream.name}`,
              syncMode: 'incremental',
              destinationSyncMode: 'append_dedup',
            }),
        ),
      }),
    ],
    derived: [
      new View({
        into: destination,
        name: 'page_paths',
        description: 'The path of each page.',
        columns: { path: 'The path of the page.' },
        sql: 'SELECT path FROM programs',
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
  // What a reader finds while the run writes, waiting out a commit.
  const found = (sql: string) => {
    using reader = open(database.path, { readOnly: true });
    try {
      return reader
        .prepare(sql)
        .all()
        .map((row) => ({ ...row }));
    } catch (error) {
      if (Error.isError(error) && /^no such table/.test(error.message))
        return [];
      throw error;
    }
  };

  const run = ingestion.run();
  try {
    await waitFor(
      () => {
        assert.deepEqual(
          found(
            "SELECT listingUrl, how, url FROM programs_routes WHERE how = 'list-item'",
          ),
          [{ listingUrl: input, how: 'list-item', url: `${site.origin}/` }],
        );
        assert.deepEqual(found('SELECT path FROM page_paths'), [{ path: '/' }]);
      },
      { signal: t.signal, interval: 10 },
    );
  } finally {
    rest.open();
    await run;
  }

  assert.deepEqual(
    found('SELECT path FROM page_paths ORDER BY path').map(({ path }) => path),
    ['/', '/startups'],
  );
});

test('an input whose crawl the expansion budget holds is reported incomplete, and complete since the run that finishes it', async (t) => {
  await using cache = await new TemporaryFiles().directory('web-cache-');
  // A home page that a list links, on a website whose robots.txt names more
  // sitemaps than one run reads of a site that the crawl expands one step.
  const children = 12;
  await using site: HttpServing<SocketAddress> = await new HttpServer(
    website(() => ({
      '/': '<p>A large company.</p>',
      '/robots.txt': {
        type: 'text/plain',
        body: `Sitemap: ${site.origin}/sitemap-index.xml`,
      },
      '/sitemap-index.xml': {
        type: 'application/xml',
        body: `<sitemapindex>${Array.from({ length: children }, (_, child) => `<sitemap><loc>${site.origin}/sitemaps/${child}.xml</loc></sitemap>`).join('')}</sitemapindex>`,
      },
      ...Object.fromEntries(
        Array.from({ length: children }, (_, child) => [
          `/sitemaps/${child}.xml`,
          {
            type: 'application/xml',
            body: `<urlset><url><loc>${site.origin}/product-${child}</loc></url></urlset>`,
          },
        ]),
      ),
    })),
  ).serve(new TcpEndpoint());
  await using list = await new HttpServer(
    website(() => ({
      '/programs': `<main><a href="${site.origin}/">Company</a></main>`,
    })),
  ).serve(new TcpEndpoint());
  await using database = await new Sqlite().database();
  const input = `${list.origin}/programs`;
  const ingestion = await pipeline(
    new WebSource({
      cachePath: join(cache.path, 'web-http.sqlite'),
      userAgent: 'elt-test/1.0',
      streams: [{ stream: programs(site.origin), inputs: [input] }],
    }),
    database.path,
    false,
    t.signal,
  );
  const crawls = () =>
    database.connection
      .prepare('SELECT inputUrl, complete, since FROM programs_crawls')
      .all()
      .map(({ inputUrl, complete, since }) => ({ inputUrl, complete, since }));

  await ingestion.run();
  const held = crawls();
  // Two more runs read the rest of the sitemaps, a few each.
  await ingestion.run();
  await ingestion.run();
  const finished = crawls();
  await ingestion.run();

  assert.deepEqual(
    held.map(({ inputUrl, complete }) => ({ inputUrl, complete })),
    [{ inputUrl: input, complete: 0 }],
  );
  assert.deepEqual(
    finished.map(({ inputUrl, complete }) => ({ inputUrl, complete })),
    [{ inputUrl: input, complete: 1 }],
  );
  assert.ok(
    String(finished[0]?.since) > String(held[0]?.since),
    JSON.stringify({ held, finished }),
  );
  // A crawl that is complete again keeps the time since which it is complete.
  assert.deepEqual(crawls(), finished);
});

test('a list that links the program page and the home page keeps both routes to the program page, in the same run when the routes copy comes first', async (t) => {
  await using cache = await new TemporaryFiles().directory('web-cache-');
  await using site = await new HttpServer(
    website(() => ({
      '/': '<nav><a href="/startups">Startups</a></nav>',
      '/startups': '<p>Credits.</p>',
      '/robots.txt': { type: 'text/plain', body: '' },
    })),
  ).serve(new TcpEndpoint());
  await using list = await new HttpServer(
    website(() => ({
      '/programs': `<main><a href="${site.origin}/">Vercel</a><a href="${site.origin}/startups">Vercel for Startups</a></main>`,
    })),
  ).serve(new TcpEndpoint());
  await using database = await new Sqlite().database();
  const input = `${list.origin}/programs`;
  const ingestion = await pipeline(
    new WebSource({
      cachePath: join(cache.path, 'web-http.sqlite'),
      userAgent: 'elt-test/1.0',
      streams: [{ stream: programs(site.origin), inputs: [input] }],
    }),
    database.path,
    true,
    t.signal,
  );

  await ingestion.run();

  assert.deepEqual(
    routes(database.connection).filter(
      (line) => line.split(' | ')[3] === `${site.origin}/startups`,
    ),
    [
      `${input} | ${input} | list-item | ${site.origin}/startups | Vercel for Startups`,
      `${input} | ${site.origin}/ | link | ${site.origin}/startups | Startups`,
    ].toSorted(),
  );
});

test('a list that links one program page twice keeps a route for each link, with its own text, as a page does not keep its links unique', async (t) => {
  await using cache = await new TemporaryFiles().directory('web-cache-');
  await using site = await new HttpServer(
    website(() => ({
      '/startups': '<p>Credits.</p>',
      '/robots.txt': { type: 'text/plain', body: '' },
    })),
  ).serve(new TcpEndpoint());
  await using list = await new HttpServer(
    website(() => ({
      '/programs': `<main><a href="${site.origin}/startups">Vercel for Startups</a><a href="${site.origin}/startups">Apply</a></main>`,
    })),
  ).serve(new TcpEndpoint());
  await using database = await new Sqlite().database();
  const input = `${list.origin}/programs`;
  const ingestion = await pipeline(
    new WebSource({
      cachePath: join(cache.path, 'web-http.sqlite'),
      userAgent: 'elt-test/1.0',
      streams: [{ stream: programs(site.origin), inputs: [input] }],
    }),
    database.path,
    false,
    t.signal,
  );

  await ingestion.run();

  assert.deepEqual(
    routes(database.connection).filter((line) =>
      line.startsWith(`${input} | ${input} | list-item |`),
    ),
    [
      `${input} | ${input} | list-item | ${site.origin}/startups | Apply`,
      `${input} | ${input} | list-item | ${site.origin}/startups | Vercel for Startups`,
    ],
  );
});

test('a list read again replaces its routes, and a listing that the run does not read keeps its rows', async (t) => {
  await using cache = await new TemporaryFiles().directory('web-cache-');
  let programPages = ['/startups', '/startup-credits'];
  await using site = await new HttpServer(
    website(() => ({
      '/': '<nav><a href="/startups">Startups</a></nav>',
      '/startups': '<p>Credits.</p>',
      '/startup-credits': '<p>More credits.</p>',
      '/robots.txt': { type: 'text/plain', body: '' },
    })),
  ).serve(new TcpEndpoint());
  await using list = await new HttpServer(
    website(() => ({
      '/programs': `<main><a href="${site.origin}/">Vercel</a>${programPages.map((path) => `<a href="${site.origin}${path}">${path}</a>`).join('')}</main>`,
    })),
  ).serve(new TcpEndpoint());
  await using database = await new Sqlite().database();
  const input = `${list.origin}/programs`;
  // The list is read in every crawl; the pages of the website are due again
  // only the next day.
  const ingestion = await pipeline(
    new WebSource({
      cachePath: join(cache.path, 'web-http.sqlite'),
      userAgent: 'elt-test/1.0',
      streams: [
        {
          stream: programs(
            site.origin,
            listEveryCrawl(input, new FixedRevisit({ every: day })),
          ),
          inputs: [input],
        },
      ],
    }),
    database.path,
    false,
    t.signal,
  );
  await ingestion.run();
  const before = routes(database.connection);
  programPages = ['/startups'];

  await ingestion.run();

  assert.deepEqual(
    routes(database.connection),
    before.filter(
      (line) =>
        !line.includes(
          `| ${input} | list-item | ${site.origin}/startup-credits |`,
        ),
    ),
  );
  assert.ok(
    before.includes(
      `${input} | ${site.origin}/ | link | ${site.origin}/startups | Startups`,
    ),
    before.join('\n'),
  );
});

// One read as the engine runs it, which commits each partition's state and
// its map states in checkpoints. With stop, no commit of the routes stream
// lands, as a process that stops after the web stream's commits and before
// the routes stream's. It gives the routes that the read loaded, "listing
// how url".
async function read(
  source: WebSource,
  checkpoints: Checkpoints,
  stop: boolean,
  signal: AbortSignal,
  clock: PipelineClock = globalThis,
) {
  const catalog = (await source.discover({ signal })).streams.map(
    (stream) =>
      new CopyConfiguration(stream, {
        syncMode: 'incremental',
        destinationSyncMode: 'append_dedup',
      }),
  );
  const records: string[] = [];
  for await (const message of source.read(
    catalog,
    await checkpoints.resumed(source, catalog),
    { clock },
  )) {
    if (message instanceof StreamStatus) {
      assert.notEqual(message.status, 'FAILED', String(message.error));
    } else if ('type' in message) {
      if (
        message.type === 'STATE' &&
        !(stop && message.stream === 'programs_routes')
      )
        await checkpoints.save(message);
    } else if (message.stream === 'programs_routes') {
      const { listingUrl, how, url } = route.parse(message.data);
      records.push(`${listingUrl} ${how} ${url}`);
    }
  }
  return records;
}

test('a run that stops after the web stream commits its crawl and before the routes stream commits gives those routes in the next run', async (t) => {
  await using cache = await new TemporaryFiles().directory('web-cache-');
  await using site = await new HttpServer(
    website(() => ({
      '/': '<nav><a href="/startups">Startups</a></nav>',
      '/startups': '<p>Credits.</p>',
      '/robots.txt': { type: 'text/plain', body: '' },
    })),
  ).serve(new TcpEndpoint());
  await using list = await new HttpServer(
    website(() => ({
      '/programs': `<main><a href="${site.origin}/">Vercel</a></main>`,
    })),
  ).serve(new TcpEndpoint());
  // The home page is due again only the next day, so the next run reads
  // only the list, and the routes of the home page come from the state.
  const options = {
    cachePath: join(cache.path, 'web-http.sqlite'),
    userAgent: 'elt-test/1.0',
    streams: [
      {
        stream: programs(site.origin, new FixedRevisit({ every: day })),
        inputs: [`${list.origin}/programs`],
      },
    ],
  };
  const checkpoints = new Checkpoints();
  await read(new WebSource(options), checkpoints, true, t.signal);

  const records = await read(
    new WebSource(options),
    checkpoints,
    false,
    t.signal,
  );

  assert.ok(
    records.includes(`${site.origin}/ link ${site.origin}/startups`),
    records.join('\n'),
  );
});

test('a routes stream that stops after the first STATE of a scan of more routes than one STATE commits gives the rest of them in the next run', async (t) => {
  await using cache = await new TemporaryFiles().directory('web-cache-');
  // The home page links the program page more times than one STATE of a
  // scan commits (10,000).
  const links = 12_000;
  await using site = await new HttpServer(
    website(() => ({
      '/': `<nav>${Array.from({ length: links }, (_, link) => `<a href="/startups">Link ${link}</a>`).join('')}</nav>`,
      '/startups': '<p>Credits.</p>',
      '/robots.txt': { type: 'text/plain', body: '' },
    })),
  ).serve(new TcpEndpoint());
  await using list = await new HttpServer(
    website(() => ({
      '/programs': `<main><a href="${site.origin}/">Vercel</a></main>`,
    })),
  ).serve(new TcpEndpoint());
  // The home page is due again only the next day, so the next run reads
  // only the list, and the routes of the home page come from the state of
  // the web stream.
  const source = new WebSource({
    cachePath: join(cache.path, 'web-http.sqlite'),
    userAgent: 'elt-test/1.0',
    streams: [
      {
        stream: programs(site.origin, new FixedRevisit({ every: day })),
        inputs: [`${list.origin}/programs`],
      },
    ],
  });
  const catalog = (await source.discover({ signal: t.signal })).streams.map(
    (stream) =>
      new CopyConfiguration(stream, {
        syncMode: 'incremental',
        destinationSyncMode: 'append_dedup',
      }),
  );
  const checkpoints = new Checkpoints();
  // A read in which the routes stream stops at its first STATE that commits
  // routes of the home page when stops is set, as a copy whose target fails
  // then, while the web stream reads on. It gives the place of each route of
  // the home page that a STATE of the routes stream committed.
  const read = async (stops: boolean) => {
    const committed: number[] = [];
    const failures: string[] = [];
    let pending: number[] = [];
    let stopped = false;
    for await (const message of source.read(
      catalog,
      await checkpoints.resumed(source, catalog),
      { clock: new InstantClock(Date) },
    )) {
      if (message instanceof StreamStatus) {
        if (message.status === 'FAILED') failures.push(String(message.error));
      } else if (message.stream !== 'programs_routes') {
        if ('type' in message && message.type === 'STATE')
          await checkpoints.save(message);
      } else if (stopped) continue;
      else if ('type' in message) {
        if (message.type !== 'STATE') continue;
        await checkpoints.save(message);
        committed.push(...pending);
        pending = [];
        stopped = stops && committed.length > 0;
      } else {
        const { listingUrl, how, position } = z
          .object({
            listingUrl: z.string(),
            how: z.string(),
            position: z.number(),
          })
          .parse(message.data);
        if (listingUrl === `${site.origin}/` && how === 'link')
          pending.push(position);
      }
    }
    assert.deepEqual(failures, []);
    return committed;
  };

  const stopped = await read(true);
  const next = await read(false);

  assert.deepEqual(
    {
      stopped: stopped.length < links,
      committed: new Set([...stopped, ...next]).size,
    },
    { stopped: true, committed: links },
  );
});

test('the state of the web stream drops the routes that the routes stream committed, also when each run is a new process', async (t) => {
  await using cache = await new TemporaryFiles().directory('web-cache-');
  await using site = await new HttpServer(
    website(() => ({
      '/startups': '<p>Credits.</p>',
      '/robots.txt': { type: 'text/plain', body: '' },
    })),
  ).serve(new TcpEndpoint());
  await using list = await new HttpServer(
    website(() => ({
      '/programs': `<main><a href="${site.origin}/startups">Startups</a></main>`,
    })),
  ).serve(new TcpEndpoint());
  const options = {
    cachePath: join(cache.path, 'web-http.sqlite'),
    userAgent: 'elt-test/1.0',
    streams: [
      {
        stream: programs(
          site.origin,
          listEveryCrawl(`${list.origin}/programs`, new AdaptiveRevisit()),
        ),
        inputs: [`${list.origin}/programs`],
      },
    ],
  };
  const checkpoints = new Checkpoints();
  // The numbers of the groups of routes that the web stream's state holds.
  const held = async () =>
    (await checkpoints.keys('programs', 'outbox')).map(Number);
  await read(new WebSource(options), checkpoints, false, t.signal);
  await read(new WebSource(options), checkpoints, false, t.signal);
  const second = await held();

  await read(new WebSource(options), checkpoints, false, t.signal);

  // Only the groups of the last run, which its routes stream committed but
  // which the next run leaves out.
  const third = await held();
  assert.ok(second.length > 0);
  assert.ok(third.length > 0);
  assert.ok(Math.min(...third) > Math.max(...second), JSON.stringify(third));
});

test('a web stream whose state starts over numbers its routes after those the routes stream committed, so a run that stops before they are committed loses none', async (t) => {
  await using cache = await new TemporaryFiles().directory('web-cache-');
  await using site = await new HttpServer(
    website(() => ({
      '/': '<nav><a href="/startups">Startups</a></nav>',
      '/other': '<nav><a href="/startup-credits">Credits</a></nav>',
      '/startups': '<p>Credits.</p>',
      '/startup-credits': '<p>More credits.</p>',
      '/robots.txt': { type: 'text/plain', body: '' },
    })),
  ).serve(new TcpEndpoint());
  let home = '/';
  await using list = await new HttpServer(
    website(() => ({
      '/programs': `<main><a href="${site.origin}${home}">Company</a></main>`,
    })),
  ).serve(new TcpEndpoint());
  const options = {
    cachePath: join(cache.path, 'web-http.sqlite'),
    userAgent: 'elt-test/1.0',
    streams: [
      {
        stream: programs(site.origin, new FixedRevisit({ every: day })),
        inputs: [`${list.origin}/programs`],
      },
    ],
  };
  const checkpoints = new Checkpoints();
  await read(new WebSource(options), checkpoints, false, t.signal);
  // The web stream starts over, as after its checkpoint is removed, and the
  // run stops before the routes stream commits.
  await checkpoints.remove('programs');
  home = '/other';
  await read(new WebSource(options), checkpoints, true, t.signal);

  const records = await read(
    new WebSource(options),
    checkpoints,
    false,
    t.signal,
  );

  assert.ok(
    records.includes(
      `${site.origin}/other link ${site.origin}/startup-credits`,
    ),
    records.join('\n'),
  );
});

test('each checkpoint of a web stream whose routes stream reads beside it writes what its page changed, not every group of routes that the crawl found before it (#3518)', async (t) => {
  await using cache = await new TemporaryFiles().directory('web-cache-');
  // Paths of one length, so each page's records, URL record and routes are
  // the same size.
  const pages = Array.from(
    { length: 120 },
    (_, page) => `/pages/${String(page).padStart(3, '0')}`,
  );
  await using site: HttpServing<SocketAddress> = await new HttpServer(
    website(() => ({
      '/sitemap.xml': {
        type: 'application/xml',
        body: `<urlset>${pages.map((path) => `<url><loc>${site.origin}${path}</loc></url>`).join('')}</urlset>`,
      },
      ...Object.fromEntries(
        pages.map((path) => [path, `<article><p>Page ${path}.</p></article>`]),
      ),
    })),
  ).serve(new TcpEndpoint());
  const store = new CountingStore();
  const source = new WebSource({
    cachePath: join(cache.path, 'web-http.sqlite'),
    userAgent: 'elt-test/1.0',
    streams: [
      {
        stream: new WebStream({
          name: 'programs',
          primaryKey: ['path'],
          readers: [new ListingReader()],
          revisit: new AlwaysRevisit(),
          extractor: new PathExtractor(),
        }),
        inputs: [`${site.origin}/sitemap.xml`],
      },
    ],
  });

  // The delay of the origin between two requests takes no real time.
  const records = await read(
    source,
    new Checkpoints(store.store),
    false,
    t.signal,
    new InstantClock(Date),
  );

  assert.equal(
    records.filter((record) => record.endsWith('/pages/119')).length,
    1,
  );
  const written = store.written.get('programs') ?? [];
  // The commit of the 10th page and that of the last page: a number that
  // grows a digit adds a byte or two, while a group of routes of a page is
  // larger than 64 bytes, so a commit that held each earlier group again
  // writes more than 100 of them.
  const [early = NaN] = written.slice(10);
  const [late = NaN] = written.slice(-2);
  const sizes = `bytes of each commit: ${written.join(' ')}`;
  assert.ok(written.length > pages.length, sizes);
  assert.ok(late - early < 64, sizes);
});

test('a page that LinkReader does not admit in a later run keeps the routes of its earlier read', async (t) => {
  await using cache = await new TemporaryFiles().directory('web-cache-');
  let links = '<a href="/listed">Listed</a>';
  await using site = await new HttpServer(
    website(() => ({
      '/': links,
      '/first': '<p>First.</p>',
      '/listed': '<a href="/deep">Deep</a>',
      '/deep': '<p>Deep.</p>',
      '/robots.txt': { type: 'text/plain', body: '' },
    })),
  ).serve(new TcpEndpoint());
  await using database = await new Sqlite().database();
  const input = `${site.origin}/`;
  // One admitted page for each crawl, and every page every crawl.
  const ingestion = await pipeline(
    new WebSource({
      cachePath: join(cache.path, 'web-http.sqlite'),
      userAgent: 'elt-test/1.0',
      streams: [
        {
          stream: new WebStream({
            name: 'programs',
            primaryKey: ['path'],
            readers: [new LinkReader({ maxDepth: 2, maxPages: 1 })],
            revisit: new AlwaysRevisit(),
            extractor: new PathExtractor(),
          }),
          inputs: [input],
        },
      ],
    }),
    database.path,
    false,
    t.signal,
  );
  await ingestion.run();
  const deep = `${input} | ${site.origin}/listed | link | ${site.origin}/deep | Deep`;
  assert.ok(routes(database.connection).includes(deep));
  // The home page now links another page first, which takes the budget.
  links = '<a href="/first">First</a><a href="/listed">Listed</a>';

  await ingestion.run();

  assert.ok(
    routes(database.connection).includes(deep),
    routes(database.connection).join('\n'),
  );
});

test('a failure that the source reports says whether it is a page, so a host can leave out a broken sitemap', async (t) => {
  await using cache = await new TemporaryFiles().directory('web-cache-');
  await using site = await new HttpServer((request, response) => {
    if (request.url === '/robots.txt')
      response
        .writeHead(200, { 'content-type': 'text/plain' })
        .end(`Sitemap: http://${String(request.headers.host)}/broken.xml`);
    else if (request.url === '/')
      response
        .writeHead(200, { 'content-type': 'text/html' })
        .end('<p>Home.</p>');
    else response.writeHead(500).end();
  }).serve(new TcpEndpoint());
  await using list = await new HttpServer(
    website(() => ({
      '/programs': `<main><a href="${site.origin}/">Company</a><a href="${site.origin}/startups">Startups</a></main>`,
    })),
  ).serve(new TcpEndpoint());
  await using database = await new Sqlite().database();
  const ingestion = await pipeline(
    new WebSource({
      cachePath: join(cache.path, 'web-http.sqlite'),
      userAgent: 'elt-test/1.0',
      streams: [
        {
          stream: programs(site.origin),
          inputs: [`${list.origin}/programs`],
        },
      ],
    }),
    database.path,
    false,
    t.signal,
  );

  await assert.rejects(ingestion.run(), (error) => {
    assert.ok(error instanceof PipelineError);
    const failure = error.results[0]?.failures[0]?.error;
    assert.ok(failure instanceof AggregateError);
    assert.deepEqual(
      failure.errors.map((reason) => {
        assert.ok(reason instanceof CrawlError);
        return [new URL(reason.url).pathname, reason.page];
      }),
      [
        ['/broken.xml', false],
        ['/startups', true],
      ],
    );
    return true;
  });
});

const route = z.object({
  listingUrl: z.string(),
  how: z.string(),
  url: z.string(),
});

// The stored routes, one line each, "input | listing | how | url | text", in order.
function routes(connection: DatabaseSync) {
  return connection
    .prepare(
      'SELECT inputUrl, listingUrl, how, url, text FROM programs_routes ORDER BY listingUrl, url',
    )
    .all()
    .map(
      (row) =>
        `${String(row.inputUrl)} | ${String(row.listingUrl)} | ${String(row.how)} | ${String(row.url)} | ${row.text === null ? '-' : String(row.text)}`,
    )
    .toSorted();
}

test('an input whose crawl reaches its end with a page that failed is reported complete, as the failed page is due again later', async (t) => {
  await using cache = await new TemporaryFiles().directory('web-cache-');
  await using site = await new HttpServer(
    website(() => ({
      '/': '<p>A company.</p>',
      '/gone': { status: 500 },
    })),
  ).serve(new TcpEndpoint());
  // The list also links a page that fails after Got's retries.
  await using list = await new HttpServer(
    website(() => ({
      '/programs': `<main><a href="${site.origin}/">Company</a><a href="${site.origin}/gone">Gone</a></main>`,
    })),
  ).serve(new TcpEndpoint());
  await using database = await new Sqlite().database();
  const input = `${list.origin}/programs`;
  const ingestion = await pipeline(
    new WebSource({
      cachePath: join(cache.path, 'web-http.sqlite'),
      userAgent: 'elt-test/1.0',
      streams: [{ stream: programs(site.origin), inputs: [input] }],
    }),
    database.path,
    false,
    t.signal,
  );

  await assert.rejects(
    ingestion.run(),
    /Crawl could not read \S+\/gone: Request failed with status code 500/,
  );

  assert.deepEqual(
    database.connection
      .prepare('SELECT inputUrl, complete FROM programs_crawls')
      .all()
      .map(({ inputUrl, complete }) => ({ inputUrl, complete })),
    [{ inputUrl: input, complete: 1 }],
  );
});

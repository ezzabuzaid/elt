import assert from 'node:assert/strict';
import { join } from 'node:path';

import { SemaphoreSlim } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { TcpEndpoint } from '@zukhruf/net';
import { HttpServer } from '@zukhruf/net/http';
import { test } from '@zukhruf/parameterized-test';
import { Sqlite } from '@zukhruf/testing/sqlite';
import type { Response } from 'got';
import { z } from 'zod';

import { Connection, Copy, Pipeline } from '@eltjs/elt';
import { SQLiteDestination, SQLiteSyncHistory } from '@eltjs/elt-sqlite';
import {
  AlwaysRevisit,
  ListingReader,
  PaginationReader,
} from '@eltjs/sdk-web-crawler';

import { RecordExtractor } from './record-extractor.ts';
import { withWarehouse } from './testing/warehouse.ts';
import { WebSource } from './web-source.ts';
import { WebStream } from './web-stream.ts';

// Two sections per page, each one record keyed by its own id.
class SectionExtractor extends RecordExtractor {
  readonly properties = {
    id: { type: 'string', description: 'Section id.' },
    heading: { type: 'string', description: 'Section heading.' },
  } as const;
  readonly #accept: string | null;
  constructor(accept: string | null) {
    super();
    this.#accept = accept;
  }
  open() {
    return {
      // Sections read the same wherever a redirect leads, so no redirect is noted.
      negotiation:
        this.#accept === null
          ? null
          : {
              accept: this.#accept,
              afterResponse: (response: Response) => response,
            },
      async read(response: Response) {
        const path = new URL(response.url).pathname;
        return {
          fingerprint: null,
          async records() {
            return [1, 2].map((section) => ({
              id: `${path}#${section}`,
              heading: `${new TextDecoder().decode(response.rawBody)} ${section}`,
            }));
          },
        };
      },
    };
  }
}

function sections(accept: string | null) {
  return new WebStream({
    name: 'sections',
    primaryKey: ['id'],
    readers: [new ListingReader()],
    revisit: new AlwaysRevisit(),
    extractor: new SectionExtractor(accept),
  });
}

async function pipeline(source: WebSource, path: string, signal: AbortSignal) {
  const destination = withWarehouse(new SQLiteDestination({ path }));
  const history = new SQLiteSyncHistory();
  return new Pipeline({
    clock: globalThis,
    history,
    connections: [
      new Connection({
        name: 'web',
        source,
        destination,
        steps: (await source.discover({ signal })).streams.map(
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

test('every record an extractor returns for a page is stored with the page provenance', async (t) => {
  await using cache = await new TemporaryFiles().directory('web-cache-');
  await using upstream = await new HttpServer((request, response) => {
    if (request.url === '/sitemap.xml')
      response
        .writeHead(200, { 'content-type': 'application/xml' })
        .end(
          `<urlset><url><loc>http://${String(request.headers.host)}/guide</loc><lastmod>2026-10-20</lastmod></url></urlset>`,
        );
    else response.writeHead(200, { 'content-type': 'text/plain' }).end('Guide');
  }).serve(new TcpEndpoint());
  await using database = await new Sqlite().database();
  const input = `${upstream.origin}/sitemap.xml`;
  const ingestion = await pipeline(
    new WebSource({
      cachePath: join(cache.path, 'web-http.sqlite'),
      userAgent: 'elt-test/1.0',
      streams: [{ stream: sections(null), inputs: [input] }],
    }),
    database.path,
    t.signal,
  );

  assert.equal((await ingestion.run())[0]?.count, 2);

  assert.deepEqual(
    database.connection
      .prepare(
        'SELECT inputUrl, pageUrl, listingUrl, lastModified, id, heading FROM sections ORDER BY id',
      )
      .all()
      .map((row) => ({ ...row })),
    [1, 2].map((section) => ({
      inputUrl: input,
      pageUrl: `${upstream.origin}/guide`,
      listingUrl: input,
      lastModified: '2026-10-20',
      id: `/guide#${section}`,
      heading: `Guide ${section}`,
    })),
  );
});

test('the discovered stream holds the provenance columns and the extractor properties under the input and stream keys', async (t) => {
  await using cache = await new TemporaryFiles().directory('web-cache-');
  const stream = sections(null);
  const source = new WebSource({
    cachePath: join(cache.path, 'web-http.sqlite'),
    userAgent: 'elt-test/1.0',
    streams: [{ stream, inputs: ['https://example.com/'] }],
  });

  const discovered = (await source.discover({ signal: t.signal })).get(
    'sections',
  );

  assert.deepEqual(Object.keys(discovered.jsonSchema.properties ?? {}), [
    'inputUrl',
    'pageUrl',
    'listingUrl',
    'lastModified',
    'published',
    'listedVersions',
    'id',
    'heading',
  ]);
  assert.deepEqual(discovered.jsonSchema.properties?.id, {
    type: 'string',
    description: 'Section id.',
  });
  assert.deepEqual(discovered.jsonSchema.required, [
    'inputUrl',
    'pageUrl',
    'listingUrl',
    'lastModified',
    'published',
    'listedVersions',
    'id',
    'heading',
  ]);
  assert.deepEqual(discovered.primaryKey, ['inputUrl', 'id']);
  assert.deepEqual(discovered.partitionKey, ['inputUrl']);
});

void test.each(['application/vnd.sections+json', null], (accept) =>
  test(`an extractor's ${accept === null ? 'null Accept leaves the client default' : 'Accept reaches only the pages handed back'}`, async (t) => {
    await using cache = await new TemporaryFiles().directory('web-cache-');
    const accepts = new Map<string, string | undefined>();
    await using upstream = await new HttpServer((request, response) => {
      accepts.set(request.url ?? '/', request.headers.accept);
      if (request.url === '/sitemap.xml')
        response
          .writeHead(200, { 'content-type': 'application/xml' })
          .end(
            `<urlset><url><loc>http://${String(request.headers.host)}/guide</loc></url></urlset>`,
          );
      else
        response.writeHead(200, { 'content-type': 'text/plain' }).end('Guide');
    }).serve(new TcpEndpoint());
    await using database = await new Sqlite().database();
    const ingestion = await pipeline(
      new WebSource({
        cachePath: join(cache.path, 'web-http.sqlite'),
        userAgent: 'elt-test/1.0',
        streams: [
          {
            stream: sections(accept),
            inputs: [`${upstream.origin}/sitemap.xml`],
          },
        ],
      }),
      database.path,
      t.signal,
    );

    await ingestion.run();

    assert.ok(accepts.has('/sitemap.xml'));
    assert.notEqual(
      accepts.get('/sitemap.xml'),
      'application/vnd.sections+json',
    );
    assert.equal(accepts.get('/guide'), accept ?? accepts.get('/sitemap.xml'));
  }),
);

// One record per item of a JSON list page's top-level array, as WooCommerce's
// Store API answers.
class ProductListExtractor extends RecordExtractor {
  readonly properties = {
    id: { type: 'number', description: 'Product id.' },
  } as const;
  open() {
    return {
      negotiation: null,
      async read(response: Response) {
        const items = z
          .array(z.object({ id: z.number() }))
          .parse(JSON.parse(new TextDecoder().decode(response.rawBody)));
        return {
          fingerprint: null,
          async records() {
            return items.map(({ id }) => ({ id }));
          },
        };
      },
    };
  }
}

test('a web stream over a JSON list stores the records of every page that its Link header declares', async (t) => {
  await using cache = await new TemporaryFiles().directory('web-cache-');
  await using upstream = await new HttpServer((request, response) => {
    const page = Number(
      new URL(request.url ?? '/', upstream.origin).searchParams.get('page'),
    );
    const list = `${upstream.origin}/wp-json/wc/store/v1/products?per_page=2`;
    // The header of WooCommerce's Store API as a live store gave it on
    // 2026-11-24, with WordPress's &#038; in place of each &.
    const links = [
      ...(page > 1
        ? [`<${list}&page=${page - 1}#038;page=${page}>; rel="prev"`]
        : []),
      ...(page < 3
        ? [`<${list}&page=${page + 1}#038;page=${page}>; rel="next"`]
        : []),
    ];
    response
      .writeHead(200, {
        'content-type': 'application/json; charset=UTF-8',
        ...(links.length > 0 ? { link: links.join(', ') } : {}),
      })
      .end(JSON.stringify([{ id: page * 2 - 1 }, { id: page * 2 }]));
  }).serve(new TcpEndpoint());
  await using database = await new Sqlite().database();
  const page = (n: number) =>
    `${upstream.origin}/wp-json/wc/store/v1/products?per_page=2&page=${n}`;
  const ingestion = await pipeline(
    new WebSource({
      cachePath: join(cache.path, 'web-http.sqlite'),
      userAgent: 'elt-test/1.0',
      streams: [
        {
          stream: new WebStream({
            name: 'products',
            primaryKey: ['id'],
            readers: [new PaginationReader()],
            revisit: new AlwaysRevisit(),
            extractor: new ProductListExtractor(),
          }),
          inputs: [page(1)],
        },
      ],
    }),
    database.path,
    t.signal,
  );

  assert.equal((await ingestion.run())[0]?.count, 6);

  // The first page is the input itself, and each later page is the one that
  // the page before it declares, so page 1 does not come back through the
  // prev link of page 2.
  assert.deepEqual(
    database.connection
      .prepare('SELECT pageUrl, listingUrl, id FROM products ORDER BY id')
      .all()
      .map((row) => ({ ...row })),
    [1, 2, 3, 4, 5, 6].map((id) => ({
      pageUrl: page(Math.ceil(id / 2)),
      listingUrl: page(Math.max(Math.ceil(id / 2) - 1, 1)),
      id,
    })),
  );
});

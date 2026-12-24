import assert from 'node:assert/strict';
import { join } from 'node:path';
import { test } from 'node:test';

import { SemaphoreSlim } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { TcpEndpoint } from '@zukhruf/net';
import { HttpServer } from '@zukhruf/net/http';
import { open } from '@zukhruf/sqlite-open';
import { Sqlite } from '@zukhruf/testing/sqlite';

import { Connection, Copy, Pipeline, PipelineError } from '@eltjs/elt';
import {
  SQLiteDestination,
  SQLiteSyncHistory,
  warehouse,
} from '@eltjs/elt-sqlite';
import { WebSource } from '@eltjs/source-web-pages/web-source';

import { categories } from './categories.ts';

// The destination, with the warehouse declaration applied to its file, as a
// host applies it before the first load.
function withWarehouse(destination: SQLiteDestination): SQLiteDestination {
  using database = open(destination.path);
  warehouse.apply(database, { rows: 'keep' });
  return destination;
}

// A trimmed copy of the Jordan home page on 2026-10-30: a visible menu that
// links the top-level categories, and the hidden megaMenuRaw list that links
// each top-level category before the categories under it.
const menu = `<div class="hidden" aria-hidden="true" id="megaMenuRaw"><a href="/en/cars">Autos</a><a href="/en/cars/cars-for-sale">Cars For Sale</a><a href="/en/cars/motorcycles-and-motor-vehicles">Motorcycles &amp; Accessories</a><a href="/en/cars/motorcycles">Motorcycles</a><a href="/en/property">Property</a><a href="/en/property/apartments-for-rent">Apartments for Rent</a></div>`;

async function homePage(body: string) {
  const requests: string[] = [];
  const upstream = await new HttpServer((request, response) => {
    const url = new URL(request.url ?? '/', 'http://localhost');
    requests.push(url.pathname);
    response.setHeader('content-type', 'text/html; charset=utf-8');
    if (url.pathname === '/en')
      response.end(
        `<html><body><nav><a href="/en/cars">Autos</a><a href="/en/property">Property</a></nav>${body}<main><a href="/en/search/287909010">A listing</a></main></body></html>`,
      );
    else if (url.pathname === '/robots.txt') response.writeHead(404).end();
    else response.end('<html><body><p>A category.</p></body></html>');
  }).serve(new TcpEndpoint());
  return Object.assign(upstream, { requests });
}

async function pipeline(source: WebSource, path: string, signal: AbortSignal) {
  const destination = withWarehouse(new SQLiteDestination({ path }));
  return new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name: 'opensooq',
        source,
        destination,
        steps: (await source.discover({ signal })).streams.map(
          (stream) =>
            new Copy(stream, destination.table(stream.name), {
              id: `opensooq:${stream.name}`,
              syncMode: 'incremental',
              destinationSyncMode: 'append_dedup',
            }),
        ),
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
}

test('a home page without its hidden category menu fails, and stores no categories', async (t) => {
  await using cache = await new TemporaryFiles().directory('web-cache-');
  await using upstream = await homePage('<div id="menu"></div>');
  await using database = await new Sqlite().database();
  const ingestion = await pipeline(
    new WebSource({
      cachePath: join(cache.path, 'web-http.sqlite'),
      userAgent: 'elt-test/1.0',
      streams: [{ stream: categories, inputs: [`${upstream.origin}/en`] }],
    }),
    database.path,
    t.signal,
  );

  await assert.rejects(ingestion.run(), (error) => {
    assert.ok(error instanceof PipelineError);
    assert.match(String(error.results[0]?.failures[0]?.error), /megaMenuRaw/);
    return true;
  });

  assert.equal(
    database.connection
      .prepare('SELECT count(*) AS count FROM opensooq_categories')
      .get()?.count,
    0,
  );
});

test('the categories are read from the home page alone, and no category page is requested', async (t) => {
  await using cache = await new TemporaryFiles().directory('web-cache-');
  await using upstream = await homePage(menu);
  await using database = await new Sqlite().database();
  const ingestion = await pipeline(
    new WebSource({
      cachePath: join(cache.path, 'web-http.sqlite'),
      userAgent: 'elt-test/1.0',
      streams: [{ stream: categories, inputs: [`${upstream.origin}/en`] }],
    }),
    database.path,
    t.signal,
  );

  await ingestion.run();

  assert.deepEqual(
    upstream.requests.filter(
      (path) => path !== '/en' && path !== '/robots.txt',
    ),
    [],
  );
});

test('each category of the hidden menu is stored with its absolute URL, its name and the top-level category it is under', async (t) => {
  await using cache = await new TemporaryFiles().directory('web-cache-');
  await using upstream = await homePage(menu);
  await using database = await new Sqlite().database();
  const ingestion = await pipeline(
    new WebSource({
      cachePath: join(cache.path, 'web-http.sqlite'),
      userAgent: 'elt-test/1.0',
      streams: [{ stream: categories, inputs: [`${upstream.origin}/en`] }],
    }),
    database.path,
    t.signal,
  );

  await ingestion.run();

  const { origin } = upstream;
  assert.deepEqual(
    database.connection
      .prepare(
        'SELECT url, name, "group" FROM opensooq_categories ORDER BY url',
      )
      .all()
      .map((row) => ({ ...row })),
    [
      { url: `${origin}/en/cars`, name: 'Autos', group: null },
      {
        url: `${origin}/en/cars/cars-for-sale`,
        name: 'Cars For Sale',
        group: 'Autos',
      },
      {
        url: `${origin}/en/cars/motorcycles`,
        name: 'Motorcycles',
        group: 'Autos',
      },
      {
        url: `${origin}/en/cars/motorcycles-and-motor-vehicles`,
        name: 'Motorcycles & Accessories',
        group: 'Autos',
      },
      { url: `${origin}/en/property`, name: 'Property', group: null },
      {
        url: `${origin}/en/property/apartments-for-rent`,
        name: 'Apartments for Rent',
        group: 'Property',
      },
    ],
  );
});

test('a category that the hidden menu links twice is stored at each of its menu positions, as a page does not keep its links unique', async (t) => {
  await using cache = await new TemporaryFiles().directory('web-cache-');
  await using upstream = await homePage(
    '<div id="megaMenuRaw"><a href="/en/cars">Autos</a><a href="/en/cars/motorcycles">Motorcycles</a><a href="/en/cars/motorcycles">Bikes</a></div>',
  );
  await using database = await new Sqlite().database();
  const ingestion = await pipeline(
    new WebSource({
      cachePath: join(cache.path, 'web-http.sqlite'),
      userAgent: 'elt-test/1.0',
      streams: [{ stream: categories, inputs: [`${upstream.origin}/en`] }],
    }),
    database.path,
    t.signal,
  );

  await ingestion.run();

  const { origin } = upstream;
  assert.deepEqual(
    database.connection
      .prepare(
        'SELECT position, url, name FROM opensooq_categories ORDER BY position',
      )
      .all()
      .map((row) => ({ ...row })),
    [
      { position: 0, url: `${origin}/en/cars`, name: 'Autos' },
      {
        position: 1,
        url: `${origin}/en/cars/motorcycles`,
        name: 'Motorcycles',
      },
      { position: 2, url: `${origin}/en/cars/motorcycles`, name: 'Bikes' },
    ],
  );
});

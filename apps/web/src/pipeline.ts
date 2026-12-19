import { join } from 'node:path';

import { SemaphoreSlim } from '@zukhruf/async';
import { open } from '@zukhruf/sqlite-open';

import { Connection, Copy, Pipeline } from '@eltjs/elt';
import {
  SQLiteDestination,
  SQLiteSyncHistory,
  warehouse,
} from '@eltjs/elt-sqlite';
import {
  ArchiveReader,
  LinkReader,
  ListingReader,
  PaginationReader,
} from '@eltjs/sdk-web-crawler';
import { ArticleExtractor } from '@eltjs/source-web-pages/article-extractor';
import { WebSource } from '@eltjs/source-web-pages/web-source';
import { WebStream } from '@eltjs/source-web-pages/web-stream';

import { articlesPath } from './db.ts';
import directory from './directory.ts';
import settings from './settings.ts';

export const connector = 'web';

// Every site is one partition of a single WebSource, so one connection is the
// articles table's only writer.
const destination = new SQLiteDestination({ path: articlesPath });
// The warehouse declaration of the destination, which the app applies to the
// file at start, before the first load; the history and the checkpoints are
// progress, so their rows stay.
{
  using database = open(articlesPath);
  warehouse.apply(database, { rows: 'keep' });
}
// Passes run only inside the 'sync' flight, so no other process runs one: a
// pass left running belongs to a server that stopped, and is recorded as failed.
const history = new SQLiteSyncHistory({ soleWriter: true });
// One pass at a time, as the flight above runs one Sync at a time.
const admission = new SemaphoreSlim(1);
// Built on each Sync or Clear from the settings as they are then, because a
// WebStream takes its include patterns when it is made.
export default async function pipeline() {
  const { inputs, include } = await settings.read();
  // No saved pattern means every page.
  const [first, ...rest] = include.map((pattern) => new URLPattern(pattern));
  const source = new WebSource({
    streams: [
      {
        stream: new WebStream({
          name: 'articles',
          primaryKey: ['pageUrl'],
          readers: [
            new ListingReader(),
            new ArchiveReader(),
            new PaginationReader(),
            new LinkReader({ maxDepth: 3, maxPages: 100 }),
          ],
          include: first === undefined ? undefined : [first, ...rest],
          extractor: new ArticleExtractor(),
        }),
        inputs,
      },
    ],
    cachePath: join(directory, 'web-http.sqlite'),
    userAgent: 'elt-web-playground/0.1 (+https://github.com/ezzabuzaid/elt)',
  });
  return new Pipeline({
    clock: globalThis,
    history,
    connections: [
      new Connection({
        name: connector,
        source,
        destination,
        // The articles stream and the routes, crawls and failures streams
        // that the source declares beside it, each into the reader view of
        // its name.
        steps: [
          new Copy({ name: 'articles' }, destination.table('articles'), {
            id: 'web:articles',
            syncMode: 'incremental',
            destinationSyncMode: 'append_dedup',
          }),
          new Copy(
            { name: 'articles_routes' },
            destination.table('articles_routes'),
            {
              id: 'web:articles_routes',
              syncMode: 'incremental',
              destinationSyncMode: 'append_dedup',
            },
          ),
          new Copy(
            { name: 'articles_crawls' },
            destination.table('articles_crawls'),
            {
              id: 'web:articles_crawls',
              syncMode: 'incremental',
              destinationSyncMode: 'append_dedup',
            },
          ),
          new Copy(
            { name: 'articles_failures' },
            destination.table('articles_failures'),
            {
              id: 'web:articles_failures',
              syncMode: 'incremental',
              destinationSyncMode: 'append_dedup',
            },
          ),
        ],
      }),
    ],
    admission,
  });
}

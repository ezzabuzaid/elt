import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { join } from 'node:path';
import { test } from 'node:test';
import { pathToFileURL } from 'node:url';
import { type CustomPromisifyLegacy, promisify } from 'node:util';

import { TemporaryFiles } from '@zukhruf/fs';
import { DuckDB } from '@zukhruf/testing/duckdb';

const command: CustomPromisifyLegacy<typeof execFile.__promisify__> = execFile;
const run = promisify(command);

// A first pass and a pass with no change over ROOT, in a process of its own,
// which the test gives a small heap.
const twoPasses = `
  const { SemaphoreSlim } = await import('@zukhruf/async');
  const { Connection, Copy, Pipeline } = await import('@eltjs/elt');
  const { SQLiteDestination, SQLiteSyncHistory, warehouse } = await import('@eltjs/elt-sqlite');
  const { open } = await import('@zukhruf/sqlite-open');
  const { ParquetFilesSource } = await import(process.env.SOURCE);
  const destination = new SQLiteDestination({ path: process.env.OUT });
  { using database = open(destination.path); warehouse.apply(database, { rows: 'keep' }); }
  const pipeline = new Pipeline({
    history: new SQLiteSyncHistory(), clock: globalThis, admission: new SemaphoreSlim(1),
    connections: [new Connection({
      name: 'exports', destination,
      source: new ParquetFilesSource({ name: 'shop', root: process.env.ROOT, streams: { orders: { globs: ['*.parquet'] } } }),
      steps: [new Copy({ name: 'orders' }, destination.table('orders'), {
        id: 'orders', syncMode: 'incremental', destinationSyncMode: 'append_dedup',
      })],
    })],
  });
  const counts = [];
  for (let run = 0; run < 2; run += 1) counts.push((await pipeline.run())[0].count);
  process.stdout.write(JSON.stringify(counts));
`;

// Breaks when a pass holds the rows or the keys of a file, not of a row group.
// Measured on Node.js 26 (2026-12-25): the passes run in 40 MB over 100,000 rows
// and over 300,000. In 64 MB, a pass that holds the rows of the file fails from
// 100,000 rows, and one that holds only its keys from 150,000.
test('two passes over a file of 200,000 rows hold one row group at a time, so they run in a small heap', async () => {
  await using folder = await new TemporaryFiles().directory(
    'source-parquet-files-',
  );
  {
    await using database = await new DuckDB().database();
    await database.connection.run(
      `COPY (SELECT range AS id, repeat('x', 200) || range AS note FROM range(200000)) TO '${join(folder.path, 'a.parquet')}' (FORMAT parquet, ROW_GROUP_SIZE 10240)`,
    );
  }

  // A heap that is too small ends the process, and the error has what V8 wrote.
  const { stdout } = await run(
    process.execPath,
    ['--max-old-space-size=64', '--input-type=module', '-e', twoPasses],
    {
      cwd: join(import.meta.dirname, '..'),
      env: {
        ...process.env,
        SOURCE: pathToFileURL(
          join(import.meta.dirname, 'parquet-files-source.ts'),
        ).href,
        ROOT: folder.path,
        OUT: join(folder.path, 'out.sqlite'),
      },
      // Below the limit of a test, 300 seconds, so that no process stays.
      timeout: 240_000,
    },
  );

  assert.equal(stdout, '[200000,0]');
});

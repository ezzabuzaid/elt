import assert from 'node:assert/strict';
import { readdir } from 'node:fs/promises';

import { TemporaryFiles } from '@zukhruf/fs';
import { test } from '@zukhruf/parameterized-test';
import { parquetWriteBuffer } from 'hyparquet-writer';

import { ParquetColumnConflictError, ParquetFolder } from './index.ts';

// The one test of this file, since the tests of a file share its process and
// run at the same time: another test would open files between the counts.
//
// Breaks when a listing, one that is stopped, an open that is stopped, or a read of the columns
// keeps a handle.
test('nothing leaves a handle behind', async () => {
  const file = (type: 'INT32' | 'STRING', value: number | string) =>
    new Uint8Array(
      parquetWriteBuffer({ columnData: [{ name: 'id', type, data: [value] }] }),
    );
  await using folder = await new TemporaryFiles().directory(
    'sdk-parquet-files-',
    {
      files: {
        'a.parquet': file('INT32', 1),
        'b.parquet': file('INT32', 2),
        'text/c.parquet': file('STRING', 'x'),
      },
    },
  );
  // The descriptors that this process holds, on Linux and on macOS.
  const descriptors = async () => (await readdir('/dev/fd')).length;
  const before = await descriptors();

  const listing = await new ParquetFolder({
    root: folder.path,
    globs: ['*.parquet'],
  }).list();
  assert.equal(await descriptors(), before, 'after a listing');

  await assert.rejects(
    new ParquetFolder({ root: folder.path, globs: ['*.parquet'] }).list({
      signal: AbortSignal.abort(),
    }),
    { name: 'AbortError' },
  );
  assert.equal(await descriptors(), before, 'after a listing that is stopped');

  const [first] = listing.files;
  assert.ok(first);
  await assert.rejects(first.open({ signal: AbortSignal.abort() }), {
    name: 'AbortError',
  });
  assert.equal(await descriptors(), before, 'after an open that is stopped');

  {
    await using _opened = await first.open();
    assert.equal(await descriptors(), before + 1, 'while the file is open');
  }
  assert.equal(await descriptors(), before, 'after the file is disposed');

  await listing.columns();
  assert.equal(await descriptors(), before, 'after the columns are read');

  await assert.rejects(listing.columns({ signal: AbortSignal.abort() }), {
    name: 'AbortError',
  });
  assert.equal(await descriptors(), before, 'after the columns are stopped');

  const mixed = await new ParquetFolder({
    root: folder.path,
    globs: ['**/*.parquet'],
  }).list();
  await assert.rejects(mixed.columns(), ParquetColumnConflictError);
  assert.equal(await descriptors(), before, 'after the columns are refused');
});

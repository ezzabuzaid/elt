import assert from 'node:assert/strict';
import { readdir, writeFile } from 'node:fs/promises';
import { join } from 'node:path';

import { TemporaryFiles } from '@zukhruf/fs';
import { test } from '@zukhruf/parameterized-test';
import { parquetWriteBuffer } from 'hyparquet-writer';

import { NotParquetError, openParquet } from './index.ts';

// The one test of this file, since the tests of a file share its process and
// run at the same time: another test would open files between the counts.
//
// Breaks when an open that is refused or stopped, a read that is stopped, or a
// file that is disposed keeps its handle.
test('no open and no read leaves a handle behind', async () => {
  await using scratch = await new TemporaryFiles().directory('codec-parquet-');
  const path = join(scratch.path, 'orders.parquet');
  const text = join(scratch.path, 'orders.csv');
  await writeFile(text, 'id\n1\n');
  await writeFile(
    path,
    new Uint8Array(
      parquetWriteBuffer({
        columnData: [{ name: 'id', type: 'INT32', data: [1] }],
      }),
    ),
  );
  // The descriptors that this process holds, on Linux and on macOS.
  const descriptors = async () => (await readdir('/dev/fd')).length;
  const before = await descriptors();

  await assert.rejects(openParquet(text), NotParquetError);
  assert.equal(await descriptors(), before, 'after an open that is refused');

  await assert.rejects(openParquet(path, { signal: AbortSignal.abort() }), {
    name: 'AbortError',
  });
  assert.equal(await descriptors(), before, 'after an open that is stopped');

  {
    await using file = await openParquet(path);
    assert.equal(await descriptors(), before + 1, 'while the file is open');
    await assert.rejects(
      async () => file.rowGroups[0]?.rows({ signal: AbortSignal.abort() }),
      { name: 'AbortError' },
    );
    assert.deepEqual(await file.rowGroups[0]?.rows(), [[1]]);
  }
  assert.equal(await descriptors(), before, 'after the file is disposed');
});

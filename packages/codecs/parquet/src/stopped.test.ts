import assert from 'node:assert/strict';
import { createHook } from 'node:async_hooks';
import { writeFile } from 'node:fs/promises';
import { join } from 'node:path';

import { TemporaryFiles } from '@zukhruf/fs';
import { test } from '@zukhruf/parameterized-test';
import { parquetWriteBuffer } from 'hyparquet-writer';

import { openParquet } from './index.ts';

// The one test of this file, since the tests of a file share its process and
// run at the same time: another test would ask the file system between the
// counts.
//
// Breaks when a read whose signal is already aborted still fetches the bytes of
// the row group, which can be gigabytes.
test('a read that is stopped before it starts asks the file system for nothing', async () => {
  await using scratch = await new TemporaryFiles().directory('codec-parquet-');
  const path = join(scratch.path, 'orders.parquet');
  await writeFile(
    path,
    new Uint8Array(
      parquetWriteBuffer({
        columnData: [{ name: 'id', type: 'INT32', data: [1] }],
      }),
    ),
  );
  await using file = await openParquet(path);
  // The requests of node:fs/promises to the file system.
  let requests = 0;
  const hook = createHook({
    init(_id, type) {
      if (type === 'FSREQPROMISE') requests += 1;
    },
  }).enable();
  try {
    await assert.rejects(
      async () => file.rowGroups[0]?.rows({ signal: AbortSignal.abort() }),
      { name: 'AbortError' },
    );
    assert.equal(requests, 0);

    assert.deepEqual(await file.rowGroups[0]?.rows(), [[1]]);
    assert.equal(requests, 1, 'a read that is not stopped');
  } finally {
    hook.disable();
  }
});

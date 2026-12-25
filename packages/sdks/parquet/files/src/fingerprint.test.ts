import assert from 'node:assert/strict';
import { copyFile, utimes, writeFile } from 'node:fs/promises';
import { join } from 'node:path';

import { TemporaryFiles } from '@zukhruf/fs';
import { test } from '@zukhruf/parameterized-test';
import { parquetWriteBuffer } from 'hyparquet-writer';

import { ParquetFolder } from './index.ts';

interface Written {
  readonly ids?: readonly number[];
  // The metadata of the writer, which only the footer has.
  readonly batch?: string;
  // Bytes between the rows and the footer, which nothing in the footer counts.
  readonly padding?: number;
  // Seconds since 1970.
  readonly time?: number;
}

// Writes the one file of the folder, and gives the size of it.
async function write(
  root: string,
  { ids = [1], batch = 'a', padding = 0, time = 1_700_000_000 }: Written,
): Promise<number> {
  const path = join(root, 'orders.parquet');
  const file = Buffer.from(
    parquetWriteBuffer({
      columnData: [{ name: 'id', type: 'INT32', data: [...ids] }],
      codec: 'UNCOMPRESSED',
      kvMetadata: [{ key: 'batch', value: batch }],
    }),
  );
  // The file ends with the footer, its length in 4 bytes, and PAR1.
  const footer = file.length - 8 - file.readUInt32LE(file.length - 8);
  const bytes = Buffer.concat([
    file.subarray(0, footer),
    Buffer.alloc(padding),
    file.subarray(footer),
  ]);
  await writeFile(path, bytes);
  await utimes(path, time, time);
  return bytes.length;
}

async function fingerprint(root: string): Promise<string> {
  const { files } = await new ParquetFolder({ root, globs: ['**'] }).list();
  const [file] = files;
  assert.ok(file);
  await using opened = await file.open();
  return opened.fingerprint;
}

const directory = () => new TemporaryFiles().directory('sdk-parquet-files-');

// Breaks when each pass loads every file again.
test('a file that nothing wrote keeps its fingerprint', async () => {
  await using folder = await directory();
  await write(folder.path, {});

  assert.equal(await fingerprint(folder.path), await fingerprint(folder.path));
});

// Breaks when a copy of the folder to another disk loads every file again.
test('a copy that keeps the time has the fingerprint of the file', async () => {
  await using folder = await directory();
  await using other = await directory();
  await write(folder.path, {});
  const copy = join(other.path, 'orders.parquet');
  await copyFile(join(folder.path, 'orders.parquet'), copy);
  await utimes(copy, 1_700_000_000, 1_700_000_000);

  assert.equal(await fingerprint(other.path), await fingerprint(folder.path));
});

// Breaks when a rewrite of the file keeps its old rows.
void test.each(
  [
    ['size', { padding: 1 }, false],
    ['modification time', { time: 1_600_000_000 }, true],
    // Two writes in one second.
    ['fraction of its time', { time: 1_700_000_000.5 }, true],
    ['footer', { batch: 'b' }, true],
  ] as const,
  ([part, rewrite, sameSize]) =>
    test(`another ${part} gives another fingerprint`, async () => {
      await using folder = await directory();
      const size = await write(folder.path, {});
      const before = await fingerprint(folder.path);

      assert.equal((await write(folder.path, rewrite)) === size, sameSize);

      assert.notEqual(await fingerprint(folder.path), before);
    }),
);

// The limit that the comment of the fingerprint states, with the statistics that
// a writer gives by default: they have only 1 and 9. Breaks when the limit is no
// longer there, so that the comment is wrong.
test('limit: a rewrite that keeps the size and the time, and changes a value that is not the smallest or the largest, keeps the fingerprint', async () => {
  await using folder = await directory();
  const size = await write(folder.path, { ids: [1, 5, 9] });
  const before = await fingerprint(folder.path);

  assert.equal(await write(folder.path, { ids: [1, 6, 9] }), size);

  assert.equal(await fingerprint(folder.path), before);
});

// Breaks when a source cannot see that the file it opens is not the one whose
// columns it was given.
test('the columns of a file come with its fingerprint, which a file that is replaced after them does not have', async () => {
  await using folder = await directory();
  await write(folder.path, {});
  const listing = await new ParquetFolder({
    root: folder.path,
    globs: ['**'],
  }).list();

  const { byFile } = await listing.columns();
  const before = await fingerprint(folder.path);
  await write(folder.path, { batch: 'b' });

  const given = byFile.get('orders.parquet')?.fingerprint;
  assert.equal(given, before);
  assert.notEqual(given, await fingerprint(folder.path));
});

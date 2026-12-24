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
  readonly statistics?: boolean;
  // Bytes between the rows and the footer, which nothing in the footer counts.
  readonly padding?: number;
  // Seconds since 1970.
  readonly time?: number;
}

// Writes the one file of the folder, and gives the size of it.
async function write(
  root: string,
  {
    ids = [1],
    batch = 'a',
    statistics = true,
    padding = 0,
    time = 1_700_000_000,
  }: Written,
): Promise<number> {
  const path = join(root, 'orders.parquet');
  const file = Buffer.from(
    parquetWriteBuffer({
      columnData: [{ name: 'id', type: 'INT32', data: [...ids] }],
      codec: 'UNCOMPRESSED',
      statistics,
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

// The limit that the comment of the fingerprint states. Breaks when it is no
// longer there, so that the comment is wrong.
test('the fingerprint does not see other rows of the same size, time and footer', async () => {
  await using folder = await directory();
  await write(folder.path, { ids: [1], statistics: false });
  const before = await fingerprint(folder.path);

  await write(folder.path, { ids: [2], statistics: false });

  assert.equal(await fingerprint(folder.path), before);
});

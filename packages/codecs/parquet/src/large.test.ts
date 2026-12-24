import assert from 'node:assert/strict';
import { open } from 'node:fs/promises';
import { join } from 'node:path';

import { TemporaryFiles } from '@zukhruf/fs';
import { test } from '@zukhruf/parameterized-test';
import { ByteWriter, ParquetWriter } from 'hyparquet-writer';
// No public API of hyparquet-writer writes a page that it does not hold in
// memory.
import { serializeTCompactProtocol } from 'hyparquet-writer/src/thrift.js';

import { ParquetValueError, openParquet } from './index.ts';

// Writes a file of one column in one row group, with one value in each page. A
// page is the bytes given and zeros up to its length, which are a hole in the
// file: it takes no space on the disk.
async function writeSparse(
  path: string,
  type: 'INT32' | 'STRING',
  pages: readonly { readonly start: Uint8Array; readonly length: number }[],
): Promise<void> {
  await using handle = await open(path, 'w');
  await handle.write('PAR1', 0);
  let at = 4;
  for (const { start, length } of pages) {
    const page = new ByteWriter();
    // PageHeader of a DATA_PAGE: one value in PLAIN, with levels in RLE.
    serializeTCompactProtocol(page, {
      field_1: 0,
      field_2: length,
      field_3: length,
      field_5: { field_1: 1, field_2: 0, field_3: 3, field_4: 3 },
    });
    const header = page.offset;
    page.appendBytes(start);
    await handle.write(page.getBytes(), 0, page.offset, at);
    at += header + length;
  }

  // A small file of the same rows gives the footer.
  const small = new ByteWriter();
  const writer = new ParquetWriter({
    writer: small,
    schema: [
      { name: 'root', num_children: 1 },
      type === 'INT32'
        ? { name: 'x', type, repetition_type: 'REQUIRED' }
        : {
            name: 'x',
            type: 'BYTE_ARRAY',
            converted_type: 'UTF8',
            repetition_type: 'REQUIRED',
          },
    ],
    codec: 'UNCOMPRESSED',
    statistics: false,
    offsetIndex: false,
  });
  await writer.write({
    columnData: [
      { name: 'x', data: pages.map(() => (type === 'INT32' ? 0 : '')) },
    ],
  });
  for (const { columns } of writer.row_groups)
    for (const { meta_data } of columns)
      Object.assign(meta_data ?? {}, {
        data_page_offset: 4n,
        dictionary_page_offset: undefined,
        total_compressed_size: BigInt(at - 4),
        total_uncompressed_size: BigInt(at - 4),
      });
  const { offset: end } = small;
  await writer.finish();
  const footer = small.getBytes().subarray(end);
  await handle.write(footer, 0, footer.length, at);
}

// Breaks when a chunk is asked for in one read, which Node refuses from 2 GiB,
// or when a later read of it lands at the wrong place: the last value is past
// 2 GiB.
test('a column chunk of more than 2 GiB gives its rows', async () => {
  await using scratch = await new TemporaryFiles().directory('codec-parquet-');
  const path = join(scratch.path, 'large.parquet');
  await writeSparse(path, 'INT32', [
    { start: Uint8Array.of(1, 0, 0, 0), length: 1_500_000_000 },
    { start: Uint8Array.of(2, 0, 0, 0), length: 700_000_000 },
    { start: Uint8Array.of(3, 0, 0, 0), length: 4 },
  ]);
  await using file = await openParquet(path);

  assert.deepEqual(await file.rowGroups[0]?.rows(), [[1], [2], [3]]);
});

// Breaks when a whole file is called damaged, since a string of JavaScript is
// shorter than a text of Parquet can be.
test('a text that is longer than a string can be is an error that names its row', async () => {
  await using scratch = await new TemporaryFiles().directory('codec-parquet-');
  const path = join(scratch.path, 'text.parquet');
  const length = 540_000_000;
  const start = new Uint8Array(4);
  new DataView(start.buffer).setUint32(0, length, true);
  await writeSparse(path, 'STRING', [
    { start: Uint8Array.of(1, 0, 0, 0, 0x61), length: 5 },
    { start, length: 4 + length },
  ]);
  await using file = await openParquet(path);

  await assert.rejects(
    async () => file.rowGroups[0]?.rows(),
    (error) => {
      assert.ok(error instanceof ParquetValueError);
      assert.equal(error.row, 1);
      assert.match(error.message, /longer than a string can be/);
      return true;
    },
  );
});

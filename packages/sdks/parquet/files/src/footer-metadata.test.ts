import assert from 'node:assert/strict';

import { TemporaryFiles } from '@zukhruf/fs';
import { test } from '@zukhruf/parameterized-test';
import { type KeyValue, parquetWriteBuffer } from 'hyparquet-writer';

import { ParquetFolder } from './index.ts';

const file = (kvMetadata?: KeyValue[]) =>
  new Uint8Array(
    parquetWriteBuffer({
      columnData: [{ name: 'id', type: 'INT32', data: [1] }],
      ...(kvMetadata === undefined ? {} : { kvMetadata }),
    }),
  );

// Breaks when the description that a writer such as GeoParquet puts in a footer
// is lost, goes to another file, or loses a key that repeats.
test('columns gives the key-value metadata of the footer of each file', async () => {
  await using folder = await new TemporaryFiles().directory(
    'sdk-parquet-files-',
    {
      files: {
        'a.parquet': file([
          { key: 'geo', value: '{"version":"1.1.0"}' },
          { key: 'note', value: 'one' },
          { key: 'note', value: 'two' },
        ]),
        'b.parquet': file([{ key: 'geo' }]),
        'c.parquet': file(),
      },
    },
  );
  const listing = await new ParquetFolder({
    root: folder.path,
    globs: ['*.parquet'],
  }).list();

  const { byFile } = await listing.columns();

  assert.deepEqual(
    [...byFile].map(([id, { keyValueMetadata }]) => [id, keyValueMetadata]),
    [
      [
        'a.parquet',
        [
          { key: 'geo', value: '{"version":"1.1.0"}' },
          { key: 'note', value: 'one' },
          { key: 'note', value: 'two' },
        ],
      ],
      ['b.parquet', [{ key: 'geo', value: null }]],
      ['c.parquet', []],
    ],
  );
});

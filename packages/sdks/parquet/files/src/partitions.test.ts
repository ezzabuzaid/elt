import assert from 'node:assert/strict';
import { join } from 'node:path';

import { TemporaryFiles } from '@zukhruf/fs';
import { test } from '@zukhruf/parameterized-test';
import { DuckDB } from '@zukhruf/testing/duckdb';
import { parquetWriteBuffer } from 'hyparquet-writer';

import { ParquetFolder, type ParquetListing } from './index.ts';

const file = (...columns: readonly string[]) =>
  new Uint8Array(
    parquetWriteBuffer({
      columnData: columns.map((name) => ({ name, type: 'INT32', data: [1] })),
    }),
  );

const directory = (files: Record<string, Uint8Array> = {}) =>
  new TemporaryFiles().directory('sdk-parquet-files-', { files });

const list = (root: string): Promise<ParquetListing> =>
  new ParquetFolder({ root, globs: ['**/*.parquet'] }).list();

// The keys of each file with their values, in the order of its path.
const partitions = ({ files }: ParquetListing) =>
  files.map(({ partition }) => [...partition]);

// Breaks when the columns that a partitioned export has only in its folder names
// are lost, when 01 becomes 1, when a null becomes a text, or when a character
// that the writer escaped stays escaped.
test('the folders that DuckDB partitions by give the keys, and each file its values as the texts that were written', async () => {
  await using folder = await directory();
  const root = join(folder.path, 'export');
  await using database = await new DuckDB().database();
  await database.connection.run(
    `COPY (
      SELECT * FROM (VALUES
        (1, 2024, '01', 'a=b/c 100% é'),
        (2, 2024, '02', ''),
        (3, 2025, '01', NULL)
      ) AS rows(id, year, m, "the city")
    ) TO '${root}' (FORMAT parquet, PARTITION_BY (year, m, "the city"))`,
  );

  const listing = await list(root);

  assert.deepEqual(listing.partitionKeys, ['year', 'm', 'the city']);
  assert.deepEqual(partitions(listing), [
    [
      ['year', '2024'],
      ['m', '01'],
      ['the city', 'a=b/c 100% é'],
    ],
    [
      ['year', '2024'],
      ['m', '02'],
      ['the city', ''],
    ],
    [
      ['year', '2025'],
      ['m', '01'],
      ['the city', null],
    ],
  ]);
  const { merged, clashes } = await listing.columns();
  assert.deepEqual(
    merged.map(({ name }) => name),
    ['id'],
  );
  assert.deepEqual(clashes, []);
});

// Breaks when a value is cut at a second `=`, which some writers do not escape,
// or when a % that escapes nothing fails the listing.
test('a value is all that is after the first =, and a % that escapes nothing stays', async () => {
  await using folder = await directory({
    'k=100%/x.parquet': file('id'),
    'k=%FF/x.parquet': file('id'),
    'k=a=b/x.parquet': file('id'),
  });

  const listing = await list(folder.path);

  assert.deepEqual(listing.partitionKeys, ['k']);
  assert.deepEqual(partitions(listing), [
    [['k', '%FF']],
    [['k', '100%']],
    [['k', 'a=b']],
  ]);
});

// Breaks when a file gets no value for a key that others have, or when a folder
// that only looks like a partition gives a column.
void test.each<[string, readonly [string, ...string[]]]>(
  [
    ['one file lies outside the partition folders', ['k=1/x', 'x']],
    ['the files have other keys', ['k=1/x', 'other=1/x']],
    ['the files have the keys in another order', ['a=1/b=1/x', 'b=1/a=1/x']],
    ['a path has a key twice', ['k=1/k=2/x']],
    ['a folder has no key', ['=1/x']],
    ['only the name of a file has a =', ['k=1']],
  ],
  ([name, paths]) =>
    test(`a set is not partitioned when ${name}`, async () => {
      await using folder = await directory(
        Object.fromEntries(
          paths.map((path) => [`${path}.parquet`, file('id')]),
        ),
      );

      const listing = await list(folder.path);

      assert.equal(listing.files.length, paths.length);
      assert.deepEqual(listing.partitionKeys, []);
      assert.deepEqual(
        partitions(listing),
        paths.map(() => []),
      );
    }),
);

// Breaks when a caller cannot see that a row has two values for one name, or
// when names that differ by case are one.
test('a partition key that a file has as a column too is a clash', async () => {
  await using folder = await directory({
    'year=2024/m=01/x.parquet': file('id', 'M'),
    'year=2025/m=01/x.parquet': file('id', 'year'),
  });
  const listing = await list(folder.path);

  const { merged, clashes } = await listing.columns();

  assert.deepEqual(clashes, ['year']);
  assert.deepEqual(
    merged.map(({ name }) => name),
    ['id', 'M', 'year'],
  );
  assert.deepEqual(partitions(listing), [
    [
      ['year', '2024'],
      ['m', '01'],
    ],
    [
      ['year', '2025'],
      ['m', '01'],
    ],
  ]);
});

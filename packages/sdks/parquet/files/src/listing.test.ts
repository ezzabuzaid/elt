import assert from 'node:assert/strict';
import { chmod, mkdir, rename, rm, symlink, writeFile } from 'node:fs/promises';
import { join } from 'node:path';

import { TemporaryFiles } from '@zukhruf/fs';
import { test } from '@zukhruf/parameterized-test';
import { parquetWriteBuffer } from 'hyparquet-writer';

import { NotParquetError } from '@eltjs/codec-parquet';

import { ParquetFolder, ParquetFolderUnavailableError } from './index.ts';

const orders = new Uint8Array(
  parquetWriteBuffer({
    columnData: [{ name: 'id', type: 'INT32', data: [1, 2] }],
  }),
);

const directory = (files: Record<string, string | Uint8Array> = {}) =>
  new TemporaryFiles().directory('sdk-parquet-files-', { files });

async function listed(
  root: string,
  ...globs: readonly [string, ...string[]]
): Promise<string[]> {
  const { files } = await new ParquetFolder({ root, globs }).list();
  return files.map(({ path }) => path);
}

// Breaks when the files come in the order of the globs, of a walk or of UTF-16,
// each of which moves a column of the merged ones.
test('the files come in the byte order of their paths', async () => {
  const paths = [
    'Z.parquet',
    'a-b.parquet',
    'a.parquet',
    'a/b.parquet',
    'a/c/d.parquet',
    'b.parquet',
    '\u{ff61}.parquet',
    '\u{10000}.parquet',
  ];
  await using folder = await directory(
    Object.fromEntries(paths.toReversed().map((path) => [path, 'x'])),
  );

  assert.deepEqual(
    await listed(folder.path, 'b.parquet', '**/*.parquet'),
    paths,
  );
});

// Breaks when a file is read, and so loaded, once for each glob.
test('a file that two globs match is listed once', async () => {
  await using folder = await directory({
    'data/train-0.parquet': 'x',
    'data/test-0.parquet': 'x',
  });

  assert.deepEqual(
    await listed(folder.path, 'data/*.parquet', '**/train-*.parquet'),
    ['data/test-0.parquet', 'data/train-0.parquet'],
  );
});

// Breaks when a glob takes more than it says, or a folder is opened as a file.
test('a folder that a glob matches and a file that none matches are left out', async () => {
  await using folder = await directory({
    'orders.parquet/part-0.parquet': 'x',
    'README.md': 'x',
    'a.parquet': 'x',
  });

  assert.deepEqual(await listed(folder.path, '*.parquet'), ['a.parquet']);
  assert.deepEqual(await listed(folder.path, '**'), [
    'README.md',
    'a.parquet',
    'orders.parquet/part-0.parquet',
  ]);
});

// Breaks when a link is left out: a folder that `hf download` makes has nothing
// else, so its table would be empty.
void test.each<readonly [string, ...string[]]>(
  [['**/*.parquet'], ['data/*.parquet', 'more/*.parquet'], ['*/*.parquet']],
  (globs) =>
    test(`${globs.join(' and ')} follow a link to a file and a link to a folder, whose files are read`, async () => {
      await using scratch = await directory({
        'blobs/4f1c': orders,
        'disk/part-0.parquet': orders,
      });
      const root = join(scratch.path, 'snapshot');
      await mkdir(join(root, 'data'), { recursive: true });
      await symlink('../../blobs/4f1c', join(root, 'data', 'train.parquet'));
      await symlink(join(scratch.path, 'disk'), join(root, 'more'));

      const { files } = await new ParquetFolder({ root, globs }).list();

      assert.deepEqual(
        files.map(({ path }) => path),
        ['data/train.parquet', 'more/part-0.parquet'],
      );
      const rows: number[] = [];
      for (const file of files) {
        await using opened = await file.open();
        rows.push(opened.parquet.rowCount);
      }
      assert.deepEqual(rows, [2, 2]);
    }),
);

// Breaks when a listing goes round a loop until the path is too long.
test('a link to a folder that holds it ends the listing', async () => {
  await using folder = await directory({ 'data/a.parquet': 'x' });
  await symlink('..', join(folder.path, 'data', 'up'));

  assert.deepEqual(await listed(folder.path, '**/*.parquet'), [
    'data/a.parquet',
  ]);
});

// Breaks when the files of a disk that is not mounted are taken for deleted.
void test.each(
  ['**/*.parquet', 'train/*.parquet', '*/*.parquet', 'train/2024/*.parquet'],
  (pattern) =>
    test(`a link to a folder that is not there fails the listing of ${pattern}`, async () => {
      await using folder = await directory({ 'a.parquet': 'x' });
      await symlink('/no/such/disk', join(folder.path, 'train'));

      await assert.rejects(listed(folder.path, pattern), (error) => {
        assert.ok(error instanceof ParquetFolderUnavailableError);
        assert.equal(error.root, folder.path);
        assert.match(error.message, /"train"/);
        return true;
      });
    }),
);

// Breaks when a link that no glob reaches stops the source.
test('a link that leads to nothing and that no glob reaches is no failure', async () => {
  await using folder = await directory({ 'a.parquet': 'x' });
  await symlink('/no/such/disk', join(folder.path, 'notes'));

  assert.deepEqual(await listed(folder.path, '*.parquet'), ['a.parquet']);
});

// Breaks when a folder of the globs that no export made yet is a failure.
test('a folder of a glob that is not there has no files', async () => {
  await using folder = await directory({ 'a.parquet': 'x' });

  assert.deepEqual(await listed(folder.path, 'train/*.parquet'), []);
});

// Breaks when a root that cannot be read is an empty one, whose rows a caller
// deletes.
void test.each(
  [
    ['is missing', 'gone'],
    ['is a file', 'a.parquet'],
    ['is a link that leads to nothing', 'link'],
  ] as const,
  ([name, path]) =>
    test(`a root that ${name} is unavailable`, async () => {
      await using folder = await directory({ 'a.parquet': 'x' });
      await symlink('/no/such/disk', join(folder.path, 'link'));
      const root = join(folder.path, path);

      await assert.rejects(listed(root, '**'), (error) => {
        assert.ok(error instanceof ParquetFolderUnavailableError);
        assert.equal(error.root, root);
        return true;
      });
    }),
);

test(
  'a root that this process may not read is unavailable',
  {
    // The mode of a folder denies nothing to root.
    skip: process.getuid?.() === 0 && 'root reads every folder',
  },
  async () => {
    await using scratch = await directory({ 'export/a.parquet': 'x' });
    const root = join(scratch.path, 'export');
    await using denied = await deniedFolder(root);

    await assert.rejects(listed(denied.path, '**'), (error) => {
      assert.ok(error instanceof ParquetFolderUnavailableError);
      assert.equal(error.root, root);
      return true;
    });
  },
);

// A folder below the root that cannot be read is a failure too, and no folder
// without files.
test(
  'a folder below the root that this process may not read fails the listing',
  { skip: process.getuid?.() === 0 && 'root reads every folder' },
  async () => {
    await using folder = await directory({
      'a.parquet': 'x',
      'secret/b.parquet': 'x',
    });
    await using _denied = await deniedFolder(join(folder.path, 'secret'));

    await assert.rejects(listed(folder.path, '**/*.parquet'), {
      code: 'EACCES',
    });
  },
);

// Breaks when an empty mount point cannot be told from a folder whose files were
// deleted.
test('the identity is that of the folder, and not of its files or its path', async () => {
  await using scratch = await directory({ 'export/a.parquet': 'x' });
  const root = join(scratch.path, 'export');
  const folder = new ParquetFolder({ root, globs: ['**'] });
  const before = await folder.list();

  await rm(join(root, 'a.parquet'));
  const emptied = await folder.list();
  assert.deepEqual(emptied.files, []);
  assert.equal(emptied.identity, before.identity);

  await rename(root, join(scratch.path, 'unmounted'));
  await mkdir(root);
  const replaced = await folder.list();
  assert.deepEqual(replaced.files, []);
  assert.notEqual(replaced.identity, before.identity);
});

// Breaks when a path that depends on the folder of the process is taken.
test('a root that is not absolute is refused', () => {
  assert.throws(
    () => new ParquetFolder({ root: 'export', globs: ['**'] }),
    TypeError,
  );
});

// Breaks when a caller cannot tell a file that went away, which a new listing
// heals, from one that is damaged.
test('a file that went away after the listing, and one that is not Parquet, keep their own errors', async () => {
  await using folder = await directory({ 'a.parquet': orders, 'b.csv': 'id' });
  const listing = await new ParquetFolder({
    root: folder.path,
    globs: ['**'],
  }).list();
  await rm(join(folder.path, 'a.parquet'));

  const [gone, text] = listing.files;
  await assert.rejects(async () => gone?.open(), { code: 'ENOENT' });
  await assert.rejects(async () => text?.open(), NotParquetError);
  await assert.rejects(listing.columns(), { code: 'ENOENT' });

  await writeFile(join(folder.path, 'a.parquet'), orders);
  await assert.rejects(listing.columns(), NotParquetError);
});

// A folder that this process may not read until it is disposed.
async function deniedFolder(
  path: string,
): Promise<AsyncDisposable & { path: string }> {
  await chmod(path, 0o000);
  return { path, [Symbol.asyncDispose]: () => chmod(path, 0o700) };
}

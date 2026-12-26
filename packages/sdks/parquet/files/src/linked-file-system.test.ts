import assert from 'node:assert/strict';
import { once } from 'node:events';
import { mkdir, rename, rm, symlink, writeFile } from 'node:fs/promises';
import { createServer } from 'node:net';
import { join } from 'node:path';

import { TemporaryFiles } from '@zukhruf/fs';
import { test } from '@zukhruf/parameterized-test';

import {
  LinkedFileSystem,
  type LinkedWalk,
  MissingListedFileError,
  ParquetFolderUnavailableError,
} from './index.ts';

const directory = (files: Record<string, string>) =>
  new TemporaryFiles().directory('sdk-parquet-files-', { files });

const names = async (walk: LinkedWalk) =>
  (await walk.readDir('.')).map(({ name }) => name);

// Puts an empty folder in the place of the one at the path, as the mount point of
// a disk that went away is.
async function replace(path: string): Promise<void> {
  await rename(path, `${path}-away`);
  await mkdir(path);
}

// Each folder that can go away in a listing of `root`, by its path in the
// directory: `root/train` is a link to `disk`.
const replaced: [string, string, RegExp][] = [
  ['the root', 'root', /another folder took its place/],
  [
    'the folder that a link leads to',
    'disk',
    /another folder took the place of "train"/,
  ],
];

// Breaks when a caller that keeps the object gets the answers of its first
// listing again: it finds a file that was deleted, and misses a new one.
test('each listing of one object sees the folder as it is then', async () => {
  await using folder = await directory({ 'a.parquet': 'x' });
  const fileSystem = new LinkedFileSystem(folder.path, undefined);

  const before = await fileSystem.atOneMoment(names);
  await rm(join(folder.path, 'a.parquet'));
  await writeFile(join(folder.path, 'b.parquet'), 'x');
  const after = await fileSystem.atOneMoment(names);

  assert.deepEqual(before.found, ['a.parquet']);
  assert.deepEqual(after.found, ['b.parquet']);
  assert.equal(after.identity, before.identity);
});

// Breaks when a caller that reads only files leaves out a linked one, or opens a
// link that leads back to the folder it is in, a socket or a device.
test('each entry that is no folder tells its type, a link to a file as a file', async () => {
  await using folder = await directory({ 'a.parquet': 'x' });
  await symlink('a.parquet', join(folder.path, 'b.parquet'));
  await symlink('.', join(folder.path, 'loop'));
  await symlink('/dev/null', join(folder.path, 'null'));
  await using server = createServer();
  server.listen(join(folder.path, 'socket'));
  await once(server, 'listening');

  const { found } = await new LinkedFileSystem(
    folder.path,
    undefined,
  ).atOneMoment((walk) => walk.readDir('.'));

  assert.deepEqual(found, [
    { name: 'a.parquet', isDirectory: false, type: 'file' },
    { name: 'b.parquet', isDirectory: false, type: 'file' },
    { name: 'loop', isDirectory: false, type: 'symlink' },
    { name: 'null', isDirectory: false, type: 'other' },
    { name: 'socket', isDirectory: false, type: 'other' },
  ]);
});

// Breaks when a root that ParquetFolder refuses can be listed without it.
void test.each(
  [
    ['is not absolute', 'export'],
    ['has a .. part', '/exports/link/..'],
  ] as const,
  ([name, root]) =>
    test(`a file system refuses a root that ${name}`, () => {
      assert.throws(() => new LinkedFileSystem(root, undefined), TypeError);
    }),
);

// Breaks when the files that a disk took with it are missing from a listing that
// gives no error: a caller deletes their rows.
void test.each(replaced, ([name, path, reason]) =>
  test(`a listing fails when another folder took the place of ${name} during it`, async () => {
    await using scratch = await directory({
      'root/a.parquet': 'x',
      'disk/b.parquet': 'x',
    });
    const root = join(scratch.path, 'root');
    await symlink('../disk', join(root, 'train'));

    await assert.rejects(
      new LinkedFileSystem(root, undefined).atOneMoment(async (walk) => {
        await walk.readDir('train');
        await replace(join(scratch.path, path));
      }),
      (error) => {
        assert.ok(error instanceof ParquetFolderUnavailableError);
        assert.equal(error.root, root);
        assert.match(error.message, reason);
        return true;
      },
    );
  }),
);

// Breaks when only the folders that a link attaches are checked: the listing of the
// empty folder has no file and gives no error, and a caller deletes every row.
test('a listing fails when an empty folder took the place of a root with no link during it', async () => {
  await using scratch = await directory({ 'root/a.parquet': 'x' });
  const root = join(scratch.path, 'root');

  await assert.rejects(
    new LinkedFileSystem(root, undefined).atOneMoment(async (walk) => {
      await replace(root);
      return names(walk);
    }),
    ParquetFolderUnavailableError,
  );
});

// Breaks when a caller that waits for a listed file waits for a disk that went
// away: the read finds no file in the empty folder.
void test.each(replaced, ([name, path, reason]) =>
  test(`a listed file that went away with ${name} is not reported as the only thing missing`, async () => {
    await using scratch = await directory({
      'root/a.parquet': 'x',
      'disk/b.parquet': 'x',
    });
    const root = join(scratch.path, 'root');
    await symlink('../disk', join(root, 'train'));

    await assert.rejects(
      new LinkedFileSystem(root, undefined).atOneMoment(async (walk) => {
        await walk.readDir('train');
        await replace(join(scratch.path, path));
        assert.equal(await walk.isFile('train/b.parquet'), false);
        throw new MissingListedFileError(root, 'it has no file');
      }),
      (error) => {
        assert.ok(error instanceof ParquetFolderUnavailableError);
        assert.ok(!(error instanceof MissingListedFileError));
        assert.match(error.message, reason);
        return true;
      },
    );
  }),
);

// Breaks when the checks of the folders hide why a read failed.
test('a read that fails in a folder that stayed gives its own error', async () => {
  await using folder = await directory({ 'a.parquet': 'x' });
  const failure = new MissingListedFileError(folder.path, 'it has no file');

  await assert.rejects(
    new LinkedFileSystem(folder.path, undefined).atOneMoment(async (walk) => {
      await walk.readDir('.');
      throw failure;
    }),
    (error) => error === failure,
  );
});

import assert from 'node:assert/strict';
import { spawn, spawnSync } from 'node:child_process';
import { once } from 'node:events';
import { mkdir, stat, symlink, writeFile } from 'node:fs/promises';
import { join } from 'node:path';

import { TemporaryFiles } from '@zukhruf/fs';
import { test } from '@zukhruf/parameterized-test';

import { ParquetFolder } from './index.ts';

// A disk that a test mounts at a path in the directory of its Mounts.
interface Disk {
  mount(at: string): void;
  unmount(at: string): void;
}

// Mounts disks in one directory: mounts of a user namespace, which needs no root
// and ends with its process.
interface Mounts extends AsyncDisposable {
  // The directory, as this process sees it with the disks in it.
  readonly path: string;
  // Makes a tmpfs in the folder of that name in the directory.
  disk(name: string): Disk;
}

// Mounts nothing itself: a mount that fails must find the process in the hands
// of the test, which ends it.
async function openMounts(directory: string): Promise<Mounts> {
  const holder = spawn(
    'unshare',
    ['-Urm', 'sh', '-c', 'echo ready && exec cat'],
    { stdio: ['pipe', 'pipe', 'inherit'] },
  );
  const answered: unknown[] = await Promise.race([
    once(holder.stdout, 'data'),
    once(holder, 'exit'),
  ]);
  assert.equal(String(answered[0]), 'ready\n');
  const enter = (...command: readonly string[]) => {
    const { status, stderr, error } = spawnSync(
      'nsenter',
      [
        ...['--target', String(holder.pid)],
        ...['--user', '--mount', '--preserve-credentials', '--'],
        ...command,
      ],
      { encoding: 'utf8' },
    );
    assert.equal(status, 0, error?.message ?? stderr);
  };
  return {
    path: `/proc/${String(holder.pid)}/root${directory}`,
    disk: (name) => {
      const storage = join(directory, name);
      enter('mount', '-t', 'tmpfs', 'none', storage);
      return {
        mount: (at) => enter('mount', '--bind', storage, join(directory, at)),
        unmount: (at) => enter('umount', join(directory, at)),
      };
    },
    [Symbol.asyncDispose]: async () => {
      const ended = once(holder, 'exit');
      holder.kill();
      await ended;
    },
  };
}

const mountable = {
  skip:
    spawnSync('unshare', ['-Urm', 'mount', '-t', 'tmpfs', 'none', '/tmp'])
      .status !== 0 && 'it needs a mount in a user namespace of Linux',
};

// Breaks when a caller cannot tell the files of a disk that went away from
// deleted ones: the root is the same, and an empty folder is in the place of the
// disk.
void test.each(
  [
    ['at a folder below the root', 'root/data/train', 'device'],
    ['at a folder that a link leads to', 'point', 'link'],
  ] as const,
  ([name, point, by]) =>
    test(
      `a disk ${name} has another identity in the listing while it is away`,
      mountable,
      async () => {
        await using scratch = await new TemporaryFiles().directory(
          'sdk-parquet-files-',
          { files: { 'root/a.parquet': 'x' } },
        );
        for (const folder of ['disk', 'point', 'root/data'])
          await mkdir(join(scratch.path, folder));
        if (point === 'point')
          await symlink('../../point', join(scratch.path, 'root/data/train'));
        else await mkdir(join(scratch.path, point));
        await using mounts = await openMounts(scratch.path);
        const disk = mounts.disk('disk');
        await writeFile(join(mounts.path, 'disk', 'b.parquet'), 'x');
        const folder = new ParquetFolder({
          root: join(mounts.path, 'root'),
          globs: ['**/*.parquet'],
        });

        disk.mount(point);
        const mounted = await folder.list();
        disk.unmount(point);
        const away = await folder.list();
        disk.mount(point);
        const back = await folder.list();

        assert.deepEqual(
          [mounted, away, back].map(({ files }) =>
            files.map(({ path }) => path),
          ),
          [
            ['a.parquet', 'data/train/b.parquet'],
            ['a.parquet'],
            ['a.parquet', 'data/train/b.parquet'],
          ],
        );
        assert.deepEqual(
          [...mounted.attachedFolders].map(([path, folder]) => [
            path,
            folder.by,
          ]),
          [['data/train', by]],
        );
        assert.notEqual(
          away.attachedFolders.get('data/train')?.identity,
          mounted.attachedFolders.get('data/train')?.identity,
        );
        assert.deepEqual(back.attachedFolders, mounted.attachedFolders);
        assert.equal(away.identity, mounted.identity);
      },
    ),
);

// Breaks when the identity is only the inode: the folder of each tmpfs has the
// inode 1, as that of each APFS disk has 2.
test(
  'two disks at the root have two identities, also when their folders have one inode',
  mountable,
  async () => {
    await using scratch = await new TemporaryFiles().directory(
      'sdk-parquet-files-',
    );
    for (const folder of ['one', 'other', 'root'])
      await mkdir(join(scratch.path, folder));
    await using mounts = await openMounts(scratch.path);
    const first = mounts.disk('one');
    const second = mounts.disk('other');
    const root = join(mounts.path, 'root');
    const folder = new ParquetFolder({ root, globs: ['**'] });

    first.mount('root');
    const inode = (await stat(root)).ino;
    const one = await folder.list();
    first.unmount('root');
    second.mount('root');
    const other = await folder.list();

    assert.equal((await stat(root)).ino, inode);
    assert.notEqual(other.identity, one.identity);
  },
);

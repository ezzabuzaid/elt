import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { chmod, readFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';

import { TemporaryFiles, isErrno } from '@zukhruf/fs';

import { fileSystemFailureType } from './index.ts';

test(
  'a file that this process may not read is a configuration failure',
  {
    skip:
      (process.platform === 'win32' && 'Windows has no file modes') ||
      (process.getuid?.() === 0 && 'the system refuses root no file'),
  },
  async () => {
    // Arrange
    await using directory = await new TemporaryFiles().directory(
      'elt-failure-',
      { files: { denied: 'content' } },
    );
    const file = join(directory.path, 'denied');
    await chmod(file, 0o000);
    const error = await readFile(file).catch((failure: unknown) => failure);

    // Act
    const type = fileSystemFailureType(error);

    // Assert
    assert.ok(isErrno(error, 'EACCES'));
    assert.equal(type, 'config');
  },
);

test('an operation that the system does not permit is a configuration failure', () => {
  // Arrange
  // Made by hand: the system gives EPERM for a change of a file that another
  // user owns, or for a privacy denial of macOS, and a test can set up neither.
  const error = Object.assign(new Error('operation not permitted'), {
    code: 'EPERM',
  });

  // Act
  const type = fileSystemFailureType(error);

  // Assert
  assert.equal(type, 'config');
});

test(
  'a write on a read-only file system is a configuration failure',
  {
    skip:
      spawnSync('unshare', [
        '-Urm',
        'sh',
        '-c',
        'mount --bind -o ro "$0" "$0"',
        tmpdir(),
      ]).status !== 0 &&
      'it needs a read-only bind mount in a user namespace of Linux',
  },
  async () => {
    // Arrange
    await using directory = await new TemporaryFiles().directory(
      'elt-failure-',
      { files: { file: 'content' } },
    );
    // The mount is in a namespace of the child, which needs no root, and it
    // ends with the child. So the child makes the error and asks about it.
    const program = `
      import { open } from 'node:fs/promises';
      const { fileSystemFailureType } = await import(process.argv[1]);
      const error = await open(process.argv[2], 'r+').catch((e) => e);
      console.log(JSON.stringify([error.code, fileSystemFailureType(error)]));
    `;

    // Act
    const child = spawnSync(
      'unshare',
      [
        '-Urm',
        'sh',
        '-c',
        'mount --bind -o ro "$0" "$0" && exec "$@"',
        directory.path,
        process.execPath,
        '--input-type=module',
        '--eval',
        program,
        import.meta.resolve('./index.ts'),
        join(directory.path, 'file'),
      ],
      { encoding: 'utf8' },
    );

    // Assert
    assert.equal(child.stdout, '["EROFS","config"]\n', child.stderr);
  },
);

test('a file that is not there leaves the failure type to the caller', async () => {
  // Arrange
  await using directory = await new TemporaryFiles().directory('elt-failure-');
  const error = await readFile(join(directory.path, 'missing')).catch(
    (failure: unknown) => failure,
  );

  // Act
  const type = fileSystemFailureType(error);

  // Assert
  assert.ok(isErrno(error, 'ENOENT'));
  assert.equal(type, undefined);
});

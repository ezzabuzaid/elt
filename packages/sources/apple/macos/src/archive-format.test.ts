import assert from 'node:assert/strict';
import { copyFile, mkdir, symlink, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';

import { TemporaryFiles } from '@zukhruf/fs';
import { Command, ExitError } from '@zukhruf/process';

import { MacOSDocumentParser } from './macos-document-parser.ts';

// An archive of the files in folder, in the format its name's extension
// names, as bsdtar writes one.
async function archive(path: string, folder: string, ...names: string[]) {
  const run = await new Command(
    '/usr/bin/tar',
    ['-a', '-c', '-f', path, '-C', folder, ...names],
    { env: process.env, clock: globalThis },
  ).run();
  if (run.exitCode !== 0) throw new ExitError('tar', run);
}

test('an archive is read as the text of each file in it, an archive in it too, each under its path in the archive', async () => {
  await using scratch = await new TemporaryFiles().directory('macos-archive-');
  const inner = join(scratch.path, 'inner');
  await mkdir(inner);
  await writeFile(join(inner, 'deep.txt'), 'a hidden note');
  await archive(join(scratch.path, 'inner.zip'), inner, 'deep.txt');
  const outer = join(scratch.path, 'outer');
  await mkdir(join(outer, 'docs'), { recursive: true });
  await writeFile(join(outer, 'docs/budget.txt'), 'the quarterly budget');
  await writeFile(join(outer, 'blob.bin'), new Uint8Array([0, 1, 2, 3]));
  await copyFile(join(scratch.path, 'inner.zip'), join(outer, 'inner.zip'));
  await archive(
    join(scratch.path, 'outer.zip'),
    outer,
    'docs',
    'blob.bin',
    'inner.zip',
  );

  const text = await new MacOSDocumentParser().parse(
    join(scratch.path, 'outer.zip'),
  );

  assert.equal(
    text,
    'docs/budget.txt\nthe quarterly budget\n\ninner.zip/deep.txt\na hidden note',
  );
});

test('an archive whose files hold no text has no text', async () => {
  await using scratch = await new TemporaryFiles().directory('macos-archive-');
  await writeFile(join(scratch.path, 'blob.bin'), new Uint8Array([0, 1, 2]));
  await archive(join(scratch.path, 'blobs.zip'), scratch.path, 'blob.bin');

  assert.equal(
    await new MacOSDocumentParser().parse(join(scratch.path, 'blobs.zip')),
    null,
  );
});

test('a symbolic link in an archive is not followed out of the archive', async () => {
  await using scratch = await new TemporaryFiles().directory('macos-archive-');
  await writeFile(join(scratch.path, 'secret.txt'), 'a secret outside');
  const folder = join(scratch.path, 'folder');
  await mkdir(folder);
  await symlink(join(scratch.path, 'secret.txt'), join(folder, 'link.txt'));
  await archive(join(scratch.path, 'links.tar'), folder, 'link.txt');

  assert.equal(
    await new MacOSDocumentParser().parse(join(scratch.path, 'links.tar')),
    null,
  );
});

test('archives nested more than eight deep fail the file, naming the limit', async () => {
  await using scratch = await new TemporaryFiles().directory('macos-archive-');
  await writeFile(join(scratch.path, 'level0.txt'), 'the bottom');
  let inside = 'level0.txt';
  for (let level = 1; level <= 9; level += 1) {
    await archive(
      join(scratch.path, `level${level}.zip`),
      scratch.path,
      inside,
    );
    inside = `level${level}.zip`;
  }

  await assert.rejects(
    new MacOSDocumentParser().parse(join(scratch.path, 'level9.zip')),
    { message: 'level9.zip holds archives nested more than 8 deep.' },
  );
});

test('identityFor names an archive by the whole parser, whose formats read its files, and keeps a Word document with textutil', async () => {
  const parser = new MacOSDocumentParser();
  const zip = 'PK\u0003\u0004rest of the archive';
  const stored = (name: string) => ({
    name,
    head: async (length: number) =>
      new TextEncoder().encode(zip).subarray(0, length),
  });

  assert.deepEqual(
    {
      pkpass: await parser.identityFor(stored('pass.pkpass')),
      unnamed: await parser.identityFor(stored('pluginPayloadAttachment')),
      docx: await parser.identityFor(stored('letter.docx')),
    },
    { pkpass: parser.identity, unnamed: parser.identity, docx: 'text-v1' },
  );
});

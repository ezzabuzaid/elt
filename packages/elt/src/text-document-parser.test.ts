import assert from 'node:assert/strict';
import { truncate, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';

import { TemporaryFiles } from '@zukhruf/fs';

import { TextDocumentParser } from './index.ts';

const parser = new TextDocumentParser();

// A stored file as a storage gives it to identityFor.
function stored(name: string, bytes: Uint8Array) {
  return { name, head: async (length: number) => bytes.subarray(0, length) };
}

test('a note, a calendar invite, a CSV and a JSON file read as their text', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-text-');
  const files = {
    'note.md': '# Groceries\n\n- قهوة\n',
    'invite.ics': 'BEGIN:VCALENDAR\r\nEND:VCALENDAR\r\n',
    'costs.csv': 'item,cost\nrent,900\n',
    'pass.json': '{"gate":"B7"}',
  };
  const read: Record<string, string | null> = {};

  for (const [name, text] of Object.entries(files)) {
    await writeFile(join(scratch.path, name), text);
    read[name] = await parser.parse(join(scratch.path, name));
  }

  assert.deepEqual(read, files);
});

test('a file with no extension that holds UTF-8 text reads as its text, its byte order mark left out', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-text-');
  const path = join(scratch.path, 'attachment');
  await writeFile(path, '\uFEFFمرحبا\tworld\f\n');

  assert.equal(await parser.parse(path), 'مرحبا\tworld\f\n');
});

test('a file with a NUL or another control byte, or whose head is not UTF-8, has no text and no identity', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-text-');
  const files = {
    nul: Buffer.from('words\u0000more words'),
    escape: Buffer.from('words\u001bmore words'),
    latin1: Buffer.from('café', 'latin1'),
  };

  const read = await Promise.all(
    Object.entries(files).map(async ([name, bytes]) => {
      await writeFile(join(scratch.path, name), bytes);
      return {
        name,
        text: await parser.parse(join(scratch.path, name)),
        identity: await parser.identityFor(stored(name, bytes)),
      };
    }),
  );

  assert.deepEqual(read, [
    { name: 'nul', text: null, identity: null },
    { name: 'escape', text: null, identity: null },
    { name: 'latin1', text: null, identity: null },
  ]);
});

test('a character that the end of the head cuts still reads', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-text-');
  const path = join(scratch.path, 'long.txt');
  const text = `${'a'.repeat(4099)}é and the rest`;
  await writeFile(path, text);

  assert.equal(await parser.parse(path), text);
  assert.equal(
    await parser.identityFor(stored('long.txt', Buffer.from(text))),
    'plain-text-v1',
  );
});

test('a file that holds only white space, or nothing, has no text', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-text-');
  await writeFile(join(scratch.path, 'blank.csv'), ' \n\t\r\n');
  await writeFile(join(scratch.path, 'empty.txt'), '');

  assert.deepEqual(
    [
      await parser.parse(join(scratch.path, 'blank.csv')),
      await parser.parse(join(scratch.path, 'empty.txt')),
    ],
    [null, null],
  );
});

test('a file whose head is text but whose rest is not UTF-8 fails, naming the encoding', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-text-');
  const path = join(scratch.path, 'log.csv');
  await writeFile(
    path,
    Buffer.concat([
      Buffer.from('a,b\n'.repeat(2000)),
      Buffer.from([0xff, 0xfe]),
    ]),
  );

  await assert.rejects(parser.parse(path), {
    message: 'The encoded data was not valid for encoding utf-8',
  });
});

test('a binary file larger than Node reads into one buffer has no text, since only its head is read', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-text-');
  const path = join(scratch.path, 'disk.img');
  await writeFile(path, new Uint8Array([0x00, 0x01, 0x02]));
  // A sparse file: it takes no space on the disk.
  await truncate(path, 3 * 1024 ** 3);

  assert.equal(await parser.parse(path), null);
});

test('text of any name has the identity plain-text-v1', async () => {
  assert.deepEqual(
    [
      parser.identity,
      await parser.identityFor(stored('note.md', Buffer.from('# Note'))),
      await parser.identityFor(stored('attachment', Buffer.from('words'))),
    ],
    ['plain-text-v1', 'plain-text-v1', 'plain-text-v1'],
  );
});

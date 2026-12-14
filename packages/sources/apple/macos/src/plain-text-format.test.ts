import assert from 'node:assert/strict';
import { writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';

import { TemporaryFiles } from '@zukhruf/fs';

import { MacOSDocumentParser } from './macos-document-parser.ts';

const invite = [
  'BEGIN:VCALENDAR',
  'BEGIN:VEVENT',
  'SUMMARY:Design review',
  'LOCATION:Room 4',
  'END:VEVENT',
  'END:VCALENDAR',
  '',
].join('\r\n');

// A stored file as a storage gives it to identityFor.
function stored(name: string, bytes: Uint8Array) {
  return { name, head: async (length: number) => bytes.subarray(0, length) };
}

test('a calendar invite, a CSV and a JSON file read as their text', async () => {
  await using scratch = await new TemporaryFiles().directory('macos-plain-');
  await writeFile(join(scratch.path, 'invite.ics'), invite);
  await writeFile(join(scratch.path, 'costs.csv'), 'item,cost\nrent,900\n');
  await writeFile(
    join(scratch.path, 'pass.json'),
    '{"description":"Boarding pass","gate":"B7"}',
  );
  const parser = new MacOSDocumentParser();

  assert.deepEqual(
    {
      ics: await parser.parse(join(scratch.path, 'invite.ics')),
      csv: await parser.parse(join(scratch.path, 'costs.csv')),
      json: await parser.parse(join(scratch.path, 'pass.json')),
    },
    {
      ics: invite,
      csv: 'item,cost\nrent,900\n',
      json: '{"description":"Boarding pass","gate":"B7"}',
    },
  );
});

test('a file with no extension that holds UTF-8 text reads as its text, its byte order mark left out', async () => {
  await using scratch = await new TemporaryFiles().directory('macos-plain-');
  await writeFile(
    join(scratch.path, 'pluginPayloadAttachment'),
    '﻿مرحبا\tworld\f\n',
  );

  assert.equal(
    await new MacOSDocumentParser().parse(
      join(scratch.path, 'pluginPayloadAttachment'),
    ),
    'مرحبا\tworld\f\n',
  );
});

test('a file with a NUL or another control byte, or whose head is not UTF-8, has no text', async () => {
  await using scratch = await new TemporaryFiles().directory('macos-plain-');
  await writeFile(join(scratch.path, 'nul'), 'words\u0000more words');
  await writeFile(join(scratch.path, 'escape'), 'words\u001bmore words');
  await writeFile(
    join(scratch.path, 'latin1'),
    new Uint8Array([0x63, 0x61, 0x66, 0xe9]),
  );
  const parser = new MacOSDocumentParser();

  assert.deepEqual(
    [
      await parser.parse(join(scratch.path, 'nul')),
      await parser.parse(join(scratch.path, 'escape')),
      await parser.parse(join(scratch.path, 'latin1')),
    ],
    [null, null, null],
  );
});

test('a text file that holds only whitespace has no text', async () => {
  await using scratch = await new TemporaryFiles().directory('macos-plain-');
  await writeFile(join(scratch.path, 'blank.csv'), ' \n\t\r\n');

  assert.equal(
    await new MacOSDocumentParser().parse(join(scratch.path, 'blank.csv')),
    null,
  );
});

test('a file whose head is text but whose rest is not UTF-8 fails, naming the encoding', async () => {
  await using scratch = await new TemporaryFiles().directory('macos-plain-');
  await writeFile(
    join(scratch.path, 'log.csv'),
    Buffer.concat([
      Buffer.from('a,b\n'.repeat(2000)),
      Buffer.from([0xff, 0xfe]),
    ]),
  );

  await assert.rejects(
    new MacOSDocumentParser().parse(join(scratch.path, 'log.csv')),
    { message: 'The encoded data was not valid for encoding utf-8' },
  );
});

test('identityFor names text by its content, after every format that an extension or magic number names', async () => {
  const parser = new MacOSDocumentParser();
  const encode = (text: string) => new TextEncoder().encode(text);

  assert.deepEqual(
    {
      ics: await parser.identityFor(stored('invite.ics', encode(invite))),
      vcard: await parser.identityFor(
        stored('payload', encode('BEGIN:VCARD\r\n')),
      ),
      pdf: await parser.identityFor(
        stored('payload', encode('%PDF-1.7\n%âãÏÓ\n')),
      ),
      png: await parser.identityFor(
        stored(
          'photo.png',
          new Uint8Array([
            0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 0x00, 0x00, 0x00,
            0x0d, 0x49, 0x48, 0x44, 0x52,
          ]),
        ),
      ),
      binary: await parser.identityFor(
        stored('payload', new Uint8Array([0x00, 0x01, 0x02])),
      ),
    },
    {
      ics: 'plain-text-v1',
      vcard: 'vcard-v1',
      pdf: 'pdf-v1',
      png: null,
      binary: null,
    },
  );
});

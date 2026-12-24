import assert from 'node:assert/strict';
import { readFile, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';

import { TemporaryFiles } from '@zukhruf/fs';
import { Command, ExitError } from '@zukhruf/process';

import { decodeArchive } from './index.ts';

// The bytes of an NSKeyedArchiver archive with these objects, whose root is
// the second one. plutil writes each CF$UID as a reference.
async function archive(objects: string): Promise<Buffer> {
  await using scratch = await new TemporaryFiles().directory('codec-plist-');
  const xml = join(scratch.path, 'archive.xml');
  const binary = join(scratch.path, 'archive.plist');
  await writeFile(
    xml,
    `<?xml version="1.0" encoding="UTF-8"?>
<plist version="1.0"><dict><key>$archiver</key><string>NSKeyedArchiver</string>
<key>$version</key><integer>100000</integer>
<key>$top</key><dict><key>root</key>${uid(1)}</dict>
<key>$objects</key><array><string>$null</string>${objects}</array></dict></plist>`,
  );
  const plutil = await new Command(
    '/usr/bin/plutil',
    ['-convert', 'binary1', '-o', binary, xml],
    { env: process.env, clock: globalThis },
  ).run();
  if (plutil.exitCode !== 0) throw new ExitError('plutil', plutil);
  return await readFile(binary);
}

function uid(index: number): string {
  return `<dict><key>CF$UID</key><integer>${index}</integer></dict>`;
}

function classNamed(name: string): string {
  return `<dict><key>$classname</key><string>${name}</string></dict>`;
}

test('an archived dictionary reads by the text of its keys, a number too', async () => {
  const bytes = await archive(
    `<dict><key>NS.keys</key><array>${uid(3)}${uid(4)}</array><key>NS.objects</key><array>${uid(4)}${uid(3)}</array><key>$class</key>${uid(2)}</dict>
${classNamed('NSDictionary')}<string>name</string><integer>7</integer>`,
  );

  assert.deepEqual(decodeArchive(bytes), { name: 7, 7: 'name' });
});

test('an archived dictionary with lists and objects for keys reads by their JSON, so no entry takes the place of another', async () => {
  const bytes = await archive(
    `<dict><key>NS.keys</key><array>${uid(3)}${uid(4)}${uid(5)}${uid(6)}</array><key>NS.objects</key><array>${uid(9)}${uid(10)}${uid(9)}${uid(10)}</array><key>$class</key>${uid(2)}</dict>
${classNamed('NSDictionary')}<dict><key>NS.objects</key><array>${uid(9)}${uid(10)}</array><key>$class</key>${uid(7)}</dict><dict><key>NS.objects</key><array>${uid(11)}</array><key>$class</key>${uid(7)}</dict><dict><key>row</key><integer>1</integer><key>$class</key>${uid(8)}</dict><dict><key>row</key><integer>2</integer><key>$class</key>${uid(8)}</dict>
${classNamed('NSArray')}${classNamed('NSIndexPath')}<string>a</string><string>b</string><string>a,b</string>`,
  );

  assert.deepEqual(decodeArchive(bytes), {
    '["a","b"]': 'a',
    '["a,b"]': 'b',
    '{"$class":"NSIndexPath","row":1}': 'a',
    '{"$class":"NSIndexPath","row":2}': 'b',
  });
});

test('an archived dictionary whose key is a list of a big integer and of data reads by the text that plistJSON writes', async () => {
  const bytes = await archive(
    `<dict><key>NS.keys</key><array>${uid(3)}</array><key>NS.objects</key><array>${uid(7)}</array><key>$class</key>${uid(2)}</dict>
${classNamed('NSDictionary')}<dict><key>NS.objects</key><array>${uid(5)}${uid(6)}</array><key>$class</key>${uid(4)}</dict>
${classNamed('NSArray')}<integer>1152921504606846976</integer><data>AQID</data><string>value</string>`,
  );

  assert.deepEqual(decodeArchive(bytes), {
    '["1152921504606846976","AQID"]': 'value',
  });
});

test('an archived URL whose address is an object is refused by the name of its class', async () => {
  const bytes = await archive(
    `<dict><key>NS.relative</key>${uid(3)}<key>$class</key>${uid(2)}</dict>
${classNamed('NSURL')}<dict><key>path</key><string>/a</string><key>$class</key>${uid(4)}</dict>
${classNamed('NSPath')}`,
  );

  assert.throws(() => decodeArchive(bytes), {
    name: 'TypeError',
    message: 'The address of an NSURL is not text',
  });
});

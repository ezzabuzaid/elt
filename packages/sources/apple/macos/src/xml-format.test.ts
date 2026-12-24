import assert from 'node:assert/strict';
import { mkdir, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';

import { TemporaryFiles } from '@zukhruf/fs';
import { Command, ExitError } from '@zukhruf/process';

import { MacOSDocumentParser } from './macos-document-parser.ts';

// A stored file as a storage gives it to identityFor.
function stored(name: string, content: string) {
  return {
    name,
    head: async (length: number) =>
      new TextEncoder().encode(content).subarray(0, length),
  };
}

test('an SVG reads as its character data, without tags, attributes or comments', async () => {
  await using scratch = await new TemporaryFiles().directory('macos-xml-');
  await writeFile(
    join(scratch.path, 'logo.svg'),
    [
      '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 10 10">',
      '  <!-- drawn by hand -->',
      '  <title>Company logo</title>',
      '  <text x="1" y="5" data-note="a > b">Acme</text>',
      '  <rect width="10" height="10"/>',
      '</svg>',
    ].join('\n'),
  );

  assert.equal(
    await new MacOSDocumentParser().parse(join(scratch.path, 'logo.svg')),
    'Company logo\nAcme',
  );
});

test('an XML document decodes its entities, keeps CDATA as written and skips its DOCTYPE and processing instructions', async () => {
  await using scratch = await new TemporaryFiles().directory('macos-xml-');
  await writeFile(
    join(scratch.path, 'notes'),
    [
      '﻿<?xml version="1.0" encoding="UTF-8"?>',
      '<!DOCTYPE notes [ <!ENTITY team "the team"> <!-- a > in a comment --> ]>',
      '<?render mode="plain"?>',
      '<notes>',
      '  <note>Fish &amp; chips &lt;3 &#x1F41F; &#233;t&#233; &team;</note>',
      '  <note>a<![CDATA[ <b>bold</b> & ]]>z<!-- hidden -->z</note>',
      '</notes>',
    ].join('\n'),
  );

  assert.equal(
    await new MacOSDocumentParser().parse(join(scratch.path, 'notes')),
    'Fish & chips <3 🐟 été &team;\na <b>bold</b> & zz',
  );
});

test('an XML document with no character data has no text', async () => {
  await using scratch = await new TemporaryFiles().directory('macos-xml-');
  await writeFile(
    join(scratch.path, '.rels'),
    '<?xml version="1.0"?>\n<Relationships><Relationship Id="rId1"/></Relationships>\n',
  );
  await writeFile(join(scratch.path, 'empty.xml'), '<root>  \n  </root>');

  assert.deepEqual(
    [
      await new MacOSDocumentParser().parse(join(scratch.path, '.rels')),
      await new MacOSDocumentParser().parse(join(scratch.path, 'empty.xml')),
    ],
    [null, null],
  );
});

test('an XML document in the encoding its declaration names reads as its text', async () => {
  await using scratch = await new TemporaryFiles().directory('macos-xml-');
  await writeFile(
    join(scratch.path, 'legacy.xml'),
    Buffer.concat([
      Buffer.from('<?xml version="1.0" encoding="ISO-8859-1"?><p>caf'),
      Buffer.from([0xe9]),
      Buffer.from('</p>'),
    ]),
  );

  assert.equal(
    await new MacOSDocumentParser().parse(join(scratch.path, 'legacy.xml')),
    'café',
  );
});

test('a presentation reads as the text of its slides, each under its path in the file', async () => {
  await using scratch = await new TemporaryFiles().directory('macos-xml-');
  const deck = join(scratch.path, 'deck');
  await mkdir(join(deck, 'ppt/slides'), { recursive: true });
  await writeFile(
    join(deck, 'ppt/slides/slide1.xml'),
    '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>\n<p:sld xmlns:a="a" xmlns:p="p"><p:cSld><p:spTree><p:sp><p:txBody><a:p><a:r><a:rPr lang="en-US"/><a:t>Quarterly plan</a:t></a:r></a:p></p:txBody></p:sp></p:spTree></p:cSld></p:sld>',
  );
  const run = await new Command(
    '/usr/bin/tar',
    ['-a', '-c', '-f', join(scratch.path, 'deck.zip'), '-C', deck, 'ppt'],
    { env: process.env, clock: globalThis },
  ).run();
  if (run.exitCode !== 0) throw new ExitError('tar', run);

  assert.equal(
    await new MacOSDocumentParser().parse(join(scratch.path, 'deck.zip')),
    'ppt/slides/slide1.xml\nQuarterly plan',
  );
});

test('identityFor names XML by its extension or its declaration, and keeps HTML with textutil', async () => {
  const parser = new MacOSDocumentParser();

  assert.deepEqual(
    {
      xml: await parser.identityFor(stored('sheet1.xml', '<worksheet/>')),
      svg: await parser.identityFor(stored('logo.svg', '<svg/>')),
      declared: await parser.identityFor(
        stored('payload', '﻿ \n<?xml version="1.0"?><a/>'),
      ),
      html: await parser.identityFor(
        stored('page.html', '<?xml version="1.0"?><html/>'),
      ),
    },
    { xml: 'xml-v1', svg: 'xml-v1', declared: 'xml-v1', html: 'text-v1' },
  );
});

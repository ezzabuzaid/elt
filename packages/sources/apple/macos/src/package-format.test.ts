import assert from 'node:assert/strict';
import { mkdir, writeFile } from 'node:fs/promises';
import { dirname, join } from 'node:path';
import { test } from 'node:test';

import { TemporaryFiles } from '@zukhruf/fs';
import { Command, ExitError } from '@zukhruf/process';

import { MacOSDocumentParser } from './macos-document-parser.ts';

// A zip at path of the files, each under its path in the zip, as bsdtar
// writes one.
async function zip(path: string, files: Record<string, string>) {
  await using folder = await new TemporaryFiles().directory('macos-package-');
  for (const [inside, content] of Object.entries(files)) {
    await mkdir(dirname(join(folder.path, inside)), { recursive: true });
    await writeFile(join(folder.path, inside), content);
  }
  const run = await new Command(
    '/usr/bin/tar',
    [
      ...['--format', 'zip', '-c', '-f', path],
      ...['-C', folder.path, ...Object.keys(files)],
    ],
    { env: process.env, clock: globalThis },
  ).run();
  if (run.exitCode !== 0) throw new ExitError('tar', run);
}

const declaration = '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>';

test('a presentation reads the text of its slides and notes, not its layouts or document properties', async () => {
  await using scratch = await new TemporaryFiles().directory('macos-pptx-');
  const path = join(scratch.path, 'Kickoff.pptx');
  await zip(path, {
    '[Content_Types].xml': `${declaration}<Types><Default Extension="xml" ContentType="application/xml"/></Types>`,
    'docProps/app.xml': `${declaration}<Properties><Application>Microsoft Office PowerPoint</Application><Slides>1</Slides></Properties>`,
    'ppt/slides/slide1.xml': `${declaration}<p:sld><p:cSld><p:spTree><p:sp><p:txBody><a:p><a:r><a:t>Quarterly plan</a:t></a:r></a:p></p:txBody></p:sp></p:spTree></p:cSld></p:sld>`,
    'ppt/slides/_rels/slide1.xml.rels': `${declaration}<Relationships><Relationship Id="rId1" Target="../slideLayouts/slideLayout1.xml"/></Relationships>`,
    'ppt/notesSlides/notesSlide1.xml': `${declaration}<p:notes><p:cSld><p:spTree><p:sp><p:txBody><a:p><a:r><a:t>Speak slowly</a:t></a:r></a:p></p:txBody></p:sp></p:spTree></p:cSld></p:notes>`,
    'ppt/slideLayouts/slideLayout1.xml': `${declaration}<p:sldLayout><p:cSld><p:spTree><p:sp><p:txBody><a:p><a:r><a:t>Click to edit Master title style</a:t></a:r></a:p></p:txBody></p:sp></p:spTree></p:cSld></p:sldLayout>`,
  });

  assert.equal(
    await new MacOSDocumentParser().parse(path),
    'ppt/notesSlides/notesSlide1.xml\nSpeak slowly\n\nppt/slides/slide1.xml\nQuarterly plan',
  );
});

test('a workbook reads its shared strings and the values of its sheets, not a shared-string index, its styles or document properties', async () => {
  await using scratch = await new TemporaryFiles().directory('macos-xlsx-');
  const path = join(scratch.path, 'Revenue.xlsx');
  await zip(path, {
    'docProps/app.xml': `${declaration}<Properties><Application>Microsoft Excel</Application><TitlesOfParts><vt:lpstr>Sheet1</vt:lpstr></TitlesOfParts></Properties>`,
    'xl/sharedStrings.xml': `${declaration}<sst count="2" uniqueCount="2"><si><t>Region</t></si><si><t>North</t></si></sst>`,
    'xl/styles.xml': `${declaration}<styleSheet><cellStyles><cellStyle name="Normal" xfId="0"/></cellStyles><extLst><ext><x14:slicerStyles defaultSlicerStyle="SlicerStyleLight1"/></ext></extLst><dxfs><dxf><numFmt formatCode="General"/></dxf></dxfs><tableStyles>Table style medium</tableStyles></styleSheet>`,
    'xl/worksheets/sheet1.xml': `${declaration}<worksheet><sheetData><row r="1"><c r="A1" t="s"><v>1</v></c><c r="B1"><f>SUM(C1:C2)</f><v>1200</v></c><c r="C1" t="inlineStr"><is><t>Inline note</t></is></c></row></sheetData></worksheet>`,
  });

  assert.equal(
    await new MacOSDocumentParser().parse(path),
    'xl/sharedStrings.xml\nRegion\nNorth\n\nxl/worksheets/sheet1.xml\n1200\nInline note',
  );
});

test('a Wallet pass reads its pass.json, not its manifest or signature', async () => {
  await using scratch = await new TemporaryFiles().directory('macos-pkpass-');
  const path = join(scratch.path, 'Boarding.pkpass');
  const pass = '{"description":"Boarding pass","organizationName":"Air"}';
  await zip(path, {
    'pass.json': pass,
    'manifest.json': '{"pass.json":"2fd4e1c67a2d28fced849ee1bb76e7391b93eb12"}',
    signature:
      'MIAGCSqGSIb3DQEHAqCAMIACAQExDzANBglghkgBZQMEAgEFADCABgkqhkiG9w0BBwEAAKCA',
  });

  assert.equal(
    await new MacOSDocumentParser().parse(path),
    `pass.json\n${pass}`,
  );
});

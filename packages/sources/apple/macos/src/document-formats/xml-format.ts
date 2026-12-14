import { readFile } from 'node:fs/promises';

import sax from 'sax';

import { DocumentFormat } from './document-format.ts';
import type { FileHead } from './file-head.ts';

// XML documents, also the parts of an Office file (a slide's <a:t>, a
// workbook's shared strings), SVG and property lists. Their text is their
// character data: text and CDATA, without tags, attributes, comments,
// processing instructions or the DOCTYPE, one line for each run between two
// tags, as a SAX parser's characters events give it.
export class XmlFormat extends DocumentFormat {
  readonly identity = 'xml-v1';
  protected override readonly extensions = ['xml', 'svg'];

  // The XML declaration, after an optional UTF-8 byte order mark.
  protected override hasSignature(head: FileHead): boolean {
    const start = head.startsWith(0xef, 0xbb, 0xbf) ? 3 : 0;
    return /^[ \t\r\n]*<\?xml[ \t\r\n]/.test(head.ascii.slice(start));
  }

  override async text(path: string): Promise<string | null> {
    const text = runs(decode(await readFile(path))).join('\n');
    return text === '' ? null : text;
  }
}

// The encoding as XML 1.0 Appendix F detects it: a UTF-16 byte order mark,
// else the encoding that the XML declaration names, else UTF-8. Bytes that
// are not valid in that encoding fail the file.
export function decode(bytes: Uint8Array): string {
  if (bytes[0] === 0xff && bytes[1] === 0xfe)
    return new TextDecoder('utf-16le', { fatal: true }).decode(bytes);
  if (bytes[0] === 0xfe && bytes[1] === 0xff)
    return new TextDecoder('utf-16be', { fatal: true }).decode(bytes);
  const declaration =
    /^(?:\xef\xbb\xbf)?[ \t\r\n]*<\?xml[^>]*?[ \t\r\n]encoding[ \t\r\n]*=[ \t\r\n]*["']([A-Za-z][\w.-]*)["']/.exec(
      new TextDecoder('latin1').decode(bytes.subarray(0, 256)),
    );
  return new TextDecoder(declaration?.[1] ?? 'utf-8', { fatal: true }).decode(
    bytes,
  );
}

// The character data of xml, one entry for each run of text between two tags,
// trimmed, without empty runs, as sax-js gives it in its lenient mode, which
// reads a malformed document as a browser does: it decodes the predefined and
// numeric entities, keeps an entity a DTD declares as written, skips the
// DOCTYPE with its internal subset, and gives CDATA as text. A comment, a
// processing instruction or a CDATA section does not end a run.
function runs(xml: string): string[] {
  const found: string[] = [];
  let run = '';
  const end = () => {
    const text = run.trim();
    if (text !== '') found.push(text);
    run = '';
  };
  const parser = sax.parser(false);
  parser.ontext = (text) => {
    run += text;
  };
  parser.oncdata = (text) => {
    run += text;
  };
  parser.onopentag = end;
  parser.onclosetag = end;
  parser.write(xml).close();
  end();
  return found;
}

import { readFile } from 'node:fs/promises';

import sax from 'sax';

import type { PartFormat } from './container-format.ts';
import { decode } from './xml-format.ts';

// A sheet of an Excel workbook, xl/worksheets/sheetN.xml: each cell's value,
// one line for each, and an inline string's text. A formula is left out and
// its cached value reads, as Apache Tika gives a cell. A cell of type t="s"
// is left out: its value is an index into the workbook's shared strings,
// which read as their own part.
export class WorksheetFormat implements PartFormat {
  async text(path: string): Promise<string | null> {
    const text = values(decode(await readFile(path))).join('\n');
    return text === '' ? null : text;
  }
}

function values(xml: string): string[] {
  const found: string[] = [];
  let sharedString = false;
  // The text of the <v> or inline <t> being read, undefined outside one.
  let value: string | undefined;
  const parser = sax.parser(false, { lowercase: true });
  parser.onopentag = ({ name, attributes }) => {
    const tag = localName(name);
    if (tag === 'c') sharedString = attributes['t'] === 's';
    else if (tag === 't' || (tag === 'v' && !sharedString)) value = '';
  };
  const append = (text: string) => {
    if (value !== undefined) value += text;
  };
  parser.ontext = append;
  parser.oncdata = append;
  parser.onclosetag = (name) => {
    const tag = localName(name);
    if ((tag !== 't' && tag !== 'v') || value === undefined) return;
    const text = value.trim();
    if (text !== '') found.push(text);
    value = undefined;
  };
  parser.write(xml).close();
  return found;
}

// A tag's name without its namespace prefix, as a Strict Open XML workbook
// writes x:c.
function localName(name: string): string {
  return name.slice(name.indexOf(':') + 1);
}

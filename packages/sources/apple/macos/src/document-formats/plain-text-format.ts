import { readFile } from 'node:fs/promises';

import { DocumentFormat } from './document-format.ts';
import { FileHead } from './file-head.ts';

// The C0 control bytes that text holds: tab, line feed, form feed and
// carriage return.
const textControls = [0x09, 0x0a, 0x0c, 0x0d];

// Any file whose bytes are UTF-8 text, whatever its name, such as a calendar
// invite, a CSV or JSON file, or the pass.json of a Wallet pass. It knows a
// file by its content, as libmagic and Apache Tika detect text: the head is
// valid UTF-8, after an optional byte order mark, and holds no NUL and no
// control byte other than those of text. Every other format claims a file
// before it.
export class PlainTextFormat extends DocumentFormat {
  readonly identity = 'plain-text-v1';
  protected override readonly extensions = [];

  protected override hasSignature(head: FileHead): boolean {
    const { bytes } = head;
    if (bytes.some((byte) => byte < 0x20 && !textControls.includes(byte)))
      return false;
    try {
      // A full head can end inside a character that the rest of the file
      // completes.
      new TextDecoder('utf-8', { fatal: true }).decode(bytes, {
        stream: bytes.length === FileHead.length,
      });
      return true;
    } catch (error) {
      if (invalidEncoding(error)) return false;
      throw error;
    }
  }

  // The whole file, which fails when it is not all UTF-8.
  override async text(path: string): Promise<string | null> {
    const text = new TextDecoder('utf-8', { fatal: true }).decode(
      await readFile(path),
    );
    return text.trim() === '' ? null : text;
  }
}

function invalidEncoding(error: unknown): boolean {
  return (
    error instanceof TypeError &&
    'code' in error &&
    error.code === 'ERR_ENCODING_INVALID_ENCODED_DATA'
  );
}

import { open } from 'node:fs/promises';

import { type DocumentFile, DocumentParser } from './document-parser.ts';

const headLength = 4100;

// The C0 control bytes that text holds: tab, line feed, form feed and
// carriage return.
const textControls = [0x09, 0x0a, 0x0c, 0x0d];

// Any file whose bytes are UTF-8 text, whatever its name, such as a note, a
// calendar invite, or a CSV or JSON file. It knows a file by its content, as
// libmagic and Apache Tika detect text: the head is valid UTF-8, after an
// optional byte order mark, and holds no NUL and no control byte other than
// those of text.
export class TextDocumentParser extends DocumentParser {
  constructor() {
    super('plain-text-v1');
    Object.freeze(this);
  }

  override async parse(
    path: string,
    signal?: AbortSignal,
  ): Promise<string | null> {
    await using file = await open(path);
    // A read at a position leaves the file's own position at 0, so readFile
    // still gives the whole file.
    const { buffer, bytesRead } = await file.read(new Uint8Array(headLength), {
      position: 0,
    });
    if (!isText(buffer.subarray(0, bytesRead))) return null;
    const text = new TextDecoder('utf-8', { fatal: true }).decode(
      await file.readFile({ signal }),
    );
    return text.trim() === '' ? null : text;
  }

  override async identityFor(file: DocumentFile): Promise<string | null> {
    return isText(await file.head(headLength)) ? this.identity : null;
  }
}

function isText(head: Uint8Array): boolean {
  if (head.some((byte) => byte < 0x20 && !textControls.includes(byte)))
    return false;
  try {
    // A full head can end inside a character that the rest of the file
    // completes.
    new TextDecoder('utf-8', { fatal: true }).decode(head, {
      stream: head.length === headLength,
    });
    return true;
  } catch (error) {
    if (invalidEncoding(error)) return false;
    throw error;
  }
}

function invalidEncoding(error: unknown): boolean {
  return (
    error instanceof TypeError &&
    'code' in error &&
    error.code === 'ERR_ENCODING_INVALID_ENCODED_DATA'
  );
}

// A stored file as a parser identifies it: its file name, whose extension can
// name its format, and its first bytes, which head reads from the storage
// only when the parser asks.
export type DocumentFile = {
  readonly name: string;
  head(length: number): Promise<Uint8Array>;
};

// A source-side Strategy: one staged document becomes one content value.
export abstract class DocumentParser {
  // Names the whole parser, so it changes whenever identityFor could answer
  // otherwise for some file: a composite names each of its formats.
  readonly identity: string;

  constructor(identity: string) {
    this.identity = identity;
    if (!identity || identity.includes('\0'))
      throw new TypeError('A parser requires a stable identity');
  }

  // null means the file has no text this parser can represent, such as a
  // photo; the field loads as null. Throw only when reading the file failed.
  abstract parse(path: string, signal?: AbortSignal): Promise<string | null>;

  // Whether this parser can read a file of this name, asked before a source
  // downloads the file. true means the parser decides from the content, as
  // for a file whose name has no extension.
  accepts(_fileName: string): boolean {
    return true;
  }

  // A composite parser can identify the selected format independently, so
  // changing an audio model does not invalidate unrelated document text.
  // null means this parser does not handle the file; existing text can stay.
  identityFor(_file: DocumentFile): Promise<string | null> {
    return Promise.resolve(this.identity);
  }
}

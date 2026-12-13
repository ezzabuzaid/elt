import { FileFormat } from './file-format.ts';

// One kind of document MacOSDocumentParser turns into text.
export abstract class DocumentFormat extends FileFormat {
  // null means the file holds no text this format can represent.
  abstract text(path: string, signal?: AbortSignal): Promise<string | null>;
}

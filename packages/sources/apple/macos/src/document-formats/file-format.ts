import type { FileHead } from './file-head.ts';

// One kind of file MacOSDocumentParser recognizes, by the extension of its
// name or by the magic number in its leading bytes.
export abstract class FileFormat {
  abstract readonly identity: string;
  protected abstract readonly extensions: readonly string[];

  // The format's magic number. Some files carry no usable extension, such as
  // Messages' GroupPhotoImage or pluginPayloadAttachment.
  protected abstract hasSignature(head: FileHead): boolean | Promise<boolean>;

  // Whether the extension of a file's name names this format. No two formats
  // name one extension.
  names(extension: string): boolean {
    return this.extensions.includes(extension);
  }

  // Whether a file's leading bytes hold this format's magic number, asked only
  // when no format names the file's extension.
  recognizes(head: FileHead): boolean | Promise<boolean> {
    return this.hasSignature(head);
  }
}

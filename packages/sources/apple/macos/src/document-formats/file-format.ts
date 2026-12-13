import type { FileHead } from './file-head.ts';

// One kind of file MacOSDocumentParser recognizes, by the extension of its
// name or by the magic number in its leading bytes.
export abstract class FileFormat {
  abstract readonly identity: string;
  protected abstract readonly extensions: readonly string[];

  // The format's magic number. Some files carry no usable extension, such as
  // Messages' GroupPhotoImage or pluginPayloadAttachment.
  protected abstract hasSignature(head: FileHead): boolean | Promise<boolean>;

  supports(extension: string, head: FileHead): boolean | Promise<boolean> {
    return this.extensions.includes(extension) || this.hasSignature(head);
  }
}

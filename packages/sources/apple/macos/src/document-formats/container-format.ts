import { FileFormat } from './file-format.ts';

// One kind of file that holds other files, such as an archive. It has no text
// of its own: MacOSDocumentParser reads each file it holds as it reads any
// file, as Apache Tika's parsers hand embedded documents back to the parser.
export abstract class ContainerFormat extends FileFormat {
  // Writes the files it holds into folder, at their paths in the container.
  abstract unpack(
    path: string,
    folder: string,
    signal?: AbortSignal,
  ): Promise<void>;
}

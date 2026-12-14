import { FileFormat } from './file-format.ts';

// The text of one part of a container, read by a rule of the container's own,
// such as the values of a workbook's sheet.
export interface PartFormat {
  text(path: string, signal?: AbortSignal): Promise<string | null>;
}

// How a container reads one file it holds: 'found' reads it through the
// format the parser finds for any file, a PartFormat reads it by the
// container's own rule, and 'skipped' leaves out a part that holds no content,
// such as an Office file's metadata or a Wallet pass's manifest.
export type PartReader = 'found' | 'skipped' | PartFormat;

// One kind of file that holds other files, such as an archive. It has no text
// of its own: MacOSDocumentParser reads each file it holds as the container's
// reader says, as Apache Tika's parsers hand embedded documents back to the
// parser.
export abstract class ContainerFormat extends FileFormat {
  // Writes the files it holds into folder, at their paths in the container.
  abstract unpack(
    path: string,
    folder: string,
    signal?: AbortSignal,
  ): Promise<void>;

  // inside: the file's path in the container, with / between folders.
  abstract reader(inside: string): PartReader;
}

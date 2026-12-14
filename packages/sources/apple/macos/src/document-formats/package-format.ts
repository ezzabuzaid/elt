import { matchesGlob } from 'node:path';

import { unpackArchive } from './archive-format.ts';
import { ContainerFormat, type PartReader } from './container-format.ts';

// A zip whose format names which of its parts hold content, such as an Office
// file or a Wallet pass. Its other parts, such as metadata, styles,
// relationships and signatures, are left out, as Apache Tika's OOXML parsers
// read a package's content parts and keep docProps as metadata. Only its
// extension names it: its magic number is any zip's, which names
// ArchiveFormat.
export abstract class PackageFormat extends ContainerFormat {
  // Globs of the parts that the parser reads as any file, by their paths in
  // the package.
  protected abstract readonly content: readonly string[];

  protected override hasSignature(): boolean {
    return false;
  }

  override unpack(
    path: string,
    folder: string,
    signal?: AbortSignal,
  ): Promise<void> {
    return unpackArchive(path, folder, signal);
  }

  override reader(inside: string): PartReader {
    return this.content.some((glob) => matchesGlob(inside, glob))
      ? 'found'
      : 'skipped';
  }
}

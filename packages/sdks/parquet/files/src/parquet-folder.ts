import { absoluteRoot } from './absolute-root.ts';
import type { FileSelection } from './file-selection.ts';
import { GlobbedFiles } from './globbed-files.ts';
import { LinkedFileSystem } from './linked-file-system.ts';
import { ListedFiles, type ListedParquetFile } from './listed-files.ts';
import { ParquetListing } from './parquet-listing.ts';

export type ParquetFolderOptions = {
  // An absolute path with no `..`.
  readonly root: string;
} & (
  | {
      // Relative to the root, as path.posix.matchesGlob of Node reads them, with no
      // empty, `.` or `..` part, also in an alternative of a brace or of a group. A
      // `\` escapes nothing and is refused: `[*]` is a `*` in a name. So is a `{`
      // that gives no alternatives: `?` finds one in a name. So is a `!` at the
      // start: a glob only includes. Each has at most 1,000 characters, and its
      // braces stand for at most 1,000 globs.
      readonly globs: readonly [string, ...string[]];
      readonly files?: never;
    }
  | {
      // A manifest: exactly these files, in this order. One path can be here more
      // than once, each time with other partition values.
      readonly files: readonly [ListedParquetFile, ...ListedParquetFile[]];
      readonly globs?: never;
    }
);

// A folder on the local disk that holds Parquet files another program wrote.
export class ParquetFolder {
  readonly root: string;
  readonly #selection: FileSelection;

  constructor({ root, globs, files }: ParquetFolderOptions) {
    this.root = absoluteRoot(root);
    this.#selection =
      globs === undefined ? new ListedFiles(files) : new GlobbedFiles(globs);
  }

  // Every file that a glob matches, once, or every file of the manifest, also
  // through symbolic links. Throws a ParquetFolderUnavailableError for a folder
  // that it cannot read whole, since a caller deletes what a listing lacks. The
  // signal stops it with its reason.
  async list({
    signal,
  }: { readonly signal?: AbortSignal } = {}): Promise<ParquetListing> {
    const { identity, attachedFolders, found } = await new LinkedFileSystem(
      this.root,
      signal,
    ).atOneMoment((walk) => this.#selection.select(walk));
    return new ParquetListing(identity, attachedFolders, found);
  }
}

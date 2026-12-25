import { isAbsolute, resolve, sep } from 'node:path';

import { glob } from '@zukhruf/fs';

import { expandedGlobs } from './expanded-globs.ts';
import { LinkedFileSystem } from './linked-file-system.ts';
import { ParquetFolderUnavailableError } from './parquet-folder-unavailable-error.ts';
import { ParquetListing } from './parquet-listing.ts';

export interface ParquetFolderOptions {
  // An absolute path with no `..`.
  readonly root: string;
  // Relative to the root, as path.posix.matchesGlob of Node reads them, with no
  // empty, `.` or `..` part, also in an alternative of a brace or of a group. A
  // `\` escapes nothing and is refused: `[*]` is a `*` in a name. So is a `{` that
  // gives no alternatives: `?` finds one in a name. So is a `!` at the start: a
  // glob only includes. Each has at most 1,000 characters, and its braces stand
  // for at most 1,000 globs.
  readonly globs: readonly [string, ...string[]];
}

// A folder on the local disk that holds Parquet files another program wrote.
export class ParquetFolder {
  readonly root: string;
  // As the caller wrote them.
  readonly globs: ParquetFolderOptions['globs'];
  // The globs with no braces: for a part with one, the glob of @zukhruf/fs goes
  // into every folder, also where the pattern matches nothing.
  readonly #expanded: ReadonlySet<string>;

  constructor({ root, globs }: ParquetFolderOptions) {
    if (!isAbsolute(root))
      throw new TypeError(
        `The folder ${JSON.stringify(root)} is not an absolute path`,
      );
    // The system goes up from where a link before it leads, and `resolve` from
    // where the link is.
    if (root.split(sep).includes('..'))
      throw new TypeError(
        `The folder ${JSON.stringify(root)} has a ".." part: write the path of the folder itself`,
      );
    this.root = resolve(root);
    this.globs = globs;
    this.#expanded = new Set(globs.flatMap(expandedGlobs));
  }

  // Every file that a glob matches, once, also through symbolic links. Throws a
  // ParquetFolderUnavailableError for a folder that it cannot read whole, since
  // a caller deletes what a listing lacks. The signal stops it with its reason.
  async list({
    signal,
  }: { readonly signal?: AbortSignal } = {}): Promise<ParquetListing> {
    const fileSystem = new LinkedFileSystem(this.root, signal);
    const identity = await fileSystem.rootIdentity();
    const paths = await this.#matchedFiles(fileSystem);
    // The glob takes a root that went away meanwhile for one with no files.
    if ((await fileSystem.rootIdentity()) !== identity)
      throw new ParquetFolderUnavailableError(
        this.root,
        'another folder took its place while it was listed',
      );
    return new ParquetListing(
      this.root,
      identity,
      await fileSystem.attachedFolders(),
      paths,
    );
  }

  // In the byte order of their paths.
  async #matchedFiles(fileSystem: LinkedFileSystem): Promise<string[]> {
    const matched = new Set<string>();
    // One after the other: each finds the folders that the last ones read.
    for (const pattern of this.#expanded)
      for (const path of await glob(fileSystem, pattern)) matched.add(path);
    const files = await Promise.all(
      Array.from(matched, async (path) =>
        (await fileSystem.isFile(path)) ? [path] : [],
      ),
    );
    return files
      .flat()
      .sort((a, b) => Buffer.compare(Buffer.from(a), Buffer.from(b)));
  }
}

import { join } from 'node:path';

import type { DatasetOrigin } from './dataset-origin.ts';

export interface DatasetFile {
  // Relative to the root of the dataset, with `/` between its folders.
  readonly path: string;
  // The absolute path on this disk. In a cache it is a link.
  readonly location: string;
}

// The files of a dataset at one moment, all of one commit.
export class DatasetListing {
  // The folder that the paths start from.
  readonly root: string;
  // undefined for a folder that `hf` did not download: it is its own truth.
  readonly commit: string | undefined;
  // Every file of the dataset, also one that is not downloaded yet, sorted. A
  // file that is not here is no part of the dataset, or was deleted from it.
  readonly paths: readonly string[];
  // Those of the paths that the disk does not have at this commit.
  readonly missing: readonly string[];
  // What an error about these files says to do.
  readonly origin: DatasetOrigin;

  constructor(
    {
      root,
      commit,
      paths,
      missing,
    }: Pick<DatasetListing, 'root' | 'commit' | 'paths' | 'missing'>,
    origin: DatasetOrigin,
  ) {
    this.root = root;
    this.commit = commit;
    this.paths = paths;
    this.missing = missing;
    this.origin = origin;
  }

  // Where each of these paths of the listing is. Throws an IncompleteDatasetError
  // that names every one of them that is missing, so that no caller takes a file
  // that is not downloaded for a deleted one.
  locate(paths: readonly string[]): readonly DatasetFile[] {
    const absent = new Set(this.missing);
    const wanted = paths.filter((path) => absent.has(path));
    if (wanted.length > 0) throw this.origin.incomplete(wanted);
    return paths.map((path) => ({ path, location: join(this.root, path) }));
  }
}

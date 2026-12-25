import { isDeepStrictEqual } from 'node:util';

import type { FileSelection, PartitionedFiles } from './file-selection.ts';
import type { ParquetPartition } from './hive-partitions.ts';
import type { LinkedWalk } from './linked-file-system.ts';
import { ParquetFolderFile, fileId } from './parquet-folder-file.ts';
import { MissingListedFileError } from './parquet-folder-unavailable-error.ts';

// A file that a manifest names.
export interface ListedParquetFile {
  // Relative to the root, with `/` between its folders, and with no empty, `.`
  // or `..` part.
  readonly path: string;
  // Its value for each partition key: a column with one value for all its rows,
  // which is not in the file. Every file of a manifest has the same keys. The
  // folder names `key=value` of the path give none.
  readonly partition: Readonly<Record<string, string>>;
}

interface ListedFile {
  readonly path: string;
  readonly partition: ParquetPartition;
}

// The files of a manifest, in its order.
export class ListedFiles implements FileSelection {
  readonly #partitionKeys: readonly string[];
  readonly #files: readonly ListedFile[];

  constructor(files: readonly [ListedParquetFile, ...ListedParquetFile[]]) {
    const keys = Object.keys(files[0].partition).sort();
    const ids = new Set<string>();
    this.#partitionKeys = keys;
    this.#files = files.map((file) => {
      const listed = listedFile(file, keys);
      const id = fileId(listed.path, listed.partition);
      if (ids.has(id))
        refuse(file, 'is there twice with the same partition values');
      ids.add(id);
      return listed;
    });
  }

  // A manifest names a file that is there, so one that is not is no deleted file:
  // a download has not brought it yet, or its disk is away.
  async select(walk: LinkedWalk): Promise<PartitionedFiles> {
    const paths = [...new Set(this.#files.map(({ path }) => path))];
    const found = await Promise.all(paths.map((path) => walk.isFile(path)));
    const missing = paths.filter((_, place) => !found[place]);
    if (missing.length > 0)
      throw new MissingListedFileError(
        walk.root,
        `it has no file at the listed path ${JSON.stringify(missing[0])} (missing: ${missing.length} of ${paths.length} listed paths)`,
      );
    return {
      partitionKeys: this.#partitionKeys,
      files: this.#files.map(
        ({ path, partition }) =>
          new ParquetFolderFile(walk.root, path, partition),
      ),
    };
  }
}

// The file with its values in the order of the keys, which are sorted: the order
// in which a manifest writes them says nothing.
function listedFile(
  file: ListedParquetFile,
  keys: readonly string[],
): ListedFile {
  const { path } = file;
  // Another spelling of a path would be another file.
  if (path.split('/').some((part) => ['', '.', '..'].includes(part)))
    refuse(
      file,
      'has an empty, "." or ".." part in its path: write it from the root down, such as "data/train.parquet"',
    );
  const partition = new Map(
    Object.entries(file.partition).sort(([a], [b]) => (a < b ? -1 : 1)),
  );
  if (!isDeepStrictEqual([...partition.keys()], keys))
    refuse(
      file,
      `has other partition keys than the first one, which has ${JSON.stringify(keys)}`,
    );
  return { path, partition };
}

function refuse(file: ListedParquetFile, reason: string): never {
  throw new TypeError(`The listed file ${JSON.stringify(file)} ${reason}`);
}

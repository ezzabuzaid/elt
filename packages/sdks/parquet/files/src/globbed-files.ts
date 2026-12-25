import { glob } from '@zukhruf/fs';

import { expandedGlobs } from './expanded-globs.ts';
import type { FileSelection, PartitionedFiles } from './file-selection.ts';
import { HivePartitions } from './hive-partitions.ts';
import type { LinkedWalk } from './linked-file-system.ts';
import { ParquetFolderFile } from './parquet-folder-file.ts';

// Every file that a glob matches, once, with the values of its folder names.
export class GlobbedFiles implements FileSelection {
  // The globs with no braces: for a part with one, the glob of @zukhruf/fs goes
  // into every folder, also where the pattern matches nothing.
  readonly #expanded: ReadonlySet<string>;

  constructor(globs: readonly [string, ...string[]]) {
    this.#expanded = new Set(globs.flatMap(expandedGlobs));
  }

  async select(walk: LinkedWalk): Promise<PartitionedFiles> {
    const paths = await this.#matched(walk);
    const partitions = new HivePartitions(paths);
    return {
      partitionKeys: partitions.keys,
      files: paths.map(
        (path) => new ParquetFolderFile(walk.root, path, partitions.at(path)),
      ),
    };
  }

  // In the byte order of their paths.
  async #matched(walk: LinkedWalk): Promise<string[]> {
    const matched = new Set<string>();
    // One after the other: each finds the folders that the last ones read.
    for (const pattern of this.#expanded)
      for (const path of await glob(walk, pattern)) matched.add(path);
    const files = await Promise.all(
      Array.from(matched, async (path) =>
        (await walk.isFile(path)) ? [path] : [],
      ),
    );
    return files
      .flat()
      .sort((a, b) => Buffer.compare(Buffer.from(a), Buffer.from(b)));
  }
}

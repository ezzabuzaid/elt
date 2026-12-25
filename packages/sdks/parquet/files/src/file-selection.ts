import type { LinkedWalk } from './linked-file-system.ts';
import type { ParquetFolderFile } from './parquet-folder-file.ts';

export interface PartitionedFiles {
  // Every file has a value for each, in this order.
  readonly partitionKeys: readonly string[];
  readonly files: readonly ParquetFolderFile[];
}

// What says which files of a folder are wanted.
export interface FileSelection {
  // Those that are on the disk now. Throws a ParquetFolderUnavailableError when
  // it cannot find one that is wanted, and cannot tell that it was deleted.
  select(walk: LinkedWalk): Promise<PartitionedFiles>;
}

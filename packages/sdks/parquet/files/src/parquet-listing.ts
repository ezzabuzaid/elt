import type { ParquetField, ParquetReadOptions } from '@eltjs/codec-parquet';

import { HivePartitions } from './hive-partitions.ts';
import { type FieldsInFile, mergedFields } from './merged-fields.ts';
import { RepeatedParquetColumnError } from './parquet-column-errors.ts';
import { ParquetFolderFile } from './parquet-folder-file.ts';

export interface ParquetFolderColumns {
  // The columns of every file, united by name in the order of first appearance.
  readonly merged: readonly ParquetField[];
  // The columns that each file has itself, by its path. A value that a row group
  // gives is of the type here, and not of the merged one.
  readonly byFile: ReadonlyMap<string, readonly ParquetField[]>;
  // The partition keys that a merged column has the name of too, in the order of
  // the keys. Both are here: which of them a row gets is not decided.
  readonly clashes: readonly string[];
}

// The files of a folder at one moment.
export class ParquetListing {
  // Which folder was at the root. A listing with no files and another identity
  // than the last one is of an empty folder in the place of the last one, such
  // as the mount point of a disk that is not mounted, and not of a folder whose
  // files were deleted.
  readonly identity: string;
  // In the byte order of their paths.
  readonly files: readonly ParquetFolderFile[];
  // The keys of the folders `key=value` that hold the files, in the order of the
  // path. None for a set that is not partitioned. Each file has its values.
  readonly partitionKeys: readonly string[];

  constructor(identity: string, root: string, paths: readonly string[]) {
    const partitions = new HivePartitions(paths);
    this.identity = identity;
    this.partitionKeys = partitions.keys;
    this.files = paths.map(
      (path) => new ParquetFolderFile(root, path, partitions.at(path)),
    );
  }

  // Reads the footer of every file, and no row.
  async columns(options?: ParquetReadOptions): Promise<ParquetFolderColumns> {
    const files: FieldsInFile[] = [];
    for (const file of this.files) {
      await using opened = await file.open(options);
      const { columns } = opened.parquet;
      refuseRepeated(file.path, columns);
      files.push({ file: file.path, fields: columns });
    }
    const merged = mergedFields(files);
    return {
      merged,
      byFile: new Map(files.map(({ file, fields }) => [file, fields])),
      clashes: this.partitionKeys.filter((key) =>
        merged.some(({ name }) => name === key),
      ),
    };
  }
}

function refuseRepeated(file: string, columns: readonly ParquetField[]): void {
  const names = new Set<string>();
  for (const { name } of columns) {
    if (names.has(name)) throw new RepeatedParquetColumnError(name, file);
    names.add(name);
  }
}

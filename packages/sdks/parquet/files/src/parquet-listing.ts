import type {
  ParquetField,
  ParquetKeyValue,
  ParquetReadOptions,
} from '@eltjs/codec-parquet';

import type { PartitionedFiles } from './file-selection.ts';
import type { AttachedFolder } from './linked-file-system.ts';
import { type FieldsInFile, mergedFields } from './merged-fields.ts';
import { RepeatedParquetColumnError } from './parquet-column-errors.ts';
import type { ParquetFolderFile } from './parquet-folder-file.ts';

export interface ParquetFileColumns {
  // That of the file whose columns these are. An open that gives another one has
  // a file that was replaced since, whose columns can be others.
  readonly fingerprint: string;
  readonly columns: readonly ParquetField[];
  // What its writer says of it, as the footer has it: GeoParquet and pandas
  // describe the columns here. A key may repeat.
  readonly keyValueMetadata: readonly ParquetKeyValue[];
}

export interface ParquetFolderColumns {
  // The columns of every file, united by name in the order of first appearance.
  readonly merged: readonly ParquetField[];
  // The columns that each file has itself, by its `id`. A value that a row group
  // gives is of the type here, and not of the merged one.
  readonly byFile: ReadonlyMap<string, ParquetFileColumns>;
  // The partition keys that a merged column has the name of too, in the order of
  // the keys. Both are here: which of them a row gets is not decided.
  readonly clashes: readonly string[];
}

// The files of a folder at one moment.
export class ParquetListing {
  // Which folder was at the root. When it is not that of the last listing, and
  // this one has no files but those below `attachedFolders`, an empty folder is in
  // the place of the last one, such as the mount point of a disk that is not
  // mounted, and the files were not deleted.
  readonly identity: string;
  // Each folder below the root that can go away without it, by its path. Only
  // folders that a glob goes into, or that hold a file of a manifest, are here, in
  // the order of their paths. When the last listing had files below such a path,
  // and this one has none there:
  // - Another identity at the path is another folder, such as the empty mount
  //   point of a disk that is not mounted. The files can be away with their disk.
  // - No entry at the path, where the last one was a device: the disk can be away,
  //   also when its empty mount point is still there.
  // - No entry at the path, where the last one was a link: the link was deleted,
  //   and its files with it. One whose disk is away is still there.
  // When a folder above it is here and is away too, that one decides. None of
  // this is about a manifest: a file that it names and that is away fails the
  // listing, and one that it does not name any more is not wanted.
  readonly attachedFolders: ReadonlyMap<string, AttachedFolder>;
  // In the byte order of their paths, or in the order of the manifest.
  readonly files: readonly ParquetFolderFile[];
  // The keys of the folders `key=value` that hold the files, in the order of the
  // path, or those of the manifest, sorted. None for a set that is not
  // partitioned. Each file has its values, in the same order.
  readonly partitionKeys: readonly string[];

  constructor(
    identity: string,
    attachedFolders: ReadonlyMap<string, AttachedFolder>,
    { partitionKeys, files }: PartitionedFiles,
  ) {
    this.identity = identity;
    this.attachedFolders = attachedFolders;
    this.partitionKeys = partitionKeys;
    this.files = files;
  }

  // Reads the footer of every file, and no row.
  async columns(options?: ParquetReadOptions): Promise<ParquetFolderColumns> {
    const files: FieldsInFile[] = [];
    const byFile = new Map<string, ParquetFileColumns>();
    for (const file of this.files) {
      await using opened = await file.open(options);
      const {
        fingerprint,
        parquet: { columns, keyValueMetadata },
      } = opened;
      refuseRepeated(file.path, columns);
      files.push({ file: file.path, fields: columns });
      byFile.set(file.id, { fingerprint, columns, keyValueMetadata });
    }
    const merged = mergedFields(files);
    return {
      merged,
      byFile,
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

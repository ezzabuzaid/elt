import type { FieldSchema } from '@eltjs/elt';
import type {
  ParquetFileColumns,
  ParquetListing,
} from '@eltjs/sdk-parquet-files';

// The files that a manifest names. The listing fails for one that is away, so one
// that is not in it is not wanted any more.
interface ManifestFiles {
  readonly kind: 'manifest';
  readonly listing: ParquetListing;
}

interface ScannedFolder extends Pick<
  ParquetListing,
  'identity' | 'attachedFolders'
> {
  readonly root: string;
}

// The files that a scan of a folder found. One that is not in the listing can be
// deleted, or away with its disk: `found` tells which.
export interface ScannedFiles {
  readonly kind: 'scan';
  readonly listing: ParquetListing;
  // What the scan saw of the root and of each folder below it that can go away
  // without it, also of one with no file of the table now.
  readonly found: ScannedFolder;
  // What the scan looked for, such as the `globs` ["*.parquet"]. The error for a
  // scan that found nothing tells the user to check it.
  readonly wanted: {
    readonly what: string;
    readonly values: readonly string[];
  };
}

export type TableFiles = ManifestFiles | ScannedFiles;

// A set of Parquet files whose rows are one stream.
export interface ParquetTable {
  // Of the stream, for whoever reads its rows.
  readonly description: string;
  // The partition keys that are in the primary key, before the file and the
  // place of the row. A table that has one file under two values needs them.
  readonly keyPartitions: readonly string[];

  // What the stream declares for the value that each file has for the key.
  partitionField(key: string): FieldSchema;

  // What the table format says of its columns beside their types: a sentence for
  // the description of the field, by the name of the column in the files. `files`
  // has the footer of each file, for a format that says it there.
  columnComments(
    files: readonly ParquetFileColumns[],
  ): ReadonlyMap<string, string>;

  // The files as the disk has them now. The pass deletes the rows of each file
  // that is not among them.
  list(options: { readonly signal?: AbortSignal }): Promise<TableFiles>;
}

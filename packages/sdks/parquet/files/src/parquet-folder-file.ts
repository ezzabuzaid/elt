import { stat } from 'node:fs/promises';
import { join } from 'node:path';

import {
  type ParquetFile,
  type ParquetReadOptions,
  openParquet,
} from '@eltjs/codec-parquet';

import type { ParquetPartition } from './hive-partitions.ts';

// One file of a listing.
export class ParquetFolderFile {
  // Relative to the root, with `/` between its folders.
  readonly path: string;
  // Its value for each partition key of the listing. Empty for a set that is not
  // partitioned.
  readonly partition: ParquetPartition;
  readonly #root: string;

  constructor(root: string, path: string, partition: ParquetPartition) {
    this.#root = root;
    this.path = path;
    this.partition = partition;
  }

  // Rejects with the ENOENT of the file system for a file that went away after
  // the listing. The signal stops this and every later read of the file.
  async open(options?: ParquetReadOptions): Promise<OpenParquetFolderFile> {
    const path = join(this.#root, this.path);
    // The stat comes first. A file that is replaced after it gives the new
    // content under the old time, so the next pass reads it once more. The other
    // order gives the old content under the new time, which no pass corrects when
    // the two footers are equal.
    const { size, mtimeNs } = await stat(path, { bigint: true });
    const parquet = await openParquet(path, options);
    return new OpenParquetFolderFile(
      parquet,
      `${size}:${mtimeNs}:${parquet.footerDigest}`,
    );
  }
}

// It holds the file open until it is disposed.
export class OpenParquetFolderFile implements AsyncDisposable {
  readonly parquet: ParquetFile;
  // Another one when the content of the file is another. It has no device, inode
  // or change time, since a plain copy of the folder changes those. It does not
  // see a rewrite that keeps the size, the modification time and every byte of
  // the footer. Statistics do not close that: they have the smallest and the
  // largest value of a column, so a value that is neither can change. The time
  // stays when a tool sets a fixed one, or when the file system rounds it.
  readonly fingerprint: string;

  constructor(parquet: ParquetFile, fingerprint: string) {
    this.parquet = parquet;
    this.fingerprint = fingerprint;
  }

  [Symbol.asyncDispose](): Promise<void> {
    return this.parquet[Symbol.asyncDispose]();
  }
}

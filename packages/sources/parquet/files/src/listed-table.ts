import type { FieldSchema } from '@eltjs/elt';
import {
  type ListedParquetFile,
  type ParquetFileColumns,
  ParquetFolder,
} from '@eltjs/sdk-parquet-files';

import type { ParquetTable, TableFiles } from './parquet-table.ts';

export interface ListedTableOptions {
  // Of the stream, for whoever reads its rows.
  readonly description: string;
  // An absolute path.
  readonly root: string;
  readonly files: readonly [ListedParquetFile, ...ListedParquetFile[]];
  // The partition keys that are in the primary key, in their order in it. A
  // manifest that lists one path twice needs those that tell the two apart.
  readonly keyPartitions: readonly string[];
}

// The files that a manifest names. A variant whose list a scan of the folder made
// gives them as a scan.
export class ListedTable implements ParquetTable {
  readonly description: string;
  readonly keyPartitions: readonly string[];
  readonly #folder: ParquetFolder;

  // Throws a TypeError when the key partitions do not tell the files apart: two
  // rows would have one key, and each pass would fail for a reason that names no
  // file.
  constructor({ description, root, files, keyPartitions }: ListedTableOptions) {
    const refuse = (path: string, reason: string) =>
      new TypeError(
        `The table ${JSON.stringify(description)} lists the file ${JSON.stringify(path)} ${reason}`,
      );
    const places = new Set<string>();
    for (const { path, partition } of files) {
      const values = new Map(Object.entries(partition));
      for (const key of keyPartitions)
        if (!values.has(key))
          throw refuse(
            path,
            `with no value for its key partition ${JSON.stringify(key)}`,
          );
      const place = JSON.stringify([
        path,
        ...keyPartitions.map((key) => values.get(key)),
      ]);
      if (places.has(place))
        throw refuse(
          path,
          `twice with the same values of its key partitions ${JSON.stringify(keyPartitions)}`,
        );
      places.add(place);
    }
    this.description = description;
    this.keyPartitions = keyPartitions;
    this.#folder = new ParquetFolder({ root, files });
  }

  partitionField(key: string): FieldSchema {
    return {
      type: 'string',
      description: `The value of ${JSON.stringify(key)} that the list of the files gives the file.`,
    };
  }

  // The entries of a manifest say nothing of the columns.
  columnComments(
    _files: readonly ParquetFileColumns[],
  ): ReadonlyMap<string, string> {
    return new Map();
  }

  async list(options: { readonly signal?: AbortSignal }): Promise<TableFiles> {
    return { kind: 'manifest', listing: await this.#folder.list(options) };
  }
}

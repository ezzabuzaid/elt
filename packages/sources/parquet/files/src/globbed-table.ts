import type { FieldSchema } from '@eltjs/elt';
import { ParquetFolder } from '@eltjs/sdk-parquet-files';

import type { ParquetTable, TableFiles } from './parquet-table.ts';

export interface GlobbedTableOptions {
  // Of the stream, for whoever reads its rows.
  readonly description: string;
  // An absolute path.
  readonly root: string;
  readonly globs: readonly [string, ...string[]];
}

// The files that globs find. Only the folder says which files there are, so an
// empty one can be a disk that is away.
export class GlobbedTable implements ParquetTable {
  readonly description: string;
  // A glob finds each file once.
  readonly keyPartitions = [];
  readonly root: string;
  readonly globs: readonly [string, ...string[]];
  readonly folder: ParquetFolder;

  constructor({ description, root, globs }: GlobbedTableOptions) {
    this.description = description;
    this.root = root;
    this.globs = globs;
    this.folder = new ParquetFolder({ root, globs });
  }

  partitionField(key: string): FieldSchema {
    return {
      type: ['string', 'null'],
      description: `The text after "${key}=" in the name of a folder that has the file.`,
    };
  }

  // The files can be of any writer, so nothing says how to read their metadata.
  columnComments(): ReadonlyMap<string, string> {
    return new Map();
  }

  async list(options: { readonly signal?: AbortSignal }): Promise<TableFiles> {
    const listing = await this.folder.list(options);
    const { identity, attachedFolders } = listing;
    return {
      kind: 'scan',
      listing,
      found: { root: this.folder.root, identity, attachedFolders },
      wanted: { what: 'globs', values: this.globs },
    };
  }
}

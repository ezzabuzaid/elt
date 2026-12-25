import type {
  ResolvedConfig,
  WrittenListing,
} from '@eltjs/sdk-hugging-face-dataset';
import type { TableFiles } from '@eltjs/source-parquet-files/parquet-files-source';

import { ConfigTable } from './config-table.ts';

export interface WrittenConfigTableOptions {
  // What the host calls the dataset.
  readonly dataset: string;
  // The scan that found the files of the config.
  readonly listing: WrittenListing;
  readonly config: ResolvedConfig;
}

// One config of a folder that a program wrote. No manifest names its files, so
// one that the scan did not find can be away with its disk.
export class WrittenConfigTable extends ConfigTable {
  readonly #scan: WrittenListing;
  readonly #config: string;

  constructor({ dataset, listing, config }: WrittenConfigTableOptions) {
    super({ dataset, root: listing.root, config });
    this.#scan = listing;
    this.#config = config.name;
  }

  // The folders are those of the scan and not those of the listing here: this one
  // goes only into the folders of the files that the scan found, and a disk that
  // came back between the two would hide that its files are not among them.
  override async list(options: {
    readonly signal?: AbortSignal;
  }): Promise<TableFiles> {
    const { listing } = await super.list(options);
    return {
      kind: 'scan',
      listing,
      found: this.#scan,
      wanted: { what: 'config', values: [this.#config] },
    };
  }
}

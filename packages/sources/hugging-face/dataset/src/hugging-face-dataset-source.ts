import type { ExtractionCoverage, FailureType, Stream } from '@eltjs/elt';
import {
  CachedDataset,
  ConfigSelection,
  type DatasetListing,
  DatasetUnavailableError,
  type HuggingFaceDataset,
  HuggingFaceDatasetVersion,
  IncompleteDatasetError,
  RefusedDatasetError,
  type ResolvedConfig,
  WrittenListing,
} from '@eltjs/sdk-hugging-face-dataset';
import { MissingListedFileError } from '@eltjs/sdk-parquet-files';
import { ParquetSource } from '@eltjs/source-parquet-files/parquet-files-source';

import { ConfigTable } from './config-table.ts';
import { WrittenConfigTable } from './written-config-table.ts';

export interface HuggingFaceDatasetSourceOptions {
  // What the host calls the dataset. The checkpoints are kept under it, so a new
  // revision, or a dataset that moves on the disk, keeps them.
  readonly name: string;
  readonly dataset: HuggingFaceDataset;
  // The configs that are streams. Left out: every config.
  readonly configs?: readonly [string, ...string[]];
}

// A Hugging Face dataset that is on this disk: a stream for each config. The rows
// of a file that a new revision does not have any more are deleted.
export class HuggingFaceDatasetSource extends ParquetSource {
  readonly identity: string;
  readonly #name: string;
  readonly #dataset: HuggingFaceDataset;
  readonly #selection: ConfigSelection;
  // Of the last read. A stream is there only after a read.
  #undeclared: readonly string[] = [];

  constructor({ name, dataset, configs }: HuggingFaceDatasetSourceOptions) {
    super();
    this.identity = `hugging-face:${name}`;
    this.#name = name;
    this.#dataset = dataset;
    this.#selection = new ConfigSelection(configs);
  }

  override coverage({ name }: Stream): ExtractionCoverage {
    const description =
      'Every row of the Parquet files of each split of the config. `undeclared` has the data files that no config named when the source last read the dataset: their rows are in no stream.';
    const undeclared = this.#undeclared;
    if (this.#dataset instanceof CachedDataset)
      return {
        description: `${description} \`revision\` is the one that the host asks for: a commit, or a branch or a tag, which can lead to another commit in each pass.`,
        selection: {
          config: name,
          revision: this.#dataset.revision,
          undeclared,
        },
      };
    return { description, selection: { config: name, undeclared } };
  }

  // `hf` writes the listing of a commit before it brings the files, so a file
  // that is not there comes with a later try. A file can also go away between the
  // check of the dataset and the listing of the table.
  override failureType(error: unknown): FailureType {
    if (
      error instanceof IncompleteDatasetError ||
      error instanceof MissingListedFileError
    )
      return 'transient';
    if (
      error instanceof RefusedDatasetError ||
      error instanceof DatasetUnavailableError
    )
      return 'config';
    return super.failureType(error);
  }

  // One read for all the configs, so they are all of one commit.
  protected override async tables(options: { readonly signal?: AbortSignal }) {
    const revision = await this.#dataset.read(options);
    const tables = new Map(
      revision
        .select(this.#selection)
        .map((config) => [config.name, this.#table(revision.listing, config)]),
    );
    this.#undeclared = revision.undeclared;
    return tables;
  }

  protected override versions(streams: readonly Stream[]) {
    return [{ gauge: new HuggingFaceDatasetVersion(this.#dataset), streams }];
  }

  #table(listing: DatasetListing, config: ResolvedConfig): ConfigTable {
    const dataset = this.#name;
    return listing instanceof WrittenListing
      ? new WrittenConfigTable({ dataset, listing, config })
      : new ConfigTable({ dataset, root: listing.root, config });
  }
}

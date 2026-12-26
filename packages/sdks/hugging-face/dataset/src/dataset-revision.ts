import { DatasetCard, RefusedCardError } from '@zukhruf/hugging-face';

import { ConfigSelection } from './config-selection.ts';
import type { DatasetListing } from './dataset-listing.ts';
import type { DatasetReference } from './dataset-reference.ts';
import { isParquetPath } from './parquet-path.ts';
import type { PlacedConfig } from './placed-config.ts';
import { placeFiles } from './placed-files.ts';
import {
  type ConfigProblem,
  RefusedDatasetError,
} from './refused-dataset-error.ts';
import type { ResolvedConfig, RevisionConfig } from './revision-config.ts';
import { ShardSets } from './shard-sets.ts';
import { WrittenListing } from './written-listing.ts';

export const README = 'README.md';
export const STANDALONE_YAML = '.huggingface.yaml';

// What one pass reads: the files, the texts and the configs of one commit.
export class DatasetRevision {
  // As the caller asked for it, for the errors.
  readonly dataset: DatasetReference;
  readonly listing: DatasetListing;
  // The text of README.md, the card. undefined when the dataset has none.
  readonly readme: string | undefined;
  // The text of .huggingface.yaml, whose keys replace those of the card.
  readonly standaloneYaml: string | undefined;
  // Every config, in the order of the card, also a refused one and one with files
  // that are not downloaded yet. A dataset whose card has none has the one
  // `default`.
  readonly configs: readonly RevisionConfig[];
  // The data files that no config has, sorted. A Parquet file that `datasets`
  // passes over by its name, such as a hidden one, is here too, and so is one that
  // a search by names leaves out, for which it refuses its config.
  readonly undeclared: readonly string[];

  // Throws a RefusedDatasetError for a card that breaks a rule of its format.
  constructor({
    dataset,
    listing,
    readme,
    standaloneYaml,
  }: Pick<
    DatasetRevision,
    'dataset' | 'listing' | 'readme' | 'standaloneYaml'
  >) {
    this.dataset = dataset;
    this.listing = listing;
    this.readme = readme;
    this.standaloneYaml = standaloneYaml;
    // Of all the paths, also the missing ones: without them a split would lose
    // files while a download runs.
    const { configs, undeclared } = placeFiles(this.#card(), listing.paths);
    // The listing of a commit names every shard, also one that is not on the disk.
    // A folder that a program wrote has only the names of its files.
    const shards =
      listing instanceof WrittenListing
        ? new ShardSets(listing.paths)
        : undefined;
    this.configs = configs.map((config) => this.#config(config, shards));
    this.undeclared = undeclared;
  }

  // The selected configs with their files, all of them on this disk below the
  // root of the listing. Throws a RefusedDatasetError for a selected config that
  // is refused or is not there, and an IncompleteDatasetError that names the
  // missing files of the selected configs. Those of the others stop nothing.
  select(
    selection: ConfigSelection = new ConfigSelection(),
  ): readonly ResolvedConfig[] {
    const configs = selection.of(this).map((config) => {
      if (config.kind === 'refused')
        throw new RefusedDatasetError(this.dataset, config.problems[0]);
      return config;
    });
    const paths = configs.flatMap(({ files }) => files.map(({ path }) => path));
    this.listing.locate([...new Set(paths)]);
    return configs;
  }

  #card(): DatasetCard {
    try {
      const card = DatasetCard.parse(README, this.readme ?? '');
      return this.standaloneYaml === undefined
        ? card
        : card.replacedBy(STANDALONE_YAML, this.standaloneYaml);
    } catch (error) {
      if (error instanceof RefusedCardError)
        throw new RefusedDatasetError(
          this.dataset,
          { kind: 'refused-card', reason: error.message },
          { cause: error },
        );
      throw error;
    }
  }

  #config(config: PlacedConfig, shards: ShardSets | undefined): RevisionConfig {
    if (config.kind === 'refused') return config;
    const { name, splits } = config;
    const gaps = Array.from(splits, ([split, paths]) =>
      (shards?.gaps(paths) ?? []).map((each) => ({
        kind: 'missing-shard' as const,
        config: name,
        split,
        ...each,
      })),
    ).flat();
    // Before the gaps, and before a caller looks for a missing file: neither a
    // shard nor a download makes a file of another format readable.
    const [problem, ...otherProblems] = [
      ...this.#otherFormats(name, [...splits.values()].flat()),
      ...gaps,
    ];
    if (problem !== undefined)
      return { kind: 'refused', name, problems: [problem, ...otherProblems] };
    const [file, ...otherFiles] = Array.from(splits, ([split, paths]) =>
      Array.from(new Set(paths), (path) => ({ path, partition: { split } })),
    ).flat();
    if (file === undefined) {
      const none = {
        kind: 'no-data-files' as const,
        config: name,
        message: `The config "${name}" names no data_files, and the search of datasets finds no data file`,
      };
      return { kind: 'refused', name, problems: [none] };
    }
    return { kind: 'resolved', name, files: [file, ...otherFiles] };
  }

  #otherFormats(
    config: string,
    paths: readonly string[],
  ): readonly ConfigProblem[] {
    const [file, ...others] = new Set(
      paths.filter((path) => !isParquetPath(path)),
    );
    return file === undefined
      ? []
      : [{ kind: 'not-parquet', config, files: [file, ...others] }];
  }
}

import type { DataFilesProblem } from '@zukhruf/hugging-face';

import type { DatasetReference } from './dataset-reference.ts';
import type { ShardGap } from './shard-sets.ts';
import { shownNames } from './shown-names.ts';

// Why the files of one config are not known, or cannot be read.
export type ConfigProblem =
  | DataFilesProblem
  // In a folder that a program wrote: a shard that is not there looks like a
  // deleted file.
  | ({
      readonly kind: 'missing-shard';
      readonly config: string;
      readonly split: string;
    } & ShardGap)
  // Data files that `datasets` does not read as Parquet, each one of them.
  | {
      readonly kind: 'not-parquet';
      readonly config: string;
      readonly files: readonly [string, ...string[]];
    }
  // In a dataset with no configs in its card: every file of the split that is no
  // Parquet, when `datasets` can take the format of the split from them.
  | {
      readonly kind: 'mixed-formats';
      readonly config: string;
      readonly split: string;
      readonly files: readonly [string, ...string[]];
    };

export type DatasetProblem =
  | ConfigProblem
  // README.md or .huggingface.yaml breaks a rule of its format, so nothing is
  // known of any config. The cause of the error is the RefusedCardError.
  | { readonly kind: 'refused-card'; readonly reason: string }
  // A selection names a config that is not there. `configs` has those that are.
  | {
      readonly kind: 'unknown-config';
      readonly config: string;
      readonly configs: readonly string[];
    };

// The dataset is on this disk, and what it says does not give the files that the
// caller wants. Another read of the same files is refused too.
export class RefusedDatasetError extends Error {
  override readonly name = 'RefusedDatasetError';
  readonly dataset: DatasetReference;
  readonly problem: DatasetProblem;

  constructor(
    dataset: DatasetReference,
    problem: DatasetProblem,
    options?: ErrorOptions,
  ) {
    super(
      `The dataset ${describeDataset(dataset)} is refused: ${describeProblem(problem)}`,
      options,
    );
    this.dataset = dataset;
    this.problem = problem;
  }
}

function describeDataset(dataset: DatasetReference): string {
  switch (dataset.kind) {
    case 'cached':
      return `${JSON.stringify(dataset.repository)} at the revision ${JSON.stringify(dataset.revision)}`;
    case 'folder':
      return `in the folder ${JSON.stringify(dataset.root)}`;
  }
}

function describeProblem(problem: DatasetProblem): string {
  switch (problem.kind) {
    case 'refused-card':
      return `its author has to correct the card. ${problem.reason}`;
    case 'unknown-config':
      return `it has no config ${JSON.stringify(problem.config)}. Its configs are ${problem.configs.map((name) => JSON.stringify(name)).join(', ')}`;
    default:
      return `its config ${JSON.stringify(problem.config)} ${describeConfigProblem(problem)}. Leave the config out, or correct the dataset`;
  }
}

function describeConfigProblem(problem: ConfigProblem): string {
  switch (problem.kind) {
    case 'unmatched-pattern':
      return `has the path ${JSON.stringify(problem.pattern)} for the split ${JSON.stringify(problem.split)}, and no data file is there`;
    case 'unsupported-pattern':
      return `has the glob ${JSON.stringify(problem.pattern)} for the split ${JSON.stringify(problem.split)}, which readers do not agree on`;
    case 'unsupported-data-dir':
      return `has the data_dir ${JSON.stringify(problem.dataDir)}, which readers do not agree on`;
    case 'unplaced-files':
      return `has no data_files, and a search by the names that \`datasets\` knows gives no split to ${shownNames(problem.files)}`;
    case 'unsupported-files':
      return `is no table: it has ${shownNames(problem.files)}`;
    case 'refused-split-name':
      return `gets the split ${JSON.stringify(problem.split)} from the name of ${JSON.stringify(problem.file)}, and a split cannot have that name`;
    case 'no-data-files':
      return 'has no data file';
    case 'not-parquet':
      return `has files that are no Parquet: ${shownNames(problem.files)}`;
    case 'mixed-formats':
      return `has no data_files, and \`datasets\` reads a split by its most common suffix, which is not \`.parquet\` in the split ${JSON.stringify(problem.split)} with ${shownNames(problem.files)}`;
    case 'missing-shard':
      return `has ${JSON.stringify(problem.file)} in the split ${JSON.stringify(problem.split)}, and not the shards ${shownNames(problem.missing.map((number) => String(number).padStart(5, '0')))} of that set`;
  }
}

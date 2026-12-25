import type { ConfigProblem } from './refused-dataset-error.ts';

// A file of a config, in the shape of an entry of a manifest: a path, and the
// value that all its rows have for a column that is not in the file.
export interface SplitFile {
  // Relative to the root of the dataset, with `/` between its folders.
  readonly path: string;
  readonly partition: { readonly split: string };
}

export interface ResolvedConfig {
  readonly kind: 'resolved';
  readonly name: string;
  // Split after split. A file of two splits is here once for each of them, and
  // one that two patterns of one split match is here once.
  readonly files: readonly [SplitFile, ...SplitFile[]];
}

export interface RefusedConfig {
  readonly kind: 'refused';
  readonly name: string;
  readonly problems: readonly [ConfigProblem, ...ConfigProblem[]];
}

export type RevisionConfig = ResolvedConfig | RefusedConfig;

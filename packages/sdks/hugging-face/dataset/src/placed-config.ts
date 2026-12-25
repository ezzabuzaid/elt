import type { ConfigFiles, DatasetCard } from '@zukhruf/hugging-face';

import { isParquetPath } from './parquet-path.ts';
import type { RefusedConfig } from './revision-config.ts';

export interface PlacedFiles {
  readonly kind: 'resolved';
  readonly name: string;
  readonly splits: ReadonlyMap<string, readonly string[]>;
}

export type PlacedConfig = PlacedFiles | RefusedConfig;

export function unplacedFiles(config: PlacedConfig): readonly string[] {
  return config.kind === 'resolved'
    ? []
    : config.problems.flatMap((problem) =>
        problem.kind === 'unplaced-files' ? problem.files : [],
      );
}

// The rule of the search that wins does not match the files that it leaves out, so
// the same one wins without them. They stay in the paths of the other configs,
// which can name them.
export function withoutOtherFormats(
  config: ConfigFiles,
  card: DatasetCard,
  paths: readonly string[],
): ConfigFiles {
  const others = new Set(
    unplacedFiles(config).filter((path) => !isParquetPath(path)),
  );
  if (others.size === 0) return config;
  const kept = paths.filter((path) => !others.has(path));
  return card.resolve(kept).config(config.name) ?? config;
}

import type { DatasetCard } from '@zukhruf/hugging-face';

import { readAsParquet } from './inferred-format.ts';
import { isParquetPath } from './parquet-path.ts';
import {
  type PlacedConfig,
  unplacedFiles,
  withoutOtherFormats,
} from './placed-config.ts';
import { SearchArea, wholeDataset } from './search-area.ts';
import { shownNames } from './shown-names.ts';

// The files of each config by the rules of `@zukhruf/hugging-face`, for a caller
// that reads only Parquet and deletes the rows of a file that is in no config. So
// a search by names refuses its config for each Parquet file that it leaves out,
// also one that `datasets` passes over, and for no file of another format.
export function placeFiles(
  card: DatasetCard,
  paths: readonly string[],
): {
  readonly configs: readonly PlacedConfig[];
  readonly undeclared: readonly string[];
} {
  const { configs, undeclared } = card.resolve(paths);
  const read = configs.map((each) => {
    const config = withoutOtherFormats(each, card, paths);
    return card.configs.length === 0 && config.kind === 'resolved'
      ? readAsParquet(config, card, paths)
      : { config, leftOut: [] };
  });
  const held = new Set(
    read.flatMap(({ config }) =>
      config.kind === 'resolved' ? [...config.splits.values()].flat() : [],
    ),
  );
  const searched = searchAreas(card);
  const seen = new Set(
    [wholeDataset, ...searched.values()].flatMap((area) => area.seen(paths)),
  );
  const passedOver = paths.filter(
    (path) => isParquetPath(path) && !seen.has(path) && !held.has(path),
  );
  const left = new Set([
    ...undeclared,
    ...configs.flatMap(unplacedFiles),
    ...read.flatMap(({ leftOut }) => leftOut),
    ...passedOver,
  ]);
  return {
    configs: read.map(({ config }) =>
      refusedFor(searched.get(config.name)?.below(passedOver) ?? [], config),
    ),
    undeclared: paths.filter((path) => left.has(path) && !held.has(path)),
  };
}

// Of each config whose files a search finds, by the name of the config.
function searchAreas({
  configs,
}: DatasetCard): ReadonlyMap<string, SearchArea> {
  if (configs.length === 0) return new Map([['default', wholeDataset]]);
  return new Map(
    configs
      .filter(({ patterns }) => patterns === undefined)
      .map(({ name, dataDir }) => [name, new SearchArea(dataDir)]),
  );
}

function refusedFor(
  passedOver: readonly string[],
  config: PlacedConfig,
): PlacedConfig {
  const [file, ...files] =
    passedOver.length === 0
      ? []
      : [...unplacedFiles(config), ...passedOver].sort();
  if (file === undefined) return config;
  const unplaced = {
    kind: 'unplaced-files' as const,
    config: config.name,
    files: [file, ...files] as const,
    // Not a problem of the package, which has no word for a file that is passed
    // over.
    message: `the config ${JSON.stringify(config.name)} names no data_files, and the names of its files give no split to ${shownNames([file, ...files])}`,
  };
  const others =
    config.kind === 'resolved'
      ? []
      : config.problems.filter(
          // A folder whose only data files are passed over is not without one.
          ({ kind }) => kind !== 'unplaced-files' && kind !== 'no-data-files',
        );
  const [problem, ...problems] = [...others, unplaced];
  return {
    kind: 'refused',
    name: config.name,
    problems: [problem, ...problems],
  };
}

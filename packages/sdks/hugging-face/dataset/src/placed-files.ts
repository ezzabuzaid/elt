import {
  type ConfigFiles,
  DatasetCard,
  type DatasetFiles,
} from '@zukhruf/hugging-face';

import { isParquetPath } from './parquet-path.ts';

// No data file has a name with no suffix, so the config has none, and `undeclared`
// is every data file that `datasets` does not pass over by its name.
const claimsNothing = DatasetCard.parse(
  'README.md',
  '---\nconfigs:\n  - config_name: none\n    data_files: none\n---\n',
);

// The files of each config by the rules of `@zukhruf/hugging-face`, for a caller
// that reads only Parquet and deletes the rows of a file that is in no config. So
// a search by names refuses its config for each Parquet file that it leaves out,
// also one that `datasets` passes over, and for no file of another format.
export function placeFiles(
  card: DatasetCard,
  paths: readonly string[],
): Pick<DatasetFiles, 'configs' | 'undeclared'> {
  const { configs, undeclared } = card.resolve(paths);
  const placed = configs.map((config) =>
    withoutOtherFormats(config, card, paths),
  );
  const held = new Set(
    placed.flatMap((config) =>
      config.kind === 'resolved' ? [...config.splits.values()].flat() : [],
    ),
  );
  const searched = searchedFolders(card);
  const seen = new Set(
    ['', ...searched.values()].flatMap((folder) => seenIn(folder, paths)),
  );
  const passedOver = paths.filter(
    (path) => isParquetPath(path) && !seen.has(path) && !held.has(path),
  );
  const left = new Set([
    ...undeclared,
    ...configs.flatMap(unplacedFiles),
    ...passedOver,
  ]);
  return {
    configs: placed.map((config) => {
      const folder = searched.get(config.name);
      return folder === undefined
        ? config
        : refusedFor(
            passedOver.filter((path) => path.startsWith(folder)),
            config,
          );
    }),
    undeclared: paths.filter((path) => left.has(path) && !held.has(path)),
  };
}

function unplacedFiles(config: ConfigFiles): readonly string[] {
  return config.kind === 'resolved'
    ? []
    : config.problems.flatMap((problem) =>
        problem.kind === 'unplaced-files' ? problem.files : [],
      );
}

// The rule of the search that wins does not match the files that it leaves out, so
// the same one wins without them. They stay in the paths of the other configs,
// which can name them.
function withoutOtherFormats(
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

// The folder of each config whose files a search finds, by the name of the config:
// '' for the root, and any other one with a slash at its end.
function searchedFolders({
  configs,
}: DatasetCard): ReadonlyMap<string, string> {
  if (configs.length === 0) return new Map([['default', '']]);
  return new Map(
    configs
      .filter(({ patterns }) => patterns === undefined)
      .map(({ name, dataDir }) => [
        name,
        dataDir === undefined ? '' : `${dataDir}/`,
      ]),
  );
}

// The data files that a search of the folder looks at. A hidden part in the path
// of the folder itself hides none of them.
function seenIn(folder: string, paths: readonly string[]): readonly string[] {
  return claimsNothing
    .resolve(
      paths
        .filter((path) => path.startsWith(folder))
        .map((path) => path.slice(folder.length)),
    )
    .undeclared.map((path) => `${folder}${path}`);
}

function refusedFor(
  passedOver: readonly string[],
  config: ConfigFiles,
): ConfigFiles {
  const [file, ...files] =
    passedOver.length === 0
      ? []
      : [...unplacedFiles(config), ...passedOver].sort();
  if (file === undefined) return config;
  const unplaced = {
    kind: 'unplaced-files' as const,
    config: config.name,
    files: [file, ...files] as const,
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

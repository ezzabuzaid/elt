import { posix } from 'node:path';

import type { DatasetCard } from '@zukhruf/hugging-face';

import { isParquetPath } from './parquet-path.ts';
import {
  type PlacedConfig,
  type PlacedFiles,
  withoutOtherFormats,
} from './placed-config.ts';
import type { ConfigProblem } from './refused-dataset-error.ts';
import { wholeDataset } from './search-area.ts';

// FILES_TO_IGNORE (data_files.py:109 of datasets 5.2.0). The others of that list
// have the suffix of a data file, so `@zukhruf/hugging-face` passes over them.
const ignoredNames = new Set(['README.md', 'dummy_data.zip']);

// _ALL_METADATA_FILENAMES (load.py of datasets 5.2.0), which count only in a split
// that has nothing else.
const metadataNames = new Set([
  'latest_version_hint.json',
  'metadata.csv',
  'metadata.jsonl',
  'metadata.parquet',
]);

// The config of a dataset with no configs in its card, without the files of other
// formats that `datasets` leaves out of it. `datasets` reads each split in its most
// common format, fails when two splits differ, and then drops the other files
// (infer_module_for_data_files and LocalDatasetModuleFactory in load.py of 5.2.0).
// It drops none from a config of a card. So only this config is read as Parquet
// with other files in it, and only when `datasets` reads it so too.
export function readAsParquet(
  config: PlacedFiles,
  card: DatasetCard,
  paths: readonly string[],
): { readonly config: PlacedConfig; readonly leftOut: readonly string[] } {
  const files = [...config.splits.values()].flat();
  const leftOut = files.filter((path) => !isParquetPath(path));
  if (leftOut.length === 0 || leftOut.length === files.length)
    return { config, leftOut: [] };
  const everyFile = splitsOfEveryFile(card, paths);
  // The caller then refuses the config for its other formats.
  if (everyFile === undefined) return { config, leftOut: [] };
  const [problem, ...problems] = Array.from(everyFile, ([name, each]) =>
    new InferredSplit(name, each).problems(config.name),
  ).flat();
  if (problem !== undefined)
    return {
      config: {
        kind: 'refused',
        name: config.name,
        problems: [problem, ...problems],
      },
      leftOut: [],
    };
  const splits = Array.from(
    config.splits,
    ([split, each]) => [split, each.filter(isParquetPath)] as const,
  );
  return { config: { ...config, splits: new Map(splits) }, leftOut };
}

// Also the images, scripts and archives, which `@zukhruf/hugging-face` does not
// give: they count for `datasets`, and one alone can be a split. So each one is
// asked for under its name with the suffix of a data file. undefined when that name
// leaves a Parquet file over, as `test.txt` does for a file `test`.
function splitsOfEveryFile(
  card: DatasetCard,
  paths: readonly string[],
): ReadonlyMap<string, readonly string[]> | undefined {
  const known = new Set(wholeDataset.seen(paths.map(plainName)));
  const asked = new Map(
    paths.map((path) => [
      known.has(plainName(path)) || ignoredNames.has(posix.basename(path))
        ? path
        : `${path}.txt`,
      path,
    ]),
  );
  const names = [...asked.keys()];
  const [config] = card
    .resolve(names)
    .configs.map((each) => withoutOtherFormats(each, card, names));
  if (config?.kind !== 'resolved') return undefined;
  return new Map(
    Array.from(config.splits, ([split, each]) => [
      split,
      each.map((name) => asked.get(name) ?? name),
    ]),
  );
}

// Only the suffixes say whether a file is a data file, and only the rest of its path
// whether a search passes over it.
function plainName(path: string): string {
  return ['file', ...suffixes(path)].join('.');
}

function suffixes(path: string): readonly string[] {
  return posix.basename(path).split('.').slice(1);
}

// Every file that the search gives to a split. One of two patterns is there twice,
// and counts twice for `datasets` too.
class InferredSplit {
  readonly #name: string;
  readonly #files: readonly string[];

  constructor(name: string, files: readonly string[]) {
    this.#name = name;
    this.#files = files;
  }

  // Empty when `datasets` reads the Parquet files of the split and no other one.
  problems(config: string): readonly ConfigProblem[] {
    const others = this.#files.filter((path) => !isParquetPath(path));
    if (!this.#isMostlyParquet()) {
      const [file, ...more] = new Set(others);
      return file === undefined
        ? []
        : [
            {
              kind: 'mixed-formats',
              config,
              split: this.#name,
              files: [file, ...more],
            },
          ];
    }
    // `datasets` reads these as Parquet too (DataFilesList.filter in
    // data_files.py), so without them the split is not whole.
    const [file, ...more] = new Set(
      others.filter((path) =>
        /\.(?:parquet|geoparquet|gpq|zip)(?:\..+)?$/.test(path),
      ),
    );
    return file === undefined
      ? []
      : [{ kind: 'not-parquet', config, files: [file, ...more] }];
  }

  // infer_module_for_data_files_list (load.py of datasets 5.2.0): `.parquet` wins a
  // draw, and `.geoparquet` and `.gpq` do not. `datasets` skips a suffix that it
  // does not know, such as `.py`. Its list has 148 of them and grows, so here each
  // one counts: that can refuse a split that `datasets` reads as Parquet, and
  // cannot take one that it reads as something else.
  #isMostlyParquet(): boolean {
    const data = this.#files.filter(
      (path) => !metadataNames.has(posix.basename(path)),
    );
    const counted = data.some((path) => suffixes(path).length > 0)
      ? data
      : this.#files;
    const {
      parquet = [],
      geoparquet = [],
      gpq = [],
      ...others
    } = Object.groupBy(
      counted.flatMap(suffixes).map((suffix) => suffix.toLowerCase()),
      (suffix) => suffix,
    );
    const most = Math.max(
      0,
      ...Object.values(others).map((each) => each?.length ?? 0),
    );
    return (
      (parquet.length > 0 && parquet.length >= most) ||
      Math.max(geoparquet.length, gpq.length) > most
    );
  }
}

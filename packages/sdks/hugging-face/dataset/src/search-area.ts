import { DatasetCard } from '@zukhruf/hugging-face';

// Where the search of a config with no `data_files` looks for its files: below its
// `data_dir`, which can be a glob, or in the whole dataset.
// `@zukhruf/hugging-face` exports no matcher, so a card that asks for everything
// there gives its answer.
export class SearchArea {
  readonly #everything: DatasetCard;

  constructor(dataDir: string | undefined) {
    const lines = [
      '  - config_name: everything',
      '    data_files: "**"',
      ...(dataDir === undefined
        ? []
        : [`    data_dir: ${JSON.stringify(dataDir)}`]),
    ];
    this.#everything = DatasetCard.parse(
      'README.md',
      ['---', 'configs:', ...lines, '---', ''].join('\n'),
    );
  }

  // The data files that the search looks at. A hidden part in the `data_dir`
  // itself hides none of them.
  seen(paths: readonly string[]): readonly string[] {
    return this.#everything
      .resolve(paths)
      .configs.flatMap((config) =>
        config.kind === 'resolved' ? [...config.splits.values()].flat() : [],
      );
  }

  // Also the files that the search passes over by their names.
  below(paths: readonly string[]): readonly string[] {
    const seen = new Set(this.seen(paths.flatMap(probes)));
    return paths.filter((path) =>
      probes(path).some((probe) => seen.has(probe)),
    );
  }
}

export const wholeDataset = new SearchArea(undefined);

// A file with a plain name in each folder that the path is in.
function probes(path: string): readonly string[] {
  const folders = path.split('/').slice(0, -1);
  return [undefined, ...folders].map((_, depth) =>
    [...folders.slice(0, depth), 'probe.parquet'].join('/'),
  );
}

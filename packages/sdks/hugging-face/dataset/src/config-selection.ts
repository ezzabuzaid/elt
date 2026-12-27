import type { DatasetRevision } from './dataset-revision.ts';
import { RefusedDatasetError } from './refused-dataset-error.ts';
import type { RevisionConfig } from './revision-config.ts';

// The configs that a caller wants of each revision.
export class ConfigSelection {
  // undefined for every config that a revision has.
  readonly #names: ReadonlySet<string> | undefined;

  constructor(names?: readonly [string, ...string[]]) {
    if (names?.length === 0)
      throw new TypeError(
        'The selection of configs is empty: name one, or leave the names out for every config',
      );
    this.#names = names === undefined ? undefined : new Set(names);
  }

  // Those of the configs that are wanted, in the order of the configs. Throws a
  // RefusedDatasetError for a name that none of them has.
  of({
    dataset,
    configs,
  }: Pick<DatasetRevision, 'dataset' | 'configs'>): readonly RevisionConfig[] {
    const wanted = this.#names;
    if (wanted === undefined) return configs;
    const names = configs.map(({ name }) => name);
    for (const config of wanted)
      if (!names.includes(config))
        throw new RefusedDatasetError(
          dataset,
          { kind: 'unknown-config', config, configs: names },
          `it has no config ${JSON.stringify(config)}. Its configs are ${names.map((name) => JSON.stringify(name)).join(', ')}`,
        );
    return configs.filter(({ name }) => wanted.has(name));
  }
}

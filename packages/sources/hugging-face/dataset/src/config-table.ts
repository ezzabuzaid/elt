import type { FieldSchema } from '@eltjs/elt';
import {
  type ResolvedConfig,
  parseDatasetFeatures,
} from '@eltjs/sdk-hugging-face-dataset';
import type { ParquetFileColumns } from '@eltjs/sdk-parquet-files';
import { ListedTable } from '@eltjs/source-parquet-files/parquet-files-source';

import { featureComment } from './feature-comment.ts';

const disagreement = 'Its files do not agree on what its values mean.';

export interface ConfigTableOptions {
  // What the host calls the dataset.
  readonly dataset: string;
  // The folder that the paths of the files start from.
  readonly root: string;
  readonly config: ResolvedConfig;
}

// One config of a dataset. The split is in the key, since a file can be in two
// splits, and each of them then has its rows.
export class ConfigTable extends ListedTable {
  constructor({ dataset, root, config }: ConfigTableOptions) {
    super({
      description: `The rows of the config ${JSON.stringify(config.name)} of the Hugging Face dataset ${dataset}, each with its split.`,
      root,
      files: config.files,
      keyPartitions: ['split'],
    });
  }

  override partitionField(): FieldSchema {
    return {
      type: 'string',
      description:
        'The split that has the row, such as train, as the card of the dataset names it, or the names of its files when the card names none.',
    };
  }

  override columnComments(
    files: readonly ParquetFileColumns[],
  ): ReadonlyMap<string, string> {
    const said = Map.groupBy(
      files.flatMap((file) => this.#comments(file)),
      ([column]) => column,
    );
    return new Map(
      Array.from(said).flatMap(([column, comments]) => {
        const [comment, ...others] = new Set(comments.map(([, text]) => text));
        if (others.length > 0) return [[column, disagreement] as const];
        return comment === undefined ? [] : [[column, comment] as const];
      }),
    );
  }

  // Of each column of the file, also one that the features say nothing of: what
  // another file says is not true of its values. The features only describe, so a
  // text that nobody can read stops no load.
  #comments({
    columns,
    keyValueMetadata,
  }: ParquetFileColumns): readonly (readonly [
    column: string,
    comment: string | undefined,
  ])[] {
    const features = parseDatasetFeatures(keyValueMetadata);
    return columns.map(({ name }) => {
      const feature =
        features.kind === 'described' ? features.columns.get(name) : undefined;
      return [name, feature && featureComment(feature)];
    });
  }
}

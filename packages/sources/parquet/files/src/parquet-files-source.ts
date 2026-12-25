import type { ExtractionCoverage, Stream } from '@eltjs/elt';
import { ParquetFolderVersion } from '@eltjs/sdk-parquet-files';

import { GlobbedTable, type GlobbedTableOptions } from './globbed-table.ts';
import { ParquetSource } from './parquet-source.ts';

export { GlobbedTable, type GlobbedTableOptions } from './globbed-table.ts';
export { ListedTable, type ListedTableOptions } from './listed-table.ts';
export {
  ParquetFilesChangedError,
  UnstorableParquetValueError,
} from './parquet-files-errors.ts';
export { ParquetSource } from './parquet-source.ts';
export type { ParquetTable, TableFiles } from './parquet-table.ts';

export interface ParquetFilesSourceOptions {
  // What the host calls the folder. The checkpoints are kept under it, so a
  // folder that moves keeps them.
  readonly name: string;
  // An absolute path.
  readonly root: string;
  // The files of each stream, by its name.
  readonly streams: Readonly<
    Record<string, Pick<GlobbedTableOptions, 'globs'>>
  >;
}

// A folder of Parquet files that another program wrote. It must hold the full
// current set: the rows of a file that is not there any more are deleted.
export class ParquetFilesSource extends ParquetSource {
  readonly identity: string;
  readonly #tables: ReadonlyMap<string, GlobbedTable>;

  constructor({ name, root, streams }: ParquetFilesSourceOptions) {
    super();
    // No compiler checked the options of a host in JavaScript or from JSON.
    if (typeof root !== 'string')
      throw new TypeError(
        `The root of the source ${JSON.stringify(name)} is ${JSON.stringify(root)}, and has to be the absolute path of a folder, as a string`,
      );
    this.identity = `parquet:${name}`;
    this.#tables = new Map(
      Object.entries(streams).map(([stream, { globs }]) => {
        if (!isListOfTexts(globs))
          throw new TypeError(
            `The globs of the stream ${JSON.stringify(stream)} are ${JSON.stringify(globs)}, and have to be a list of one or more strings, such as ["*.parquet"]`,
          );
        return [
          stream,
          new GlobbedTable({
            description: `The rows of the Parquet files of ${stream}.`,
            root,
            globs,
          }),
        ];
      }),
    );
  }

  override coverage({ name }: Stream): ExtractionCoverage {
    const { root, globs } = this.#table(name);
    return {
      description:
        'Every row of the Parquet files in the folder that the globs take, also through symbolic links.',
      selection: { root, globs },
    };
  }

  protected override async tables() {
    return this.#tables;
  }

  protected override versions(streams: readonly Stream[]) {
    return streams.map((stream) => ({
      gauge: new ParquetFolderVersion(this.#table(stream.name).folder),
      streams: [stream],
    }));
  }

  #table(stream: string): GlobbedTable {
    const table = this.#tables.get(stream);
    if (table === undefined)
      throw new TypeError(`The source has no stream ${stream}`);
    return table;
  }
}

function isListOfTexts(value: unknown): boolean {
  return (
    Array.isArray(value) &&
    value.length > 0 &&
    value.every((item) => typeof item === 'string')
  );
}

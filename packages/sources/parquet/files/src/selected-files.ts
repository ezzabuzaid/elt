import type { ChangeSignal, ExtractionCoverage, Stream } from '@eltjs/elt';
import {
  ParquetFolder,
  type ParquetFolderOptions,
  ParquetFolderVersion,
} from '@eltjs/sdk-parquet-files';

import { refuseEmpty } from './folder-state.ts';
import { ParquetFilesStream } from './parquet-files-stream.ts';
import { StreamFields } from './stream-fields.ts';

const minute = 60_000;

// The files that the host selects for one stream.
export class SelectedFiles {
  readonly #name: string;
  readonly #options: ParquetFolderOptions;
  readonly #folder: ParquetFolder;

  constructor(name: string, options: ParquetFolderOptions) {
    // No compiler checked the options of a host in JavaScript or from JSON.
    if (!isListOfTexts(options.globs))
      throw new TypeError(
        `The globs of the stream ${JSON.stringify(name)} are ${JSON.stringify(options.globs)}, and have to be a list of one or more strings, such as ["*.parquet"]`,
      );
    this.#name = name;
    this.#options = options;
    this.#folder = new ParquetFolder(options);
  }

  // Reads the footer of every file. A set with no file is an error: with no
  // footer the stream would have no column, and a destination drops the columns
  // that a stream lost before the pass can find that the folder is away.
  async discover(signal: AbortSignal): Promise<ParquetFilesStream> {
    const listing = await this.#folder.list({ signal });
    refuseEmpty(this.#folder, this.#name, listing);
    return new ParquetFilesStream(
      this.#name,
      this.#folder,
      new StreamFields(
        this.#name,
        await listing.columns({ signal }),
        listing.partitionKeys,
      ),
    );
  }

  coverage(): ExtractionCoverage {
    const { root, globs } = this.#options;
    return {
      description:
        'Every row of the Parquet files in the folder that the globs take, also through symbolic links.',
      selection: { root, globs },
    };
  }

  changeSignal(stream: Stream): ChangeSignal {
    return {
      gauge: new ParquetFolderVersion(this.#folder),
      streams: [stream],
      interval: minute,
      timeout: minute,
    };
  }
}

function isListOfTexts(value: unknown): boolean {
  return (
    Array.isArray(value) &&
    value.length > 0 &&
    value.every((item) => typeof item === 'string')
  );
}

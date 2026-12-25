import { isErrno } from '@zukhruf/fs';

import {
  DamagedParquetError,
  EncryptedParquetError,
  NotParquetError,
  ParquetValueError,
  UnfinishedParquetError,
  UnsupportedParquetError,
} from '@eltjs/codec-parquet';
import {
  Catalog,
  type ChangeSignal,
  type CopyConfiguration,
  type ExtractionCoverage,
  type FailureType,
  type PartitionStates,
  Source,
  type SourceMessage,
  type Stream,
} from '@eltjs/elt';
import {
  ParquetColumnConflictError,
  type ParquetFolderOptions,
  ParquetFolderUnavailableError,
  RepeatedParquetColumnError,
} from '@eltjs/sdk-parquet-files';

import {
  ParquetFilesChangedError,
  TakenParquetNameError,
  UnstorableParquetValueError,
} from './parquet-files-errors.ts';
import type { ParquetFilesStream } from './parquet-files-stream.ts';
import { SelectedFiles } from './selected-files.ts';

export {
  ParquetFilesChangedError,
  TakenParquetNameError,
  UnstorableParquetValueError,
};

export interface ParquetFilesSourceOptions {
  // What the host calls the folder. The checkpoints are kept under it, so a
  // folder that moves keeps them.
  readonly name: string;
  // An absolute path.
  readonly root: string;
  // The files of each stream, by its name.
  readonly streams: Readonly<
    Record<string, Pick<ParquetFolderOptions, 'globs'>>
  >;
}

// A folder of Parquet files that another program wrote. It must hold the full
// current set: the rows of a file that is not there any more are deleted.
export class ParquetFilesSource extends Source {
  readonly identity: string;
  protected catalog = new Catalog([]);
  protected override readonly configErrors = [
    ParquetFolderUnavailableError,
    ParquetColumnConflictError,
    RepeatedParquetColumnError,
    TakenParquetNameError,
    NotParquetError,
    EncryptedParquetError,
    UnsupportedParquetError,
    DamagedParquetError,
    ParquetValueError,
    UnstorableParquetValueError,
  ];
  readonly #files: ReadonlyMap<string, SelectedFiles>;
  #streams: ReadonlyMap<string, ParquetFilesStream> = new Map();

  constructor({ name, root, streams }: ParquetFilesSourceOptions) {
    super();
    // No compiler checked the options of a host in JavaScript or from JSON.
    if (typeof root !== 'string')
      throw new TypeError(
        `The root of the source ${JSON.stringify(name)} is ${JSON.stringify(root)}, and has to be the absolute path of a folder, as a string`,
      );
    this.identity = `parquet:${name}`;
    this.#files = new Map(
      Object.entries(streams).map(([stream, { globs }]) => [
        stream,
        new SelectedFiles(stream, { root, globs }),
      ]),
    );
  }

  override async discover({
    signal,
  }: {
    readonly signal: AbortSignal;
  }): Promise<Catalog> {
    const streams = new Map<string, ParquetFilesStream>();
    for (const [name, files] of this.#files)
      streams.set(name, await files.discover(signal));
    this.#streams = streams;
    this.catalog = new Catalog(
      [...streams.values()].map((each) => each.stream),
    );
    return this.catalog;
  }

  override coverage({ name }: Stream): ExtractionCoverage {
    return named(this.#files, name).coverage();
  }

  override async currentAsOf() {
    return null;
  }

  // A file that its writer has not finished or wrote again meanwhile, or that
  // went away after the listing, is another one in a later listing.
  override failureType(error: unknown): FailureType {
    if (
      error instanceof UnfinishedParquetError ||
      error instanceof ParquetFilesChangedError ||
      isErrno(error, 'ENOENT')
    )
      return 'transient';
    // The user has to let this process read the file.
    if (isErrno(error, 'EACCES') || isErrno(error, 'EPERM')) return 'config';
    return super.failureType(error);
  }

  override changeSignals(streams: readonly Stream[]): Iterable<ChangeSignal> {
    return streams.map((stream) =>
      named(this.#files, stream.name).changeSignal(stream),
    );
  }

  protected override async open() {
    return new AsyncDisposableStack();
  }

  protected override extract(
    configuration: CopyConfiguration,
    state: unknown,
    _partition: unknown,
    _context: AsyncDisposable,
    signal: AbortSignal | undefined,
    states: PartitionStates,
  ): AsyncIterable<SourceMessage> {
    return named(this.#streams, configuration.stream.name).extract(
      configuration,
      state,
      states,
      signal,
    );
  }
}

function named<Value>(
  streams: ReadonlyMap<string, Value>,
  name: string,
): Value {
  const found = streams.get(name);
  if (found === undefined)
    throw new TypeError(`The source has no stream ${name}`);
  return found;
}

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
  type FailureType,
  type PartitionStates,
  Source,
  type SourceMessage,
  type Stream,
  type Upstream,
  fileSystemFailureType,
} from '@eltjs/elt';
import {
  ParquetColumnConflictError,
  ParquetFolderUnavailableError,
  RepeatedParquetColumnError,
} from '@eltjs/sdk-parquet-files';

import { refuseEmpty } from './folder-state.ts';
import {
  ParquetFilesChangedError,
  UnstorableParquetValueError,
} from './parquet-files-errors.ts';
import { ParquetFilesStream } from './parquet-files-stream.ts';
import type { ParquetTable } from './parquet-table.ts';
import { StreamFields } from './stream-fields.ts';

const minute = 60_000;

class PassTables implements AsyncDisposable {
  readonly byStream: ReadonlyMap<string, ParquetTable>;

  constructor(byStream: ReadonlyMap<string, ParquetTable>) {
    this.byStream = byStream;
  }

  async [Symbol.asyncDispose](): Promise<void> {}
}

// Tables whose rows are in Parquet files on this disk. A variant says which
// tables there are, and which files each one has. What is the same for each
// table format over Parquet is here: the fields come from the footers, a pass
// reads only the files that changed or whose fields change because of another
// file, and the rows of a file that a table does not have any more are deleted.
export abstract class ParquetSource extends Source<PassTables> {
  protected catalog = new Catalog([]);
  // A variant that waits for its files calls a MissingListedFileError transient
  // in its failureType.
  protected override readonly configErrors = [
    ParquetFolderUnavailableError,
    ParquetColumnConflictError,
    RepeatedParquetColumnError,
    NotParquetError,
    EncryptedParquetError,
    UnsupportedParquetError,
    DamagedParquetError,
    ParquetValueError,
    UnstorableParquetValueError,
  ];
  #streams: ReadonlyMap<string, ParquetFilesStream> = new Map();

  // The tables as they are now, by the name of the stream of each. A discovery
  // and a pass each ask one time, so all the streams of a pass are of one moment.
  protected abstract tables(options: {
    readonly signal?: AbortSignal;
  }): Promise<ReadonlyMap<string, ParquetTable>>;

  // What changes when the tables of the streams do, and which streams each one
  // tells about.
  protected abstract versions(
    streams: readonly Stream[],
  ): Iterable<Pick<ChangeSignal, 'gauge' | 'streams'>>;

  // Reads the footer of every file.
  override async discover({
    signal,
  }: {
    readonly signal: AbortSignal;
  }): Promise<Catalog> {
    const streams = new Map<string, ParquetFilesStream>();
    for (const [name, table] of await this.tables({ signal })) {
      const files = await table.list({ signal });
      // Also after the first STATE: with no footer the stream would have no
      // column of the files, and the reader view of a SQL destination loses the
      // columns that a stream lost before the pass can find that the folder is
      // away.
      if (files.kind === 'scan') refuseEmpty(name, files);
      const { listing } = files;
      const columns = await listing.columns({ signal });
      streams.set(
        name,
        new ParquetFilesStream(
          name,
          table.description,
          new StreamFields(name, table, columns, listing.partitionKeys),
        ),
      );
    }
    this.#streams = streams;
    this.catalog = new Catalog(
      [...streams.values()].map((each) => each.stream),
    );
    return this.catalog;
  }

  override async upstream(): Promise<Upstream> {
    return { kind: 'live' };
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
    return fileSystemFailureType(error) ?? super.failureType(error);
  }

  override changeSignals(streams: readonly Stream[]): Iterable<ChangeSignal> {
    return Array.from(this.versions(streams), (version) => ({
      ...version,
      interval: minute,
      timeout: minute,
    }));
  }

  protected override async open(
    _streams: readonly Stream[],
    signal: AbortSignal | undefined,
  ): Promise<PassTables> {
    return new PassTables(
      await this.tables(signal === undefined ? {} : { signal }),
    );
  }

  protected override async *extract(
    configuration: CopyConfiguration,
    state: unknown,
    _partition: unknown,
    { byStream }: PassTables,
    signal: AbortSignal | undefined,
    states: PartitionStates,
  ): AsyncIterable<SourceMessage> {
    const { name } = configuration.stream;
    const stream = this.#streams.get(name);
    if (stream === undefined)
      throw new TypeError(`The source has no stream ${name}`);
    const table = byStream.get(name);
    if (table === undefined)
      throw new ParquetFilesChangedError(name, 'its table is gone');
    yield* stream.extract(configuration, table, state, states, signal);
  }
}

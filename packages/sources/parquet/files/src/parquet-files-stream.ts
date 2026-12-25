import {
  DamagedParquetError,
  type ParquetReadOptions,
  type ParquetRowGroup,
  ParquetValueError,
} from '@eltjs/codec-parquet';
import {
  type CopyConfiguration,
  type PartitionStates,
  type SourceMessage,
  Stream,
  diffGroupedSnapshot,
  resumeGroupedSnapshot,
  validateRecords,
} from '@eltjs/elt';
import type {
  OpenParquetFolderFile,
  ParquetFolderFile,
  ParquetListing,
} from '@eltjs/sdk-parquet-files';

import { nextFolderState } from './folder-state.ts';
import {
  ParquetFilesChangedError,
  UnstorableParquetValueError,
} from './parquet-files-errors.ts';
import type { ParquetTable } from './parquet-table.ts';
import type { FileRows, StreamFields } from './stream-fields.ts';

// One table as a stream: a row for each row of each file.
export class ParquetFilesStream {
  readonly stream: Stream;
  readonly #fields: StreamFields;

  constructor(name: string, description: string, fields: StreamFields) {
    const { properties, primaryKey } = fields;
    this.#fields = fields;
    this.stream = new Stream({
      name,
      jsonSchema: {
        type: 'object',
        description,
        properties,
        required: Object.keys(properties),
      },
      primaryKey,
      supportedSyncModes: ['full_refresh', 'incremental'],
      sourceDefinedCursor: true,
      emitsDeletes: true,
      listsEveryRow: true,
    });
  }

  // `table` is that of this pass, whose files can be others than those of the
  // discovery.
  async *extract(
    configuration: CopyConfiguration,
    table: ParquetTable,
    last: unknown,
    states: PartitionStates,
    signal: AbortSignal | undefined,
  ): AsyncGenerator<SourceMessage> {
    const options = signal === undefined ? {} : { signal };
    const files = await table.list(options);
    const state = nextFolderState(this.stream.name, last, files);
    await using snapshot = await resumeGroupedSnapshot(configuration, states);
    yield* diffGroupedSnapshot(
      configuration,
      this.#rowGroups(files.listing, options),
      snapshot,
      // A STATE before the end commits rows of these files too.
      { state: { from: state, to: state }, signal },
    );
  }

  // One group for each row group: the diff holds the keys of a group, and the
  // codec its rows, until the next one.
  async *#rowGroups(listing: ParquetListing, options: ParquetReadOptions) {
    for (const file of listing.files) {
      await using opened = await file.open(options);
      const rows = this.#fields.rows(file, opened);
      for (const group of opened.parquet.rowGroups)
        yield {
          key: JSON.stringify([file.id, group.index]),
          fingerprint: rows.fingerprint,
          records: () => this.#records(file, opened, rows, group, options),
        };
    }
  }

  async *#records(
    file: ParquetFolderFile,
    opened: OpenParquetFolderFile,
    rows: FileRows,
    group: ParquetRowGroup,
    options: ParquetReadOptions,
  ) {
    try {
      for (const [index, values] of (await group.rows(options)).entries())
        yield* validateRecords(
          this.stream,
          [rows.record(group.firstRow + index, values)],
          'ParquetSource',
        );
    } catch (error) {
      if (
        error instanceof DamagedParquetError ||
        error instanceof ParquetValueError ||
        error instanceof UnstorableParquetValueError
      )
        await this.#refuseRewritten(file, opened, error, options);
      throw error;
    }
  }

  // Throws when the file is not the one that the pass opened: a writer that does
  // not rename changes the bytes below the footer that the pass has, and the good
  // file then reads as a damaged one, or one with a bad value.
  async #refuseRewritten(
    file: ParquetFolderFile,
    opened: OpenParquetFolderFile,
    cause: Error,
    options: ParquetReadOptions,
  ): Promise<void> {
    await using again = await file.open(options);
    if (again.fingerprint !== opened.fingerprint)
      throw new ParquetFilesChangedError(
        this.stream.name,
        `${JSON.stringify(file.path)} was written again while the pass read it`,
        { cause },
      );
  }
}

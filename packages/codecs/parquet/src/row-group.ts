import { type FileMetaData, parquetReadObjects } from 'hyparquet';

import { DamagedParquetError, ParquetValueError } from './errors.ts';
import type { OpenFile } from './open-file.ts';
import type { ParquetRow } from './parquet-value.ts';
import type { SchemaField } from './schema.ts';
import { UnreadableValue, textFromBytes } from './value-readers.ts';

export interface ParquetReadOptions {
  // Stops the read, with its reason, at the start or the end of the next fetch
  // of bytes.
  readonly signal?: AbortSignal;
}

// A row as hyparquet gives it, by the place of each column.
type StoredRow = Readonly<Record<string, unknown>>;

// A block of rows that the writer closed together.
export class ParquetRowGroup {
  // The place of the group in the file, from 0.
  readonly index: number;
  // The number of its first row in the file, from 0.
  readonly firstRow: number;
  readonly rowCount: number;
  readonly #file: OpenFile;
  readonly #columns: readonly SchemaField[];
  // The metadata that hyparquet reads the group by: that of a file whose one
  // row group is this one.
  readonly #metadata: FileMetaData;

  constructor(
    index: number,
    firstRow: number,
    file: OpenFile,
    columns: readonly SchemaField[],
    metadata: FileMetaData,
  ) {
    this.index = index;
    this.firstRow = firstRow;
    this.rowCount = Number(metadata.num_rows);
    this.#file = file;
    this.#columns = columns;
    this.#metadata = metadata;
  }

  // Every row of the group, in the order of the file: row i of the array is row
  // firstRow + i. The whole group is in memory, as compressed and as decoded.
  async rows({ signal }: ParquetReadOptions = {}): Promise<ParquetRow[]> {
    const rows = await this.#stored(signal);
    return rows.map((stored, index) =>
      this.#row(stored, this.firstRow + index),
    );
  }

  async #stored(signal: AbortSignal | undefined): Promise<StoredRow[]> {
    try {
      return await parquetReadObjects({
        file: this.#file.buffer(signal),
        metadata: this.#metadata,
        compressors: this.#file.decompressors(),
        // By default, hyparquet decodes a BYTE_ARRAY with no annotation as
        // text, with U+FFFD for each byte that is not UTF-8.
        utf8: false,
        parsers: { stringFromBytes: textFromBytes },
      });
    } catch (error) {
      this.#file.throwIfAborted(signal);
      if (this.#file.isReadFailure(error)) throw error;
      throw new DamagedParquetError(
        this.#file.path,
        this.index,
        'its pages do not decode',
        { cause: error },
      );
    }
  }

  #row(stored: StoredRow, row: number): ParquetRow {
    return this.#columns.map(({ field, reader }, place) => {
      try {
        return reader.value(stored[place]);
      } catch (error) {
        if (error instanceof UnreadableValue)
          throw new ParquetValueError(
            this.#file.path,
            field.name,
            row,
            error.message,
            { cause: error.cause },
          );
        throw error;
      }
    });
  }
}

// What each error of this package has: the file that it is of.
export abstract class ParquetError extends Error {
  readonly path: string;

  constructor(path: string, message: string, options?: ErrorOptions) {
    super(message, options);
    this.path = path;
  }
}

export class NotParquetError extends ParquetError {
  override name = 'NotParquetError';

  constructor(path: string) {
    super(
      path,
      `${path} is not a Parquet file: its first 4 bytes are not PAR1. Select only Parquet files, or remove this one`,
    );
  }
}

// A file that can be the start of a Parquet file, also an empty one, and has no
// whole footer at its end: a writer has not finished it, or it was cut short.
export class UnfinishedParquetError extends ParquetError {
  override name = 'UnfinishedParquetError';

  constructor(path: string) {
    super(
      path,
      `${path} has no whole Parquet footer at its end: it is still being written, or it was cut short`,
    );
  }
}

export class EncryptedParquetError extends ParquetError {
  override name = 'EncryptedParquetError';

  constructor(path: string, encrypted: string) {
    super(path, `${path} cannot be read: ${encrypted} is encrypted`);
  }
}

// A whole Parquet file that uses a part of the format this package cannot read.
export class UnsupportedParquetError extends ParquetError {
  override name = 'UnsupportedParquetError';

  constructor(path: string, unsupported: string) {
    super(path, `${path} cannot be read: ${unsupported}`);
  }
}

// A file whose footer or pages break the format. The cause is the error of what
// decoded them, when one did. That cause can be a limit of the machine and no
// damage: hyparquet allocates the memory for a page in SNAPPY and for the values
// of every page itself, and its error for memory that runs out has nothing that
// tells it from one for damage.
export class DamagedParquetError extends ParquetError {
  override name = 'DamagedParquetError';
  // The place in the file of the row group that is damaged, from 0. Null for
  // damage to the part of the footer that is of no one group.
  readonly rowGroup: number | null;

  constructor(
    path: string,
    rowGroup: number | null,
    damage: string,
    options?: ErrorOptions,
  ) {
    super(
      path,
      `${path} is damaged: ${rowGroup === null ? '' : `in row group ${rowGroup}, `}${damage}`,
      options,
    );
    this.rowGroup = rowGroup;
  }
}

// A value that has no exact form, such as a string whose bytes are not UTF-8.
export class ParquetValueError extends ParquetError {
  override name = 'ParquetValueError';
  readonly column: string;
  // The number of the row in the file, from 0.
  readonly row: number;

  constructor(
    path: string,
    column: string,
    row: number,
    problem: string,
    options?: ErrorOptions,
  ) {
    super(
      path,
      `${path} holds a value that cannot be read, in column ${JSON.stringify(column)} of row ${row}: ${problem}`,
      options,
    );
    this.column = column;
    this.row = row;
  }
}

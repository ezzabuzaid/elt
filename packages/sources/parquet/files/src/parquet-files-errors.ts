// The files of a stream have a shape that its discovery did not see, which the
// next discovery describes, or one of them was written again while a pass read
// it.
export class ParquetFilesChangedError extends Error {
  override readonly name = 'ParquetFilesChangedError';
  readonly stream: string;

  constructor(stream: string, change: string, options?: ErrorOptions) {
    super(
      `The files of the stream ${JSON.stringify(stream)} changed since their discovery: ${change}`,
      options,
    );
    this.stream = stream;
  }
}

// A value that no field of elt holds exactly, such as NaN.
export class UnstorableParquetValueError extends Error {
  override readonly name = 'UnstorableParquetValueError';
  // Relative to the root.
  readonly file: string;
  // The number of the row in the file, from 0.
  readonly row: number;
  // As the file names it.
  readonly column: string;

  constructor(
    file: string,
    row: number,
    column: string,
    reason: string,
    options?: ErrorOptions,
  ) {
    super(
      `${JSON.stringify(file)} has a value that elt cannot store, in the column ${JSON.stringify(column)} of row ${row}: ${reason}`,
      options,
    );
    this.file = file;
    this.row = row;
    this.column = column;
  }
}

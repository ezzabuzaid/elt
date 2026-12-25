// The folder cannot be read whole, so what a listing of it lacks says nothing
// of what is gone. The root is missing, refused or not a folder, or gave its
// place to another folder during the listing. Or a glob reached something below
// it that is as bad: a refused folder, a link that leads to nothing, a disk that
// went away, or a name that is not UTF-8.
export class ParquetFolderUnavailableError extends Error {
  override readonly name: string = 'ParquetFolderUnavailableError';
  readonly root: string;

  constructor(root: string, reason: string, options?: ErrorOptions) {
    super(
      `The folder of Parquet files at ${JSON.stringify(root)} is unavailable: ${reason}`,
      options,
    );
    this.root = root;
  }
}

// The folder can be read, and a file that its manifest names is not in it. A
// caller whose manifest can be there before the files, as a download writes it,
// has only to wait. For any other caller the file is lost.
export class MissingListedFileError extends ParquetFolderUnavailableError {
  override readonly name = 'MissingListedFileError';
}

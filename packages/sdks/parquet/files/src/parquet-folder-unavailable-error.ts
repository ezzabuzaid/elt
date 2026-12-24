// The folder cannot be read whole, so what a listing of it lacks says nothing
// of what is gone: it is missing, refused, not a folder, or changed its
// identity while it was listed, or a link in it leads to nothing.
export class ParquetFolderUnavailableError extends Error {
  override readonly name = 'ParquetFolderUnavailableError';
  readonly root: string;

  constructor(root: string, reason: string, options?: ErrorOptions) {
    super(
      `The folder of Parquet files at ${JSON.stringify(root)} is unavailable: ${reason}`,
      options,
    );
    this.root = root;
  }
}

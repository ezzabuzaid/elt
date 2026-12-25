// The commit has these files, and the disk does not have them at that commit, or
// they changed while a pass read them. A download can be running: `hf` moves the
// ref before it brings the files.
export class IncompleteDatasetError extends Error {
  override readonly name = 'IncompleteDatasetError';
  // Relative to the root of the dataset, each one of them.
  readonly files: readonly string[];

  constructor(message: string, files: readonly string[]) {
    super(message);
    this.files = files;
  }
}

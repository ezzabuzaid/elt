// What says where the dataset is and which files it has is not on the disk, or is
// kept from this process: the cache, the repository, the ref, the listing of the
// commit, or the folder. So nothing says that a file is gone.
export class DatasetUnavailableError extends Error {
  override readonly name = 'DatasetUnavailableError';

  // The fix is the sentence that says what the reader does.
  constructor(reason: string, fix: string, options?: ErrorOptions) {
    super(`The dataset is unavailable: ${reason}. ${fix}`, options);
  }
}

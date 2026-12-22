// The unread entries of a listing of directory, by their path in it. The rest
// of the listing loaded.
export class UnreadEntriesError extends Error {
  override name = 'UnreadEntriesError';
  readonly directory: string;
  readonly paths: readonly string[];

  constructor(directory: string, paths: readonly string[]) {
    super(`The listing of ${directory} could not read: ${paths.join(', ')}`);
    this.directory = directory;
    this.paths = paths;
  }
}

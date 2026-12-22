// A folder of the source that is missing or refused, or that an empty folder
// replaced.
export class DirectoryUnavailableError extends Error {
  override name = 'DirectoryUnavailableError';
  readonly directory: string;

  constructor(directory: string, reason: string, options?: ErrorOptions) {
    super(`The folder ${directory} is unavailable: ${reason}`, options);
    this.directory = directory;
  }
}

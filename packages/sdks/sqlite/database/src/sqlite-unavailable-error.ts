import {
  DeniedError,
  MissingError,
  UnavailableError,
} from '@zukhruf/sqlite-snapshot';

// What a person does about a file that cannot be read, by the cause:
// sqlite-open's UnavailableError for a file it cannot open, which is a
// MissingError or a DeniedError when the file system says which, and
// SQLite's NOTADB for a file that opens and is not a database.
function message(path: string, cause: unknown) {
  const file = JSON.stringify(path);
  if (cause instanceof MissingError)
    return `The SQLite database at ${file} is not there. Check the path the source reads.`;
  if (cause instanceof DeniedError)
    return `The SQLite database at ${file} cannot be read: the system denies this process access to it, or to a folder on its path. Give the process read access.`;
  if (cause instanceof UnavailableError)
    return `The SQLite database at ${file} cannot be opened: it is not there, or this process has no access to it. Check the path, or give the process read access.`;
  return `The file at ${file} is not a SQLite database. Give the source the path of a SQLite database.`;
}

// The file cannot be read as a database: it is not there, the system keeps
// this process from it, or it is not a SQLite database. A person must change
// the path or the access, so no later try heals it.
export class SQLiteUnavailableError extends Error {
  override readonly name = 'SQLiteUnavailableError';
  readonly path: string;

  constructor(path: string, cause: unknown) {
    super(message(path, cause), { cause });
    this.path = path;
  }
}

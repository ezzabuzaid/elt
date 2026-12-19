// The file has a hot journal: a rollback journal that a writer left when it
// stopped in the middle of a write. Only a connection that may write rolls it
// back, and a read never writes the file, so the read fails until the app
// that owns the file opens it again, which heals it.
export class SQLiteHotJournalError extends Error {
  override readonly name = 'SQLiteHotJournalError';
  readonly path: string;

  constructor(path: string, cause: unknown) {
    super(
      `The SQLite database at ${JSON.stringify(path)} has a hot journal at ${JSON.stringify(`${path}-journal`)}: a writer stopped in the middle of a write. The source never writes the file, so it reads it again once the app that owns it opens it and rolls the write back.`,
      { cause },
    );
    this.path = path;
  }
}

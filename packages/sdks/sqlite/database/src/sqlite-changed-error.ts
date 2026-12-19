// The database changed between its discovery and a read of it: a table or a
// column is gone, or a column holds a class its discovery did not see. A new
// discovery describes the database as it is now, so a read after it heals.
export class SQLiteChangedError extends Error {
  override readonly name = 'SQLiteChangedError';
}

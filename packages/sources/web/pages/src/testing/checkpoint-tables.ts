import {
  type SQLiteDestination,
  checkpointTables,
  openDestination,
} from '@eltjs/elt-sqlite';

// The destination, with the checkpoint tables in its file, as a host applies
// them before the first load.
export function withCheckpointTables(
  destination: SQLiteDestination,
): SQLiteDestination {
  using database = openDestination(destination.path);
  checkpointTables.apply(database, { rows: 'keep' });
  return destination;
}

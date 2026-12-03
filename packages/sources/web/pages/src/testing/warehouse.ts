import {
  type SQLiteDestination,
  openDestination,
  warehouse,
} from '@eltjs/elt-sqlite';

// The destination, with the warehouse declaration applied to its file, as a
// host applies it before the first load.
export function withWarehouse(
  destination: SQLiteDestination,
): SQLiteDestination {
  using database = openDestination(destination.path);
  warehouse.apply(database, { rows: 'keep' });
  return destination;
}

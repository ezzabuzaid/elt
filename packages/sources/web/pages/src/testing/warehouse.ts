import { open } from '@zukhruf/sqlite-open';

import { type SQLiteDestination, warehouse } from '@eltjs/elt-sqlite';

// The destination, with the warehouse declaration applied to its file, as a
// host applies it before the first load.
export function withWarehouse(
  destination: SQLiteDestination,
): SQLiteDestination {
  using database = open(destination.path, { timeout: 30_000 });
  warehouse.apply(database, { rows: 'keep' });
  return destination;
}

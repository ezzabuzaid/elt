import { open } from '@zukhruf/sqlite-open';

import { busyTimeout } from '../busy-timeout.ts';
import { type SQLiteDestination, warehouse } from '../index.ts';

// The destination, with the warehouse declaration applied to its file, as a
// host applies it before the first load.
export function withWarehouse(
  destination: SQLiteDestination,
): SQLiteDestination {
  using database = open(destination.path, { timeout: busyTimeout });
  warehouse.apply(database, { rows: 'keep' });
  return destination;
}

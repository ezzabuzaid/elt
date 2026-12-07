import { transaction } from '@zukhruf/sqlite-transaction';

import { openDestination } from './open-destination.ts';
import { describeViews } from './sqlite-descriptions.ts';
import { catalog, catalogView } from './sqlite-warehouse.ts';

// Describes the catalog view of one file, which lists what its readers can
// query: every described view and its columns. The view is the catalog
// declaration's, which the host applied alone or in the warehouse; this only
// checks it, and throws SchemaDriftError when an object is missing or stale. Safe to repeat. Every
// column of a described view is described: loads refuse a reader view with
// an undescribed column, and publications describe exactly their columns.
// It begins deferred, as a publication does, so an install that changes
// nothing takes no write lock and goes on while another connection writes.
export function installSQLiteCatalog({ path }: { path: string }): void {
  if (path === ':memory:')
    throw new TypeError('A SQLite catalog requires a database file');
  using database = openDestination(path);
  catalog.check(database);
  transaction(database, () => describeViews(database, [catalogView]), {
    mode: 'deferred',
  });
}

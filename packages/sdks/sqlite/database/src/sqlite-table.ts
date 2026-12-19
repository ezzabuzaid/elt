// The class of one stored value, as typeof() names it, NULL aside.
export type StorageClass = 'integer' | 'real' | 'text' | 'blob';

// The class a column prefers, from its declared type by SQLite's rules
// (https://www.sqlite.org/datatype3.html, 3.1). A preference, not a rule:
// a column that is not STRICT holds any class.
type Affinity = StorageClass | 'numeric';

export type SQLiteColumn = {
  readonly name: string;
  readonly affinity: Affinity;
  readonly notNull: boolean;
  // The classes its cells hold now, NULL aside.
  readonly classes: ReadonlySet<StorageClass>;
  // Whether a real cell is +Infinity or -Infinity, which JSON has no number
  // for.
  readonly infiniteReals: boolean;
  // Whether a TEXT cell's bytes are not UTF-8.
  readonly malformedText: boolean;
};

// How a read finds one row again in the same snapshot: by the rowid, under a
// name no column takes (rowid, _rowid_ or oid), or by the primary key of a
// table WITHOUT ROWID or of one whose columns take all three names. A table
// with neither cannot find a row again.
export type RowLocator =
  | { readonly kind: 'rowid'; readonly alias: string }
  | { readonly kind: 'primary key'; readonly columns: readonly string[] }
  | { readonly kind: 'none' };

export type SQLiteTable = {
  readonly name: string;
  readonly columns: readonly SQLiteColumn[];
  readonly locator: RowLocator;
};

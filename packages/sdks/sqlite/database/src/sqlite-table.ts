// The class of one stored value, as typeof() names it, NULL aside.
type StorageClass = 'integer' | 'real' | 'text' | 'blob';

// What one cell is: its storage class, split where JSON or a string cannot
// hold every value of the class: an integer past 2^53, an infinite real, and
// TEXT whose bytes are not UTF-8.
export type CellKind =
  | 'integer'
  | 'large integer'
  | 'real'
  | 'infinite real'
  | 'text'
  | 'malformed text'
  | 'blob';

// The class a column prefers, from its declared type by SQLite's rules
// (https://www.sqlite.org/datatype3.html, 3.1). A preference, not a rule:
// a column that is not STRICT holds any class. No declared type and a type
// that names BLOB both have affinity BLOB.
type Affinity = StorageClass | 'numeric';

export type SQLiteColumn = {
  readonly name: string;
  readonly declaredType: string;
  readonly affinity: Affinity;
  // The column is declared NOT NULL.
  readonly notNull: boolean;
  // Whether a cell is NULL now.
  readonly holdsNull: boolean;
  // The kinds of cell it holds now, NULL aside.
  readonly kinds: ReadonlySet<CellKind>;
};

// How a read finds one row again in the same snapshot: by the rowid, under a
// name no column takes (rowid, _rowid_ or oid), or by the primary key of a
// table WITHOUT ROWID or of one whose columns take all three names. A table
// with neither cannot find a row again.
export type RowLocator =
  | { readonly kind: 'rowid'; readonly alias: string }
  | { readonly kind: 'primary key'; readonly columns: readonly string[] }
  | { readonly kind: 'none' };

// A table SQLite stores, which can declare a key and find a row again.
export type SQLiteTable = {
  readonly kind: 'table';
  readonly name: string;
  readonly columns: readonly SQLiteColumn[];
  // The declared PRIMARY KEY's columns, in key order; empty for a table with
  // none.
  readonly primaryKey: readonly string[];
  readonly locator: RowLocator;
};

// A view, or a virtual table, whose module computes its rows as a view's
// query does: neither has a key that SQLite enforces nor a way to find one
// row again, so each read takes every row.
export type SQLiteView = {
  readonly kind: 'view' | 'virtual table';
  readonly name: string;
  readonly columns: readonly SQLiteColumn[];
};

export type SQLiteRelation = SQLiteTable | SQLiteView;

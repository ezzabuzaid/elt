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
};

export type SQLiteTable = {
  readonly name: string;
  readonly columns: readonly SQLiteColumn[];
};

# Code copied from elt

## The sentence of a changed column

**`changedShapes` in `packages/elt/src/core/shapes/changed-shapes.ts` → `#appendable` in `src/lake-state.ts`.**

A load that refuses the stored rows says how the table and the stream differ: `column parts is integer[] in the table, and is text[] in the stream`. Only the words of this sentence are the copy. elt-sqlite, elt-postgresql and elt-sqlserver call `changedShapes`, so they hold no copy.

These are the first two places that hold the sentence. Mirror every fix of the words in both files, and name both files in the commit. A third place extracts it (#10372).

These parts differ, and are not copies:

| elt `changedShapes`                                                                                                                        | elt-parquet `#appendable`                                                                                  | Difference and why                                                                                                                                     |
| ------------------------------------------------------------------------------------------------------------------------------------------ | ---------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Compares the spelling of each list and object, and never two scalars                                                                       | Compares the `storage` of every column                                                                     | Each SQL destination compares the types of its scalars itself. A lake folder has no table definition to compare, so `_elt_columns` records each column |
| A nested column is its spelling                                                                                                            | A nested column is its spelling, and the names in the file of the fields that the file renames             | DuckDB joins the objects of two files by the names of their fields in the file                                                                         |
| No rule for two scalars                                                                                                                    | A scalar is its element of the file, without its name and its repetition                                   | `integer` and `int64` are one type in the file                                                                                                         |
| Says `<type> with no recorded shape`, with the type in the words of the store, for a column that has no recorded shape, as a stored scalar | Says the recorded spelling of the scalar                                                                   | The SQL destinations record the shapes of lists and objects only. elt-parquet records the spelling of each column                                      |
| Gives the sentence of each changed column, and the destination asks its store whether a row holds a value of it                            | Throws a `StoredRowsRefusedError` with the sentence of the first changed column, when the table holds rows | elt-parquet does not ask whether the column holds a value                                                                                              |

# Code copied in this package

The Postgres subpath writes a string literal of SQL in two places: the text between two `'`, with each `'` in the text written twice. The SQL Server subpath keeps two members that each keep a base table in `marts`, `Passages` and `PassageVectors`, with the same steps around that table. This package keeps one copy in each place, and does not share them yet.

The reason is the Rule of Three. It counts places, not packages. Code that a second place needs is copied, and it is extracted only when a third place needs it. Until then, a fix in one copy is made in the other copy too, and the commit names both files.

The backlog item elt #5618 extracts the literal into elt-postgresql when a third place needs it. The backlog item elt #6925 extracts the steps of a base table in `marts` when a third member of the vectorizer keeps one.

Paths are in `packages/vectorizer/src`.

## Copied with changes

| Source                                                                                                                                                                                                                                                        | Copy                                                             | What differs                                                                                                                                                                                                    |
| ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `postgresql/vectorizer.ts`, `literal`                                                                                                                                                                                                                         | `postgresql/keyword-index.ts`, the constructor of `KeywordIndex` | The copy is inline: it writes the text search configuration into the `to_tsvector` call of the generated `keywords` column.                                                                                     |
| `sqlserver/passages.ts`, `Passages`: the check and the write of `elt_declaration`, the session applock, the wait while the input table is missing, the withdrawal of a view at the table's name (error 3705, `withdrawView` of elt-sqlserver), and `validate` | `sqlserver/passage-vectors.ts`, `PassageVectors`                 | The copy reads the raw embeddings table, not the parts. It declares no full-text catalog or index. Its declaration is fixed at construction. Its index goes through `TableIndexes` of elt-sqlserver. elt #6925. |

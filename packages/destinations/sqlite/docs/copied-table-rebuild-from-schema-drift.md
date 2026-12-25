# Code copied from schema-drift

SQLite's `ALTER TABLE` cannot change the type or the `CHECK` of a column. To change them, a program makes the table again and copies its rows. `SqliteDeclaration` of `@zukhruf/schema-drift/sqlite` does this when a host applies a declaration with `rows: 'keep'`. Until 2026-12-07, the writer of this destination also used it for the raw table of a stream that evolves. Each such apply added a row to the ledger `zukhruf_schema_drift` for an object that the destination makes and drops itself. Ezz chose that elt-sqlite owns its load output, as elt-postgresql and elt-sqlserver do (#7518). Thus this repository keeps its own copies of schema-drift's mechanics.

The Rule of Three counts places, not packages. The rebuild is in two places: schema-drift and the writer. The replace set is in three: schema-drift, the computed dataset and the keyword index. That is the third place, so the shared parts are due to move into schema-drift as a reconciler without a ledger (zukhruf #7549); Ezz chose to commit these copies first and extract after. Until then, a fix in one copy is made in each other copy too, and the commit names every file.

The source is `packages/schema-drift/src/sqlite/sqlite-declaration.ts` in zukhruf, as published in `@zukhruf/schema-drift` 0.8.386; the copy of `holds` follows it as of 0.8.737 (zukhruf #9909). The copies are in `packages/destinations/sqlite/src` and `packages/vectorizer/src/sqlite` of this repository.

## The rebuild

**`SqliteDeclaration#keep` and `#rebuild` → `SQLiteWriter#rebuild`, and `compiled` and `verify` → `SQLiteWriter#compiling` and `#stillCompile`, which `#keepingViews` runs around the rebuild, in `sqlite-writer.ts`.**

The steps are the same:

1. Find each view that compiles before the rebuild (`#compiling`).
2. Turn `legacy_alter_table` on, and rename the stored table to `<name>_<uuid>`. With the pragma on, the views and triggers that name the table keep that name, so they read the new table.
3. Give `legacy_alter_table` its old value back. SQLite keeps the pragma after a rollback, so this happens in any case.
4. Create the new table under the name, from its definition.
5. Copy the rowid and the columns that both tables have. A new column gets its default.
6. Drop the old table. Its indexes and triggers go with it.
7. Fail when a view that compiled before no longer compiles (`#stillCompile`): `The evolve breaks the view <name>.`

The order is that of schema-drift, not the order on the SQLite page (create the new table under another name, copy, drop, rename). In schema-drift's order, the copy writes into the table under its own name. Thus a value that the new definition refuses fails with SQLite's text for that table, such as `cannot store TEXT value in INTEGER column raw_items.at`. The writer puts that text into its error, which names the stream. In the order on the SQLite page, the text would name the temporary table. Also, without `legacy_alter_table`, the rename at the end fails when a view names the table: SQLite checks each view after a rename, and finds that the dropped table is gone.

These parts differ:

- **No column is dropped.** Schema-drift makes the new table from the definition alone, so a column that the definition does not have is left behind. The writer adds each column that the stream no longer has at the end of the new table, with its type and with no key, `NOT NULL` or `CHECK`, and copies its values. Thus the new table has every stored column, and the copy has no list of the columns that both tables have. It leaves out only the values of a column that the stream has again as another type or shape. The `data_type` that `_elt_descriptions` holds for the column of the raw table tells the type, because `STRICT` stores a date, an exact decimal and a text as `TEXT`.
- **The rebuild runs only when the raw table does not fit, or when a column comes back as another type.** A stream that only loses a column, or has it again as it was, gets only a new reader view.
- **One table, in a savepoint of the writer's transaction.** The writer calls the rebuild for its raw table in a savepoint (a nested `transaction()`) inside the transaction of `prepare`, so a refusal of the stored rows rolls back only the evolve, and the stream can reload in the same transaction. There is no ledger, and no check of which declaration owns the table.
- **The view checks are apart from the rebuild.** `#keepingViews` finds the compiling views, drops the reader view, runs the change, installs the reader view of the new shape again, and only then checks the views, so a view over the reader view counts too. It wraps `#swap`, the rename that puts a reload's hidden target in the place of the target, in the same way: `The swap breaks the view <name>.` Schema-drift checks the views of its rebuild only.
- **The pipeline's own views are left out.** A `View` of the pipeline, which `derived_status` records, is not checked: the pipeline publishes it again from its current SQL after the pass. Schema-drift checks every view that compiled.
- **The rowid is `_rowid_`.** The naming rule of the destination keeps the name `_rowid_` from every column, and a raw table always has a rowid. Schema-drift takes the first of `rowid`, `_rowid_` and `oid` that no column has, and copies no rowid for a `WITHOUT ROWID` table.
- **No `AUTOINCREMENT`.** A raw table has no `AUTOINCREMENT` column, so `sqlite_sequence` needs no row.
- **No foreign keys.** A raw table has no foreign key, and no table refers to it. Thus the copy does not turn foreign keys off and does not run `PRAGMA foreign_key_check`.
- **No check of trigger writes.** No trigger of elt reads a raw table, so the copy does not compile the writes of each table that has triggers.

## The fit check

**`SqliteDeclaration#drift` and `same` → `SQLiteWriter#defined` in `sqlite-writer.ts`.**

Both look up the name in `sqlite_schema` with `lower("name") = lower(?)`. A missing name is `missing`. A stored text that is not the `CREATE TABLE` of the definition is `stale`. This comparison of the texts is the copy.

Schema-drift compares the tokens of the two texts, so a change of spaces or comments does not count. The writer compares the texts exactly. The writer makes each raw table and each hidden target from the definition, and a rename keeps the text: SQLite writes the new name as `"<name>"`, as the writer quotes it. A table whose text differs only in spaces or comments is made by another program. It is `stale`, and an evolve rebuilds it. The evolve keeps its rows, unless one holds a value of a list or an object, for which no shape is recorded.

**The expected text of the raw table is not a copy.** Schema-drift compares with the text of the definition. The writer does so for a hidden target only. For the raw table, `#rawFit` spells the text in the order of the stored columns: a column of the stream or of the destination by its definition, and a column that the stream no longer has by its name and its type (`SQLiteTable#fitting`). Thus a raw table fits with such a column, and with its columns in any order.

**The comparison of the shapes is not a copy.** The text of a `CREATE TABLE` says only that a column of a list or an object holds JSON. Thus `SQLiteShapes` in `sqlite-shapes.ts` records the shape of each such column in `_elt_shapes`, and `#defined` compares the recorded shapes with the declared ones through `changedShapes` of `@eltjs/elt`. A table with the same text and another shape is also `stale`. A table `fits` only when its text and its shapes are the same. Schema-drift has no such comparison, so a fix of it is not mirrored there.

## The merge clause of a kept column

This clause is not from schema-drift. The merge of elt-sqlite, elt-postgresql and elt-sqlserver sets each column that the stream no longer has to `NULL` in a row that a record replaces. `keptColumns` of `@eltjs/elt` names the columns for all three. The clause itself stays in each destination, because it is one line in the merge statement of each engine: `DO UPDATE SET` in `sqlite-deduplicating-writer.ts` and `postgres-deduplicating-writer.ts`, and the `UPDATE SET` of the `MERGE` in `sql-server-deduplicating-writer.ts`. A fix in one is made in the other two.

## The other copies of the same file

- **`declare` and `holds` → `madeText` and `holds` in `sqlite-views.ts`.** A view is made in an empty database in memory, and its text is read back. The text that SQLite keeps starts at the name and ends at the last token, so this is the text to compare with `sqlite_schema`. The copy keeps the refusal of a query with a second statement, and its error text: `An element of a declaration holds one statement. This element holds more: …`. The check of `holds` is in a third place, `query` in `packages/sqlite/federation/src/federation.ts` of zukhruf: until zukhruf #3173 extracts it, put each fix into all three.
- **`apply` with `rows: 'replace'` → `ComputedDataset` in `computed-dataset.ts`, and `KeywordIndex#make` in `packages/vectorizer/src/sqlite/keyword-index.ts`.** First, each index and trigger on a table of the set that the set does not name is dropped. When an object is stored with another text, each stored object of the set is dropped in reverse order. Then each missing object is created. Both copies drop an object by the type that `sqlite_schema` gives, and they keep no ledger, so they drop no object that an earlier version of the set named and the set no longer names, with one exception: a computed dataset whose rule no longer has parts drops `raw_<name>_parts`, the raw table of its parts, which it can name without a ledger.

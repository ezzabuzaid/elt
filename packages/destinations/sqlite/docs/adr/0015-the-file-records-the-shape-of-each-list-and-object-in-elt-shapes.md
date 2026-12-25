# The file records the shape of each list and object in _elt_shapes

Status: Accepted 2026-12-25 (backlog #10098, #10128).

Decision-makers: Ezz, on 2026-12-24, on two splits. He kept a departure from the other loaders: a SQL destination compares the inner shape (#10078). His words: "I don't mind keeping all diverganxe. just make sure they didn't do this on purpose". ADR 0057 of elt, linked below, gives the check that he asked for. He also chose the option "Go" for the field schema as it was on paper, whose rules include one JSON column for each top-level nested field in a SQL store, and no child tables. The name of the option is the words of the session. The elt session 0278e0c6 decided the rest from the leaders it read and the rule of this repository that stored data is disposable: the refusal with no conversion, the table `_elt_shapes`, and what counts as a stored value.

A stream can declare a field that is a list, a struct or an open object, at any depth up to 1,000 levels ([ADR 0057 of elt](../../../../elt/docs/adr/0057-a-field-schema-is-recursive-a-struct-has-exactly-its-declared-keys-and-a-changed-inner-shape-refuses-the-stored-rows.md)). That ADR leaves two questions to each destination: which column type holds such a field, and where the destination records its shape. This ADR answers them for SQLite.

Before this decision, SQLite stored a list of scalars and a list of flat objects as JSON text, and refused each other nested field (858493d06). The load compared only the text of `CREATE TABLE`, which SQLite keeps. That text is the same for `integer[]` and `text[]`. Thus, after a list changed the type of its items, the table of an `append` or `append_dedup` copy could hold both `[1]` and `["a"]`, and the catalog said `text[]` (#10128).

## Decision

Each field of a stream that is a list, a struct or an open object is one [nested column](../../CONTEXT.md), and the SQLite file keeps the [recorded shape](../../CONTEXT.md) of that column in the table `_elt_shapes`.

- **The column.** Its type is `TEXT`, and it holds the canonical JSON text of the whole value, with all that it nests. Its `CHECK` accepts only a JSON array for a list, and only a JSON object for a struct or an open object ([`sqlite-column.ts`](../../src/sqlite-column.ts)). A `NULL` passes it. A nested column cannot be a key.
- **The record.** `_elt_shapes` has the columns `table`, `column` and `shape`, and one row for each nested column of a raw table or a hidden table ([`sqlite-shapes.ts`](../../src/sqlite-shapes.ts)). It is one of the tables of the warehouse declaration. The destination writes the row in the transaction that creates, evolves or swaps the table.
- **The comparison.** Before the source is read, the load compares the recorded shapes with the declared ones, through `changedShapes` of `@eltjs/elt`. A scalar that becomes a list or an object, the reverse, and a nested column with no recorded shape are changed shapes too.
- **The refusal.** It is for a copy that evolves its table, in the mode `append` or `append_dedup`, and for a column that the stream did not lose. When a row holds a value of that column that is not null, the evolve refuses the stored rows with a `StoredRowsRefusedError`. The load then fails, or, for an `append_dedup` copy whose stream declares `listsEveryRow`, loads the stream again. The evolve asks only whether such a row exists. It does not check, convert or rewrite a stored value.
- **A kept column keeps its recorded shape** (6ca7686b4). When the column returns with another shape in an `append` or `append_dedup` copy, the evolve empties it and records the new shape, and refuses no row for this column. [ADR 0006 of elt](../../../../elt/docs/adr/0006-a-stream-whose-fields-change-keeps-its-rows-and-its-checkpoint.md) says why the raw table keeps the column.
- **The history has no recorded shape.** The columns of a history declare no type, so each value stays as it was ([`sqlite-history.ts`](../../src/sqlite-history.ts)).

## Considered Options

- **Compare only the text of `CREATE TABLE`, as before.** It needs no table. But the text says only that a column holds a JSON array or object, so the load does not see a changed item type (#10128). Airbyte has the same limit: its comparison knows only the type of a column ([TableSchemaEvolutionClient.kt, lines 138 to 156](https://github.com/airbytehq/airbyte/blob/ab668d2438f7cbf1a170860bb70e6c143c0c05ff/airbyte-cdk/bulk/core/load/src/main/kotlin/io/airbyte/cdk/load/component/TableSchemaEvolutionClient.kt#L138-L156)).
- **Check each stored value, and keep the values that fit.** This reads each value. It also does not help a struct that gains a field: a struct has exactly its declared keys, so no stored value fits.
- **Convert the stored values to the new shape.** This is a migration. Stored data is disposable in this repository, and the fix for old output is a fresh run ([AGENTS.md](../../../../../AGENTS.md)).
- **Refuse when the table has any row.** The first draft of the change did this. A probe in its review (2026-12-25) showed that it refused a copy whose column was `NULL` in every row, although no stored value was at risk.
- **Expire the positions before a changed shape**, as [elt-postgresql](../../../postgresql/docs/adr/0021-every-list-struct-and-open-object-is-one-jsonb-column.md) and [elt-sqlserver](../../../sqlserver/docs/adr/0023-a-list-a-struct-and-an-open-object-are-each-canonical-json-text-in-one-nvarchar-max-column.md) do. Their history columns have types, and those of SQLite have none. Here only the retention and a clear expire a position, so this needs a third reason, and it takes away positions that a reader can still read.
- **Child tables: each item of a list is a row that points to its parent.** ADR 0057 of elt gives the reasons against it.
- **Record the shape beside the table, and refuse a changed one over a stored value.** This option was selected.

## Consequences

**What a changed shape does**

| Copy                                                            | A row holds a value of the column                                                                                             | No row holds a value of the column                                     |
| --------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------- |
| `append`                                                        | Each load is refused, until the host clears the copy or the stream has the old shape again. The rows and the checkpoint stay. | The column takes the new shape in place. The rows stay.                |
| `append_dedup`, and the stream does not declare `listsEveryRow` | The same refusal.                                                                                                             | The column takes the new shape in place. The rows and checkpoint stay. |
| `append_dedup`, and the stream declares `listsEveryRow`         | The stream loads again, once, into a hidden table that then takes the place of the raw table.                                 | The column takes the new shape in place. The rows and checkpoint stay. |
| `overwrite` or `overwrite_dedup`                                | Nothing is refused. The load goes into a hidden table that then takes the place of the raw table.                             | The same.                                                              |

- **The table above is for a column that the stream did not lose.** In `append` and `append_dedup`, a returning column of another shape becomes `NULL` in each stored row, also when the stream declares `listsEveryRow`: it does not load again for this. In `append` the stored rows stay so, because a load only adds rows. In `append_dedup` a row stays so until a load replaces it, which with the policy `cursor_newer` needs a greater cursor.
- **An `append_dedup` copy whose last run left a reload open evolves nothing**, so neither the table above nor the rule for a returning column applies. A changed shape starts that reload over, with no checkpoint, in a new hidden table that then takes the place of the raw table. This is so with and without `listsEveryRow`.
- **A column counts as returning only while the stored reader view does not show it.** When a person drops the reader view while the column is away, the column counts as one that the stream did not lose, and the table above applies to it.
- **A swap leaves a kept column behind, and its recorded shape goes too.** An overwrite of a raw table that fits the stream, with its reader view, swaps nothing, so both stay.
- **An old position stays readable after a changed shape that the raw table takes**, in each mode, while the [retention](../../CONTEXT.md) keeps it. It gives the value as it was, such as `[1]`. But nothing records the shape that the value had: the catalog gives the current shape, also in a reading at that position. After a text becomes a list, `json_each` over such an old position can fail with "malformed JSON". A clear expires the positions before it, as for each copy.
- **A struct that gains a field is a changed shape.** ADR 0057 of elt accepts this cost.
- **The host applies the warehouse declaration again**, because `_elt_shapes` is a new table of it ([ADR 0012](./0012-the-host-applies-the-warehouse-declaration-that-the-destination-exports.md)). Until then, each load throws a `SchemaDriftError` that names `_elt_shapes`.
- **A list from before this decision has no recorded shape, so it is a changed shape too**, and the table above applies to it.
- **The API of a column changed.** `SQLiteColumn` lost its property `array` and its kind `object`. Its `type` holds the shape, and its kind is `json`.

## Confirmation

**Tests** (858493d06, and 6ca7686b4 for a kept column). The commit 858493d06 records that all 552 tests of the package passed, on Linux and on a Mac, and that 9 mutants of the writer and the columns each fail a test. The three files below passed again on 2026-12-25.

- [`nested-values.test.ts`](../../src/nested-values.test.ts): seven changes of a shape are refused over a stored value in an `append_dedup` copy. The error names the column and the two shapes, or says that the table has no recorded shape. The row and the checkpoint stay. After a clear, the new shape loads.
- The same file: when the stream lists every row, the same seven load again, once, and the history keeps the old row.
- The same file: a column that is `NULL` in every row, or a table with no rows, takes the new shape in place and keeps the checkpoint. Of two changed lists in a copy whose stream does not declare `listsEveryRow`, the one that holds a value is refused by its name, also when the first is `NULL`.
- The same file: an `overwrite` whose list changes the type of its items replaces the rows. After it, and after a reload, `_elt_shapes` has no row of another table.
- The same file: a list that the stream gains has its recorded shape also when that run fails before it reads a record.
- The same file: the `CHECK` refuses an object in a list column and an array in an object column from another writer.
- [`kept-columns.test.ts`](../../src/kept-columns.test.ts): a list keeps its recorded shape while it is away. It then has its values again as the same list, is empty with the new shape as another list, and is empty with no recorded shape as a text. In a copy whose stream does not declare `listsEveryRow`, a column that never left is still refused in the run in which another column returns.
- [`warehouse.test.ts`](../../src/warehouse.test.ts): a file without `_elt_shapes` refuses each load until the host applies the declaration again, which keeps the rows and the sync history.

**Measurements**, with a real `Pipeline` on SQLite 3.54.1 and Node.js 26.15.0, on 2026-12-25.

- The table above was run for `append`, `append_dedup`, `overwrite` and `overwrite_dedup`, each with and without `listsEveryRow`. The changes over a value were `integer[]` to `text[]`, a text to `text[]`, and `text[]` to a text. The change over `NULL` was `integer[]` to `text[]`.
- In each run that took the new shape, the position before the change read the old value. The same was true of a returning column of another shape, in each mode.
- A nested column whose row of `_elt_shapes` was deleted with SQL gave the same results as a changed shape in each mode: refused, loaded again, or swapped.
- With the reader view dropped while a list was away, its return as another list gave the result of the table above in each of the four modes, with and without `listsEveryRow`.
- In `append_dedup`, with and without `listsEveryRow`, a run that failed after a RESET and a checkpoint left a reload open. The next run, with `integer[]` changed to `text[]`, started from no checkpoint and refused nothing, over a value, over `NULL` and for a returning column.
- With `cursor_newer`, a row whose returning column was emptied stayed `NULL` when it was sent with a lower or an equal cursor, and had its new value with a greater one.
- The text of `CREATE TABLE` was the same before and after `integer[]` became `text[]`.
- `json_valid` accepted a list of 1,000 levels and refused one of 1,001. The limit of elt is 1,000, so this destination needs no limit of its own.

**The leaders.** Each source was read at the commit in its link.

| Tool    | A list or an object in SQLite                    | Source                                                                                                                                                                                                                                                                                                                                          |
| ------- | ------------------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Estuary | `TEXT`                                           | [sqlgen.go, lines 14 to 20](https://github.com/estuary/connectors/blob/4c3b5f3652d67df0dde50d722acad31e09a4d648/materialize-sqlite/sqlgen.go#L14-L20)                                                                                                                                                                                           |
| Sling   | The type name `json`                             | [sqlite.yaml, line 290](https://github.com/slingdata-io/sling-cli/blob/7ddf26224b0480e0a5dfce3e486b83aa34a81837/core/dbio/templates/sqlite.yaml#L290)                                                                                                                                                                                           |
| dlt     | The `JSON` type of SQLAlchemy; else child tables | [type_mapper.py, lines 126 to 130](https://github.com/dlt-hub/dlt/blob/75950668a83fcacd60f03bf5d0cd7654f155199b/dlt/destinations/impl/sqlalchemy/type_mapper.py#L126-L130), [relational.py, lines 170 to 184](https://github.com/dlt-hub/dlt/blob/75950668a83fcacd60f03bf5d0cd7654f155199b/dlt/common/normalizers/json/relational.py#L170-L184) |

The raw tables are `STRICT`, and a `STRICT` table refuses the type name `json` with "unknown datatype", so the column is `TEXT`.

# A list, a struct and an open object are each canonical JSON text in one NVARCHAR(MAX) column

Status: Accepted 2026-12-25 (backlog #10098, #10127).

Decision-makers: the elt session 0278e0c6 decided the column type, from the probe and the leaders below. Ezz, on 2026-12-24, in a dialog, chose the option "Go" for the field schema as it was on paper, whose rules include one JSON column for each top-level nested field in a SQL store, and no child tables. The name of the option is the words of the session. For SQL Server that paper named the JSON form of the store. The probe then showed that the `json` type rounds numbers, so the session chose text.

A stream can declare a field that is a list, a struct or an open object, at any depth up to 1,000 levels ([ADR 0057 of elt](../../../../elt/docs/adr/0057-a-field-schema-is-recursive-a-struct-has-exactly-its-declared-keys-and-a-changed-inner-shape-refuses-the-stored-rows.md)). That ADR leaves two questions to each destination: which column type holds such a field, and where the destination records its shape. This ADR answers them for SQL Server.

Before this decision, a list was a column of the type `json` of SQL Server 2025.

- **The `json` type changed numbers with no error.** A list of numbers went through a real `Pipeline`, and `2.5e-20` and `5e-324` were stored as 0 (#10127).
- **The `json` type refused numbers.** `1e37` and `1.7976931348623157e308` failed the copy with error 1007 (#10127).
- **The cause is the exponent form.** JavaScript writes a number below 1e-6, or from 1e21, with an exponent, and the `json` type keeps 10 decimals of such a number. Microsoft also says that a number converted to `json` [can be rounded](https://learn.microsoft.com/en-us/sql/t-sql/data-types/json-data-type?view=sql-server-ver17), and that a character string keeps the text.
- **A change inside a list was not seen**, because the type of the column stayed the same (#10128).

## Decision

Each field of a stream that is a list, a struct or an open object is one [nested column](../../CONTEXT.md) of type `NVARCHAR(MAX)`. The column holds the canonical JSON text of the whole value, with all that it nests. No item becomes a row of another table.

- **The check.** The column of the raw table has `CHECK (ISJSON([column], ARRAY) = 1)` for a list, and `CHECK (ISJSON([column], OBJECT) = 1)` for a struct or an open object ([`sql-server-column.ts`](../../src/sql-server-column.ts)). A `NULL` passes it.
- **The value.** The load checks that the value has the declared shape. It then sends the canonical JSON text of the value, whose keys are sorted at each depth, as a JSON string in the batch of [ADR 0011](./0011-a-batch-travels-as-one-json-parameter-that-openjson-reads.md). `OPENJSON` reads that string as `nvarchar(max)`, with no `AS JSON`, and no statement casts it. Thus the stored text is the text that the load sent.
- **The row hash.** It counts the text that the load sends. Thus the same object with its keys in another order makes no new version (#10130).
- **The recorded shape.** `sys.columns` gives `nvarchar(max)` for each nested column, so it cannot tell one shape from another, or from text. The destination keeps the spelling of each nested column in `_warehouse._elt_shapes`, with one row for each column of a raw table, a hidden table or a history ([`sql-server-shapes.ts`](../../src/sql-server-shapes.ts)). `marts.catalog` shows the spelling as the `data_type` of the column.
- **The changed shape.** The load compares the recorded shape with the declared one and follows the rule of ADR 0057 of elt. The consequences below say what each copy then does.
- **The depth.** A nested column holds at most 128 levels of lists and objects, because `OPENJSON`, `JSON_VALUE` and `JSON_QUERY` read no more. A field that declares more is refused when the run configures its copy, before the load connects. A value with an open object that nests deeper fails its copy when the load writes it. Both errors name the field.
- **The key.** A nested column cannot be a key.

## Considered Options

- **The `json` type, as before.** It reads one value by its path faster, and it has a JSON index. But it stores some numbers as 0 with no error and refuses others. It also drops the second of two equal keys. This is the choice of dlt.
- **The `json` type, with each number in plain decimal form.** `2.5e-20` and `1e37` then stay exact. But the type still refuses `5e-324` and `1.7976931348623157e308`, with error 13648.
- **`NVARCHAR(MAX)`, with the value as a native list or object in the batch and `AS JSON`.** `AS JSON` also keeps the text byte for byte. But the two arrays of the batch count as levels, so a value of more than 126 levels can fail the whole batch. A native value that `OPENJSON` reads without `AS JSON` becomes `NULL` with no error.
- **Child tables: each item of a list is a row that points to its parent.** Of the leaders, only dlt does this by default. ADR 0057 of elt gives the reasons against it.
- **Canonical JSON text in one `NVARCHAR(MAX)` column for each top-level nested field.** This option was selected.

## Consequences

**What a reader gets**

- **Each number is stored as the text that JavaScript writes for it**, such as `1e+37`. A reader that reads `5e-324` as a `FLOAT` still gets 0, because the positive numbers of [`FLOAT`](https://learn.microsoft.com/en-us/sql/t-sql/data-types/float-and-real-transact-sql?view=sql-server-ver17) start at 2.23E-308. The stored text keeps the number.
- **`JSON_VALUE`, `JSON_QUERY`, `OPENJSON` and `JSON_PATH_EXISTS` read the column.** The recipe [Read the lists and objects of a stream with T-SQL](../recipes/read-the-lists-and-objects-of-a-stream.md) gives a full program.
- **Text gives up some features of the `json` type.** `CREATE JSON INDEX`, `.modify()`, `JSON_CONTAINS` and `JSON_VALUE … RETURNING` fail on `NVARCHAR(MAX)`. `JSON_MODIFY` works on it, and so does an index on a computed `JSON_VALUE` column.
- **Text is slower to read by path, and faster to read as a whole list.** Long numbers also take more space. The measurements below give rough times and sizes.

**What a changed shape does**

- **An `overwrite` or an `overwrite_dedup` refuses nothing.** It loads into a hidden table and swaps it in.
- **Each other copy is refused when a row holds a value of the changed column.** It then loads again when its stream declares `listsEveryRow` and its mode is not `append`. Else it fails, and keeps its rows and its checkpoint until the host clears it.
- **When no row holds a value of the column, each other copy takes the new shape in place.** It makes the column again, and its rows and its checkpoint stay.
- **A returning column of another shape refuses nothing in a copy that does not overwrite** (93965f97c). This is a column that the stream lost and has again, and that the raw table kept meanwhile. The load makes the column again, empty, and records the new shape. A returning column of the same shape shows the values that the raw table still holds.
- **In each of these cases, a changed shape that the raw table takes expires the positions before the change.** For the history, it is a change of type that is not a [widening](../../CONTEXT.md).
- **A struct that gains a field is a changed shape.** ADR 0057 of elt accepts this cost.

**What a host and a caller must know**

- **The host applies the warehouse declaration, which holds `_elt_shapes`** ([ADR 0020](./0020-the-host-applies-the-warehouse-declaration-that-the-destination-exports.md)). In a warehouse without that table, each load throws `SchemaDriftError`.
- **A nested column with no recorded shape has a changed shape too**, so the same rules apply to it. A `json` column from before this decision is one.
- **The API of a column changed.** `SqlServerColumn` lost its property `array` and its kind `object`. Its `type` holds the shape, and its kind is `json`.

## Confirmation

**Tests** (e5b73f158, and 93965f97c for a returning column, on SQL Server 2025). The commit e5b73f158 records that all 237 tests of the package passed, and that each listed mutant fails a test.

- [`nested-values.test.ts`](../../src/nested-values.test.ts): one pipeline loads a struct, a list of lists, a list of structs, a map as a list of keys and values, an open object, a list of base64 strings and exact scalars. Each column is `nvarchar(max)`, each value reads back equal, and the catalog shows each shape.
- The same file: a list of seven numbers, with the four of #10127, is stored as the text that JavaScript writes. Each number reads back equal as a `FLOAT`, but `5e-324`, which reads as 0.
- The same file: six changes of a shape are refused over a stored value, and the row and the checkpoint stay. In an `append_dedup` copy whose stream lists every row, the same six load again, and the positions of the old shape expire. An `overwrite` whose list changes the type of its items replaces the rows and is not refused. A column that is `NULL` in each row takes the new shape, and its `CHECK` then refuses an object in a list column.
- The same file: another order of the keys makes no version.
- The same file: a field of 128 levels loads and reads back at its deepest level. A declared field of 129 levels and a value of 129 levels are refused by the name of the field.
- The same file and [`kept-columns.test.ts`](../../src/kept-columns.test.ts): a list that comes back with the same items has its values. One that comes back with other items is empty, has the new shape, and expires the position before it left.
- [`index.test.ts`](../../src/index.test.ts): a load without `_elt_shapes` throws a `SchemaDriftError` that names the table.

**Measurements**, on SQL Server 2025 CU11 (17.0.5065.9) in Docker, on 2026-12-24 (#10127). Azure SQL Database was not probed.

- Through a real `Pipeline`, the `json` type also changed less extreme numbers: `1.5e-10` became `1e-10`, and `1.5e-11` became 0. `NVARCHAR(MAX)`, probed with T-SQL, gave back the same text for the seven numbers of the test above.
- `OPENJSON`, `JSON_VALUE` and `JSON_QUERY` read 128 levels of text, and fail at 129 with error 13606. `ISJSON` accepts 129 levels when the deepest list or object is empty, so the `CHECK` alone does not hold the limit.
- The table below compares 10,000 rows, each with a list of 1,000 numbers. The times are rough: other programs also ran, with a load average of 105 to 139. The numbers with two decimals had one run, and the others had two.

  | Numbers      | Measure                                | `NVARCHAR(MAX)` | `json`         |
  | ------------ | -------------------------------------- | --------------- | -------------- |
  | 17 digits    | `OPENJSON` over each list              | 13.8 s, 14.3 s  | 66.0 s, 51.2 s |
  | 17 digits    | `JSON_VALUE` of the last item, by path | 8.1 s, 7.2 s    | 0.28 s, 0.08 s |
  | 17 digits    | Size                                   | 391.7 MB        | 168.3 MB       |
  | Two decimals | `OPENJSON` over each list              | 8.1 s           | 93.5 s         |
  | Two decimals | `JSON_VALUE` of the last item, by path | 3.4 s           | 0.19 s         |
  | Two decimals | Size                                   | 156.9 MB        | 156.9 MB       |

**The leaders.** Each source was read at the commit in its link. Three of the four store text, and dlt uses the `json` type.

| Tool    | A list or an object in SQL Server                                            | Source                                                                                                                                                                                                                                                                                                              |
| ------- | ---------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Airbyte | `TEXT`, for an array, an object, a union and an unknown                      | [AirbyteTypeToMssqlType.kt, lines 53 to 59](https://github.com/airbytehq/airbyte/blob/ab668d2438f7cbf1a170860bb70e6c143c0c05ff/airbyte-integrations/connectors/destination-mssql/src/main/kotlin/io/airbyte/integrations/destination/mssql/v2/convert/AirbyteTypeToMssqlType.kt#L53-L59)                            |
| dlt     | `json` for its type `json`; else child tables                                | [factory.py, line 25](https://github.com/dlt-hub/dlt/blob/75950668a83fcacd60f03bf5d0cd7654f155199b/dlt/destinations/impl/mssql/factory.py#L25), [relational.py, lines 170 to 184](https://github.com/dlt-hub/dlt/blob/75950668a83fcacd60f03bf5d0cd7654f155199b/dlt/common/normalizers/json/relational.py#L170-L184) |
| Sling   | `nvarchar(max)` for its type `json`                                          | [sqlserver.yaml, line 626](https://github.com/slingdata-io/sling-cli/blob/7ddf26224b0480e0a5dfce3e486b83aa34a81837/core/dbio/templates/sqlserver.yaml#L626)                                                                                                                                                         |
| Estuary | `varchar(MAX)`, or `nvarchar(MAX)` when the collation does not support UTF-8 | [sqlgen.go, lines 36 to 43](https://github.com/estuary/connectors/blob/4c3b5f3652d67df0dde50d722acad31e09a4d648/materialize-sqlserver/sqlgen.go#L36-L43), [lines 81 to 84](https://github.com/estuary/connectors/blob/4c3b5f3652d67df0dde50d722acad31e09a4d648/materialize-sqlserver/sqlgen.go#L81-L84)             |

Fivetran, read from its docs only, stores `JSON` as [`NVARCHAR`](https://fivetran.com/docs/destinations/sql-server).

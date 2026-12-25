# Every list, struct and open object is one jsonb column

Status: Accepted 2026-12-25 (backlog #10098).

Decision-makers: Ezz, on 2026-12-24, on two splits in one dialog. He chose the option "All jsonb (Recommended)" over "Keep native arrays" for the lists of Postgres (#10078). He also chose "Go" for the field schema as it was on paper, whose rules include one JSON column for each top-level nested field in a SQL store, and no child tables. The names of the options are the words of the session. The elt session 0278e0c6 decided the rest from the leaders it read: the refusal of a changed inner shape, and the table that records the shapes.

A stream can declare a field that is a list, a struct or an open object, at any depth up to 1,000 levels ([ADR 0057 of elt](../../../../elt/docs/adr/0057-a-field-schema-is-recursive-a-struct-has-exactly-its-declared-keys-and-a-changed-inner-shape-refuses-the-stored-rows.md)). That ADR leaves two questions to each destination: which column type holds such a field, and where the destination records its shape. This ADR answers them for Postgres.

Before this decision, a list of scalars was a native array, such as `BIGINT[]` or `TEXT[]`, and a list of objects was `JSONB[]`.

- **A list of lists does not always fit a native array.** Postgres needs [matching extents for each dimension](https://www.postgresql.org/docs/18/arrays.html), so it refuses `'{{1,2},{3}}'::bigint[]`.
- **One kind of field had two syntaxes for a reader**, and structs and open objects would need `jsonb` in any case (2dde1736f).
- **A change inside an object of a `JSONB[]` was not seen**, because the type of the column stayed the same (#10128).

## Decision

Each field of a stream that is a list, a struct or an open object is one [nested column](../../CONTEXT.md) of type `jsonb`. The column holds the whole value, with all that it nests. No column of a raw table has a Postgres array type, and no item becomes a row of another table.

- **The value.** The load checks that the value has the declared shape. It then sends the canonical JSON text of the value, without NUL characters, and Postgres casts the text to `jsonb` ([`postgres-column.ts`](../../src/postgres-column.ts)).
- **The row hash.** It counts the text that the load sends, not the text that `jsonb` gives back. Thus the same object with its keys in another order makes no new version (#10130).
- **The recorded shape.** Postgres has one type for each nested value, so its catalog cannot tell one shape from another. The destination keeps the spelling of each nested column in `_warehouse._elt_shapes`, with one row for each column of a raw table, a hidden table or a history ([`postgres-shapes.ts`](../../src/postgres-shapes.ts)). `marts.catalog` shows the spelling as the `data_type` of the column.
- **The changed shape.** The load compares the recorded shape with the declared one and follows the rule of ADR 0057 of elt. For the history, a changed shape is a change of type that is not a [widening](../../CONTEXT.md), so the positions before the change expire.
- **The key.** A nested column cannot be a key.

## Considered Options

- **Keep the native arrays, and use `jsonb` only for the new shapes.** No reader of a list then changes its SQL. But Postgres keeps two rules, and a list of lists needs `jsonb` in any case. None of the four leaders in the table below uses a native array for a nested field. This is the option that Ezz did not choose.
- **Child tables: each item of a list is a row that points to its parent.** Of the leaders, only dlt does this by default. ADR 0057 of elt gives the reasons against it.
- **A Postgres composite type for a struct.** No leader read here uses one. A probe on Postgres 18 also showed that Postgres refuses to change the type of a field while a column uses the composite type.
- **One `jsonb` column for each top-level nested field.** This option was selected.

## Consequences

- **A reader uses the `jsonb` functions in place of the array operators.** An index starts at 0, not at 1.

  | Before, on a native array | Now                                                                                         |
  | ------------------------- | ------------------------------------------------------------------------------------------- |
  | `unnest(words)`           | `jsonb_array_elements_text(words)`; for a list of structs, `jsonb_array_elements(variants)` |
  | `'a' = ANY(words)`        | `words ? 'a'`, for a list of strings                                                        |
  | `cardinality(words)`      | `jsonb_array_length(words)`                                                                 |
  | `words[1]`                | `words->>0`                                                                                 |

  The recipe [Read the lists and objects of a stream with SQL](../recipes/read-the-lists-and-objects-of-a-stream.md) gives a full program.

- **The items have no Postgres type.** The items of a list of dates were `DATE` values; now a reader casts each item, such as `(days->>1)::date`. A date of the year `0000` stays as the text that the source sent, and Postgres does not cast it.
- **`jsonb` keeps the value, not the text.** It gives the keys in its own order and can spell a number in another way, such as `1e+37` as 1 and 37 zeros. The number is the same.
- **A struct that gains a field is a changed shape.** [ADR 0057 of elt](../../../../elt/docs/adr/0057-a-field-schema-is-recursive-a-struct-has-exactly-its-declared-keys-and-a-changed-inner-shape-refuses-the-stored-rows.md) accepts this cost, and says which copies then fail, which load again, and which are not refused.
- **The host applies the warehouse declaration again**, because `_elt_shapes` is a new table of it ([ADR 0014](./0014-the-host-applies-the-warehouse-declaration-that-the-destination-exports.md)). Until then, each load throws `SchemaDriftError`.
- **A native array column from before this decision has no recorded shape, so it is a changed shape too.** The same rule of ADR 0057 applies: an overwrite reloads and refuses nothing. Each other copy with a value in the column is refused. It then loads again when its stream declares `listsEveryRow` and its mode is not `append`; else it fails until the host clears it. When no row holds a value, the column becomes `jsonb` in place. Postgres has no cast from `bigint[]` to `jsonb`, so the load sets the type with `NULL` (`#retype` in [`postgres-writer.ts`](../../src/postgres-writer.ts)).
- **The API of a column changed.** `PostgresColumn` lost its property `array` and its kind `object`. Its `type` holds the shape, and its kind is `json`. The batch insert casts a nested value as it casts a scalar, and no longer builds an array item by item.
- **Postgres limits the size of one list.** The [README](../../README.md#locks-and-commits) gives the limit and the error.

## Confirmation

**Tests** (2dde1736f, on Postgres 18). The commit records that all 381 tests of the package passed, and that each listed mutant of the writer, the fit and the columns fails a test.

- [`nested-values.test.ts`](../../src/nested-values.test.ts): one pipeline loads a struct, a list of lists, a list of structs, a map as a list of keys and values, an open object, a list of base64 strings and exact scalars. Each column is `jsonb`, each value reads back equal, and the catalog shows each shape.
- The same file: eight changes of a shape are refused over stored values, and the rows and the checkpoint stay. In an `append_dedup` copy, the same eight load again, once, when the stream lists every row. An `overwrite` and an `overwrite_dedup` whose list changes the type of its items replace the rows and are not refused. A column that is `NULL` in every row takes the new shape. A list whose recorded shape is lost is refused.
- The same file: another order of the keys makes no version, and another order of a list makes one.
- [`index.test.ts`](../../src/index.test.ts): lists of six scalar types, and a list of objects, load as `jsonb` with their items in order, and the forms of the table above read them.
- [`warehouse.test.ts`](../../src/warehouse.test.ts): a load without `_elt_shapes` throws `SchemaDriftError`, and it runs after the host applies the declaration, with its rows kept.

**Measurements**, on PostgreSQL 18.7.

- `'{{1,2},{3}}'::bigint[]` fails with "malformed array literal", and `'[[1,2],[3]]'::jsonb` loads. A change of a `bigint[]` column to `jsonb` fails with "cannot cast type bigint[] to jsonb" (2026-12-25).
- `jsonb` loaded lists to 18,672 levels and objects to 16,340, with the `max_stack_depth` of 2 MB. The limit of elt is 1,000, so this destination needs no limit of its own (2026-12-24).
- Of 100,000 random finite doubles, `jsonb` spelled 95,610 in another way, and each one read back as the same double (2026-12-24).

**The leaders.** Each source was read at the commit in its link.

| Tool    | A list or an object in Postgres                                                | Source                                                                                                                                                                                                                                                                                                                 |
| ------- | ------------------------------------------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Airbyte | `JSONB`, for an array, an object, a union and an unknown                       | [PostgresTableSchemaMapper.kt, lines 92 to 98](https://github.com/airbytehq/airbyte/blob/ab668d2438f7cbf1a170860bb70e6c143c0c05ff/airbyte-integrations/connectors/destination-postgres/src/main/kotlin/io/airbyte/integrations/destination/postgres/schema/PostgresTableSchemaMapper.kt#L92-L98)                       |
| dlt     | `jsonb` for its type `json`; else child tables                                 | [factory.py, line 29](https://github.com/dlt-hub/dlt/blob/75950668a83fcacd60f03bf5d0cd7654f155199b/dlt/destinations/impl/postgres/factory.py#L29), [relational.py, lines 170 to 184](https://github.com/dlt-hub/dlt/blob/75950668a83fcacd60f03bf5d0cd7654f155199b/dlt/common/normalizers/json/relational.py#L170-L184) |
| Sling   | `jsonb` for its type `json`                                                    | [postgres.yaml, line 803](https://github.com/slingdata-io/sling-cli/blob/7ddf26224b0480e0a5dfce3e486b83aa34a81837/core/dbio/templates/postgres.yaml#L803)                                                                                                                                                              |
| Estuary | `JSON`; `JSONB` only behind a flag, for a field that was `JSONB` in its source | [sqlgen.go, lines 40 to 71](https://github.com/estuary/connectors/blob/4c3b5f3652d67df0dde50d722acad31e09a4d648/materialize-postgres/sqlgen.go#L40-L71)                                                                                                                                                                |

Fivetran, read from its docs only, also stores `JSON` as [`jsonb`](https://fivetran.com/docs/destinations/postgresql).

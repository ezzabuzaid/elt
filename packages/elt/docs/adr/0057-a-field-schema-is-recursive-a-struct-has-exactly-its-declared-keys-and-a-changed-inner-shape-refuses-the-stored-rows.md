# A field schema is recursive, a struct has exactly its declared keys, and a changed inner shape refuses the stored rows

Status: Accepted 2026-12-25 (backlog #10098).

Decision-makers: Ezz, on 2026-12-24, on two splits: to start the change of the field schema as it was on paper (he chose the option "Go"), and to keep the two departures from the other loaders, a map as a list of key and value objects and the comparison of the inner shape. His words on the second: "I don't mind keeping all diverganxe. just make sure they didn't do this on purpose". The elt session 0278e0c6 decided the rest from the loaders that it read and the repository's rule that stored data is disposable: the exact keys of a struct, the refusal of a changed inner shape with no check of the stored values, the limit of 1,000 levels, and the comparison in the core.

A source declares each field of a stream with a field schema, and each destination makes a column from it. Before this decision, a field was a scalar, a list of scalars, or a list of objects whose fields are scalars. elt refused each other schema only at run time.

- A nested value of another form had no declaration. A count on 2026-12-24 found 47 fields in 14 sources that carried a nested value as JSON text (#10098).
- A changed item type was not seen. After `integer[]` became `text[]`, one SQLite table held both `[1]` and `["a"]` (#10128). The type of the stored column was the same for both.

## Decision

A field schema is recursive: the items of a list and the fields of a struct are field schemas again. The type `FieldSchema` is a union of four members:

| Member                  | What it declares                                                                      | Spelling of an example              |
| ----------------------- | ------------------------------------------------------------------------------------- | ----------------------------------- |
| `ScalarFieldSchema`     | One scalar, with its format and constraints                                           | `decimal(19,4)`                     |
| `ListFieldSchema`       | A list whose `items` has any field schema; an item is null only where `items` says so | `text?[]`                           |
| `StructFieldSchema`     | An object with declared `properties`                                                  | `struct(city text, floor integer?)` |
| `OpenObjectFieldSchema` | An object with no `properties`, whose keys the source does not know                   | `json`                              |

**The values.**

- **A struct has exactly its declared keys.** Its schema has at least one property, and `required` names each property. A field of a struct can be null where its schema says so, but it is never absent. This is the rule that a record of a stream already has.
- **A map is a list of structs of a key and a value.** No keyword marks it. elt does not refuse a key that comes twice, and keeps both items in their order. In Parquet, the last of two equal keys is [the value](https://github.com/apache/parquet-format/blob/c71c5eff3c6c9a1ce9352b83693bc589cf299b74/LogicalTypes.md?plain=1#L1064).
- **An exact scalar in a nested value is text with its declared format**, such as `int64`, `decimal` or `date-time`. `validateRecords` checks the format at each level.
- **A field nests at most 1,000 levels**, in its schema and in its value. A destination whose store reads fewer levels refuses the field itself, from `declaredLevels` of its shape.
- **A key or a cursor is never a nested field.** This rule did not change.
- **`new Stream()` refuses a schema that breaks these rules**, before any read.

**The changed shape.** `schemaColumns` gives each column a `Shape`, and two shapes have the same `spelling` only when they are the same. A destination records the spelling of each list, struct and open object that it stores. `changedShapes` compares the recorded spellings with the declared ones and gives one sentence for each difference, such as "column parts is integer[] in the table, and is text[] in the stream".

- A changed inner shape is a changed shape. A scalar that becomes a list or an object, and the reverse, is one too. So is a list or an object with no recorded spelling.
- In the three SQL destinations, a changed shape refuses the stored rows when a row holds a value of the column that is not null. The destination asks only whether such a row exists. It does not check or convert a stored value.
- A column that is null in each row takes the new shape in place. The rows and the checkpoint stay.
- An append of elt-parquet refuses a changed shape when the table holds rows.
- The refusal is a `StoredRowsRefusedError` with the `refusal` `'type'`. `afterRefusal()` then reloads a stream that declares `listsEveryRow`, in each mode but `append` ([ADR 0052](./0052-a-stream-whose-every-sync-lists-every-row-declares-it-so-a-destination-can-load-it-again-from-its-upstream.md)). Each other copy fails, and keeps its rows and its checkpoint until the host clears it.
- An overwrite keeps no stored row, so it reloads and refuses nothing.

**A returning column.** After this decision, #10386 made elt-sqlite, elt-postgresql and elt-sqlserver keep a column that the stream no longer has in the raw table. Such a column is returning when the stream has it again, and `keptColumns` finds it because the stored reader view does not show it. In these three destinations:

- A returning column of the same shape shows its old values again.
- A returning column of another shape refuses nothing. The destination first puts the rows that hold a value of it in the history. It then makes the column empty in the stored rows and records the new shape. elt-postgresql and elt-sqlserver also expire the positions before the change.
- A changed column that the stream did not lose still refuses the stored rows, also in a run in which another column returns.

elt-parquet refuses the returning column of an append as it refuses each changed shape.

Where a destination records the spellings, and which column type it uses, is in the docs of that destination.

## Considered Options

- **Keep the flat schema, and give a nested value as JSON text.** The schema then says nothing about the value, so elt cannot check it or see that its shape changed. Airbyte declares a nested value with a recursive schema ([JsonSchemaToAirbyteType.kt, lines 142 to 177](https://github.com/airbytehq/airbyte/blob/ab668d2438f7cbf1a170860bb70e6c143c0c05ff/airbyte-cdk/bulk/core/load/src/main/kotlin/io/airbyte/cdk/load/data/json/JsonSchemaToAirbyteType.kt#L142-L177)).
- **Child tables: each item of a list is a row that points to its parent.** Of the loaders read, only dlt does this by default ([relational.py, lines 154 to 186](https://github.com/dlt-hub/dlt/blob/75950668a83fcacd60f03bf5d0cd7654f155199b/dlt/common/normalizers/json/relational.py#L154-L186)). Airbyte stopped it, because such tables "are hard to join and take additional space" ([airbyte #25194](https://github.com/airbytehq/airbyte/issues/25194)). A source that wants a row for each item declares a stream, as Calendar does for its [alarms](../../../sources/apple/calendar/src/streams/alarms-stream.ts).
- **Postgres native arrays for lists.** A list of lists of different lengths does not fit one: a probe got "malformed array literal". A list of scalars and a list of objects also had two reader syntaxes (2dde1736f). Ezz chose "All jsonb (Recommended)" on 2026-12-24. The details belong to elt-postgresql.
- **A map as one object.** Airbyte's Parquet reader makes one ([parquet_parser.py, line 162](https://github.com/airbytehq/airbyte-python-cdk/blob/e47853c69dda434e0e0e398dd79705aed3b4cbd4/airbyte_cdk/sources/file_based/file_types/parquet_parser.py#L162)). An object loses a key that comes twice: `jsonb` of Postgres [keeps only the last value](https://www.postgresql.org/docs/18/datatype-json.html), and a probe of the `json` type of SQL Server 2025 kept only the first. The keys also lose their type, since each key of an object is text.
- **Check each stored value against the new shape, and keep the values that fit.** The plan had this check, so that a struct that gains a field that may be null does not fail its copy. It cannot do that: a struct has exactly its declared keys, so no stored value fits a struct that gained a field. It also costs a read of each stored value.
- **Compare nothing inside a nested column.** The JSON columns of Airbyte work so: its comparison knows only the type of the column ([TableSchemaEvolutionClient.kt, lines 134 to 175](https://github.com/airbytehq/airbyte/blob/ab668d2438f7cbf1a170860bb70e6c143c0c05ff/airbyte-cdk/bulk/core/load/src/main/kotlin/io/airbyte/cdk/load/component/TableSchemaEvolutionClient.kt#L134-L175)). One column then holds values of two shapes with no error, which is the defect of #10128.

## Consequences

- One source declaration serves each destination, and the record type follows from the schema at each level (`SchemaRecord`).
- **A struct that gains or loses a field is a changed shape.** A copy that holds a value of it reloads or fails, although a new top-level field evolves in place ([ADR 0006](./0006-a-stream-whose-fields-change-keeps-its-rows-and-its-checkpoint.md)). This is the cost of the exact keys. A source whose keys change often declares an open object.
- An open object has one spelling, `json`, so a change inside it is not seen.
- A source must give each key of a struct, with null for a value that it does not have.
- `validateRecords` refuses `-0` and a hole of a list inside a nested value, because JSON text cannot carry them back.
- The comparison and its sentence are in the core, since three SQL destinations had each written their own and the copies had already drifted (35630bf5f). The storage of the spellings stays with each destination.

## Confirmation

**Tests.**

- [`nested-fields.test.ts`](../../src/nested-fields.test.ts) (fc27324e1, 35630bf5f): the values that each shape takes and refuses, the limit of 1,000 levels, the spellings, and each kind of changed shape with its sentence. Six mutants of `changed-shapes.ts`, `open-shape.ts` and `struct-shape.ts` each fail it (35630bf5f).
- `nested-values.test.ts` of [elt-sqlite](../../../destinations/sqlite/src/nested-values.test.ts) (858493d06), [elt-postgresql](../../../destinations/postgresql/src/nested-values.test.ts) (2dde1736f) and [elt-sqlserver](../../../destinations/sqlserver/src/nested-values.test.ts) (e5b73f158): the refusal over stored values. [`append.test.ts`](../../../destinations/parquet/src/append.test.ts) of elt-parquet (1793fd5ca): the refusal of an append, also after a run without the column.
- `kept-columns.test.ts` of [elt](../../src/kept-columns.test.ts) (8c2dc716d), [elt-sqlite](../../../destinations/sqlite/src/kept-columns.test.ts) (6ca7686b4), [elt-postgresql](../../../destinations/postgresql/src/kept-columns.test.ts) (8784b102b) and [elt-sqlserver](../../../destinations/sqlserver/src/kept-columns.test.ts) (93965f97c): the returning column. A list that comes back with other items is empty and has the new shape.

**Measurements.**

- The new contract changed nothing that was stored before it: 1,120 records through each of SQLite, Postgres, SQL Server and Parquet, before and after, gave no difference (fc27324e1).
- Of 563,632 generated records, the new check refuses 5,829 that the old check accepted, each for a `-0` or a hole of a list. It accepts none that the old check refused (fc27324e1).
- On Node.js 26, the copy of a schema overflows the stack past 1,650 levels, and the copy of a value past 1,870 ([`nesting.ts`](../../src/core/shapes/nesting.ts)). A probe of SQLite 3.54.1 found that `json_valid` accepts at most 1,000 levels.

**The two departures.** Ezz asked whether the other loaders chose their way on purpose. The check found no reason against either departure:

- **A map.** No reason was found in Airbyte, Estuary or Sling for one object. The layout of Arrow's Map is made so that a system without maps "can make Map an alias for List" ([Schema.fbs, line 141](https://github.com/apache/arrow/blob/eaeda98717406b0a312af4433412153993ea7192/format/Schema.fbs#L141)).
- **The inner shape.** Airbyte chose to type only the top level: "We will always `Type` the top-level properties" ([airbyte #25194](https://github.com/airbytehq/airbyte/issues/25194)). It gives no reason against a comparison inside, and it compares nested structs where its store has them ([IcebergTypesComparator.kt, lines 12 to 18](https://github.com/airbytehq/airbyte/blob/ab668d2438f7cbf1a170860bb70e6c143c0c05ff/airbyte-cdk/bulk/toolkits/load-iceberg-parquet/src/main/kotlin/io/airbyte/cdk/load/toolkits/iceberg/parquet/IcebergTypesComparator.kt#L12-L18)). dlt argues for a change that is "visible at the table level, not hidden inside a JSON blob you find out about when a query fails" ([dlt, schema evolution guide](https://dlthub.com/blog/schema-evolution-guide)).

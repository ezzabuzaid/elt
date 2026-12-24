# hyparquet reads only what the file stores, and the codec makes each value exact

Status: Accepted 2026-12-24 (backlog #10078).

Decision-makers: the Claude Code session 0278e0c6-49b0-4f3b-92e2-abaffeb32f13 of 2026-12-24, on the evidence of the hyparquet probe report and the first code review of the package.

This codec gives each value of a Parquet file as the file stores it. It uses [hyparquet](https://github.com/hyparam/hyparquet) 1.35.3 to decode the pages. A Parquet schema says two things of a leaf: its physical type, which is how the bytes are stored, and its annotation, which is what the value means. hyparquet acts on both. It decodes the physical type, and then it converts the value by the annotation into a JavaScript value that is easy to use. That second step loses data.

A probe on 2026-12-24 read these files with the defaults of hyparquet 1.35.3:

| In the file                                           | What hyparquet gives             | Where in hyparquet    |
| ----------------------------------------------------- | -------------------------------- | --------------------- |
| `DECIMAL(38,2)` with 38 nines as its digits           | `1e+36`                          | `src/convert.js:109`  |
| `DECIMAL(18,2)` on `INT64`, 9999999999999999.99       | `10000000000000000`              | `src/convert.js:120`  |
| A timestamp of 1,234,567 microseconds                 | A `Date` at 1.234 seconds        | `src/convert.js:33`   |
| A map with the keys 2, 1 and 10                       | `{"1":"a","2":"b","10":"c"}`     | `src/assemble.js:144` |
| A map with the keys `__proto__` and `k`               | Only `k`                         | `src/assemble.js:148` |
| A map with two structs as keys                        | One entry, `[object Object]`     | `src/assemble.js:148` |
| Two columns named `id`, with 1 and 3 in the first row | `[1, 1]` for the row as an array | `src/rowgroup.js:202` |

hyparquet has a `parsers` option that replaces some of these conversions, such as those of a timestamp and a date. It has none for a decimal, a map or a repeated name. It also refuses `BSON` and `INTERVAL` when they are converted types (`src/convert.js:140-145`).

## Decision

hyparquet decodes the physical types and the nesting, and nothing more. The codec does each conversion that an annotation asks for.

- **The schema that hyparquet gets has no annotation but that of a text.** `SchemaReader` (`src/schema.ts`) reads the real schema of the footer into the types that a caller sees. Beside them, it builds a second schema for hyparquet, with only the physical type, the length, the repetition and the number of children of each element.
- **Each field in that schema is named by its place in its group: `0`, `1`, `2`.** A place is unique, and a name is not: a name can repeat, and it can be `__proto__`. The caller still gets the real names in `columns`.
- **A text keeps its annotation.** `TextReader` gives `STRING` for a string, an enum and a JSON document. hyparquet then decodes each text of a dictionary one time, and the rows share the string. The codec gives its own decoder for it (`textFromBytes`), which does not replace a byte that is not UTF-8 with U+FFFD. The row that holds such a text gives a `ParquetValueError`. A JSON document stays text.
- **An `INT96` is read as a `FIXED_LEN_BYTE_ARRAY` of 12 bytes.** hyparquet joins the two words of an `INT96` into one integer, which loses the sign of the nanoseconds ([hyparquet issue 232](https://github.com/hyparam/hyparquet/issues/232)). It is the one leaf whose physical type changes in the second schema.
- **One reader class for each way of storing a value makes the exact value** (`src/value-readers.ts`). For example, `DecimalReader` makes a `ParquetDecimal` from the unscaled integer and the scale, and `BigintReader` gives a timestamp as the count of its own unit. `ListReader`, `GroupReader` and `WrapperReader` make the lists, the maps and the groups. A map is a list of `{ key, value }`, in the order of the file.

The codec also reads the footer with `geoparquet: false` and the rows with `utf8: false`. Without the first, hyparquet adds an annotation from the key-value metadata of GeoParquet. Without the second, it decodes a `BYTE_ARRAY` with no annotation as text.

## Considered Options

- **The defaults of hyparquet.** They round, cut or lose the values in the table above.
- **Custom `parsers`, with only the annotations that have no parser removed.** The probe report proposed this for `DECIMAL`, `BSON`, `INTERVAL`, `MAP`, `MAP_KEY_VALUE` and `VARIANT`, and it read plain values exactly. But then two packages share the conversions, and each annotation needs a check of which one does it. It also keeps the names, so two columns of one name still read as the first, and it keeps hyparquet's reading of the lists of old writers, which has a wrong shape ([hyparquet issue 249](https://github.com/hyparam/hyparquet/issues/249)).
- **Wait for a decimal parser in hyparquet.** [Pull request 247](https://github.com/hyparam/hyparquet/pull/247) adds `decimalFromUnscaled`. It was open on 2026-12-24, and it covers only the decimal.

## Consequences

- The codec owns the rules of the format for annotations: which physical types each one allows, the lists and maps of old writers, and the older converted types. An annotation that the codec does not know, or that the format does not allow on the physical type, gives the kind `unknown` and the value that the file stores.
- A caller gets exact values and not ready ones. A timestamp is a bigint and not a `Date`, a decimal is a `ParquetDecimal`, and a `VARIANT` is its stored parts, which the codec does not decode.
- The codec gives hyparquet a changed copy of the metadata. The `metadata` option is public, but the docs of hyparquet do not describe this use. A new version of hyparquet can thus change what the codec reads, and the tests below must catch it.
- A group with two fields of one name, or with a field named `__proto__`, is still refused when the file opens. A row gives a group as an object, and an object holds one value for a name. Two columns of one name are read, because a row is an array.
- An exact value is not a check for damage. hyparquet reads the checksum of a page and does not compare it (#10146).

## Confirmation

The decision is in the first commit of the package, `39b1018305b339c60ac1d61968ca8124d06fcb37`. `npx nx run codec-parquet:test -- src/values.test.ts src/nested.test.ts` passed on 2026-12-24.

- `src/values.test.ts`, "each value of each scalar type is the one that DuckDB reads from the file": a property test writes files with DuckDB, and compares each value with the one that DuckDB reads. It has decimals on `INT32`, `INT64` and `FIXED_LEN_BYTE_ARRAY`, and timestamps in milliseconds, microseconds and nanoseconds.
- `src/values.test.ts`, the examples "… is exact in a column that can be null and in one that cannot": the ends of each type, such as `DECIMAL(38,10)` with 38 digits, `BSON` and `INTERVAL`.
- `src/values.test.ts`, "INT96 gives its Julian day and its signed nanoseconds" and "JSON is the text that the file holds".
- `src/nested.test.ts`, "a map keeps the type and the order of its keys, and a key named \_\_proto\_\_", "a map with a struct for a key keeps two keys" and "a map keeps a key that it holds twice".
- `src/nested.test.ts`, "two columns of one name each give their own values": the rows are `[1, 3, 5]` and `[2, 4, 6]`, with a third column named `__proto__`.
- The implementer of the package reports a comparison with DuckDB on the [Apache test files](https://github.com/apache/parquet-testing) before the commit: 10,562,775 cells compared, and 141 files equal in full. The other files were not equal in full: DuckDB prints a geometry and a `VARIANT` in another form, some files DuckDB cannot read, and some are encrypted or damaged. This comparison is not in the tests.
- The first code review examined the second schema and its names by place, which the plan for the package did not have, and found that they hold up. It found no defect in the exact values of the tested types, the old lists or the maps. Its verdict on the package was "ship after fixes", for three defects in other parts.

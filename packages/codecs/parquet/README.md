# @eltjs/codec-parquet

A Parquet file keeps its rows in row groups, and the metadata in its footer says which columns and row groups it has. This package reads one file: the columns and the row groups from the metadata, with no row read, and then the rows of one row group at a time. Each value comes back as the file stores it: a 64-bit integer as a bigint, a decimal as its unscaled integer and its scale, a timestamp as the count of its own unit. Nothing is rounded.

The package decodes with [hyparquet](https://github.com/hyparam/hyparquet), whose defaults round a decimal and cut a timestamp to the millisecond ([ADR 0001](./docs/adr/0001-hyparquet-reads-only-what-the-file-stores-and-the-codec-makes-each-value-exact.md)). It takes the path of one file. It does not find files, and it does not know what the rows mean.

The words in these documents have one meaning each. See the glossary in [CONTEXT.md](./CONTEXT.md).

## Use it

```sh
npm install @eltjs/codec-parquet
```

The package has ES modules only. This repository runs it on Node.js 26.

The examples read `orders.parquet`, a file of three rows in two row groups. This program writes it with [hyparquet-writer](https://www.npmjs.com/package/hyparquet-writer) (`npm install hyparquet-writer`):

```ts title="write-orders.ts"
import { writeFile } from 'node:fs/promises';

import { parquetWriteBuffer } from 'hyparquet-writer';

const file = parquetWriteBuffer({
  schema: [
    { name: 'root', num_children: 3 },
    { name: 'id', type: 'INT64', repetition_type: 'REQUIRED' },
    {
      name: 'total',
      type: 'INT64',
      converted_type: 'DECIMAL',
      precision: 18,
      scale: 2,
      repetition_type: 'OPTIONAL',
    },
    {
      name: 'placed',
      type: 'INT64',
      logical_type: {
        type: 'TIMESTAMP',
        isAdjustedToUTC: true,
        unit: 'MICROS',
      },
      repetition_type: 'REQUIRED',
    },
  ],
  columnData: [
    {
      name: 'id',
      data: [9007199254740993n, 9007199254740994n, 9007199254740995n],
    },
    { name: 'total', data: [19.99, null, 5] },
    {
      name: 'placed',
      data: [1798106400000001n, 1798106400000002n, 1798106400000003n],
    },
  ],
  rowGroupSize: 2,
});
await writeFile('orders.parquet', new Uint8Array(file));
```

`openParquet` opens the file and reads its footer. `rows()` of a row group gives its rows, each as an array of values in the order of the columns:

```ts title="read-orders.ts"
import { openParquet } from '@eltjs/codec-parquet';

await using file = await openParquet('orders.parquet');
for (const group of file.rowGroups) {
  const rows = await group.rows();
  for (const [index, [id, total, placed]] of rows.entries())
    console.log(group.firstRow + index, id, total, placed);
}
```

Output:

```
0 9007199254740993n ParquetDecimal { unscaled: 1999n, scale: 2 } 1798106400000001n
1 9007199254740994n null 1798106400000002n
2 9007199254740995n ParquetDecimal { unscaled: 500n, scale: 2 } 1798106400000003n
```

A number of JavaScript cannot hold `9007199254740993`, so the `id` is a bigint. `toString()` of a `ParquetDecimal` gives every digit: `19.99` for the first row and `5.00` for the last ([src/values.test.ts](./src/values.test.ts)).

`await using` closes the file at the end of the block. One file handle serves every read until then, so a file that another program replaces by a rename still reads as the old file ([ADR 0003](./docs/adr/0003-one-file-handle-serves-every-read-until-the-file-is-disposed.md)). A program that does not dispose the file keeps the handle open.

## Look at the columns before the rows

`openParquet` reads no row, so a program can see the columns and the row groups first:

```ts title="read-footer.ts"
import { openParquet } from '@eltjs/codec-parquet';

await using file = await openParquet('orders.parquet');
console.log(file.rowCount);
for (const { index, firstRow, rowCount } of file.rowGroups)
  console.log({ index, firstRow, rowCount });
for (const { name, nullable, type } of file.columns)
  console.log(name, nullable, type);
```

Output:

```
3
{ index: 0, firstRow: 0, rowCount: 2 }
{ index: 1, firstRow: 2, rowCount: 1 }
id false {
  kind: 'integer',
  physical: { name: 'INT64' },
  bitWidth: 64,
  signed: true
}
total true {
  kind: 'decimal',
  physical: { name: 'INT64' },
  precision: 18,
  scale: 2
}
placed false {
  kind: 'timestamp',
  physical: { name: 'INT64' },
  unit: 'micros',
  isAdjustedToUTC: true
}
```

- `firstRow` and `index` count from 0 in the file. Row `i` of the array that `rows()` gives is row `firstRow + i` of the file.
- `rowCount` of the file is the sum of its row groups. The metadata has a count of its own, which some writers leave at 0 ([src/open.test.ts](./src/open.test.ts)).
- Two columns can have one name. Use the place of a column, not its name, to find its value ([src/nested.test.ts](./src/nested.test.ts)).
- `keyValueMetadata` has the keys and values of the writer. A key can repeat, and its value can be null.
- `footerDigest` is the SHA-256 of the footer, in base64url. A different digest proves that the footer changed. An equal digest does not prove equal rows: see [What the package does not do](#what-the-package-does-not-do).

## Know which value each type gives

`type.kind` of a column says which value its rows give. A value that is null in the file is `null` for each kind.

| `kind`                  | Value                                                                                 |
| ----------------------- | ------------------------------------------------------------------------------------- |
| `boolean`               | boolean                                                                               |
| `integer`               | number for a `bitWidth` of 8, 16 or 32; bigint for 64                                 |
| `float`                 | number, with NaN, the infinities and -0                                               |
| `decimal`               | `ParquetDecimal`: the bigint `unscaled` and the number `scale`                        |
| `date`                  | number: days since 1970-01-01                                                         |
| `time`                  | since midnight, a number for the unit `millis`; a bigint for `micros` and `nanos`     |
| `timestamp`             | bigint: the count of `unit` since 1970-01-01T00:00:00                                 |
| `int96`                 | `ParquetInt96`: the number `julianDay` and the bigint `nanoseconds`, which has a sign |
| `interval`              | `ParquetInterval`: `months`, `days` and `milliseconds`                                |
| `string`, `enum`        | string                                                                                |
| `json`                  | string: the text of the document, not parsed                                          |
| `uuid`                  | string: 8-4-4-4-12 hexadecimal digits in lower case                                   |
| `bson`                  | `Uint8Array`: the BSON document                                                       |
| `bytes`                 | `Uint8Array`                                                                          |
| `geometry`, `geography` | `Uint8Array`: WKB                                                                     |
| `null`                  | `null`, always                                                                        |
| `list`                  | array of the values of `element`                                                      |
| `map`                   | array of `{ key, value }`, in the order of the file, with each key that repeats       |
| `group`                 | object with one property for each field                                               |
| `variant`               | object of the raw parts: `metadata`, `value` and, when it is shredded, `typed_value`  |
| `unknown`               | the value of the type in `type.type`, which is what the file stores                   |

- A timestamp is in UTC when `isAdjustedToUTC` is true. When it is false, it is the time on a wall clock of no zone.
- The kind `unknown` is for an annotation that does not fit what the file stores, or that this package does not know. `annotation` has its name, or the id of its field in the union `LogicalType` of [parquet.thrift](https://github.com/apache/parquet-format/blob/master/src/main/thrift/parquet.thrift).
- The algorithm `SPHERICAL` of a `geography` can be wrong. The format gives it to a type that names none, and hyparquet does not tell such a type from one with an algorithm of a newer version of the format ([src/parquet-type.ts](./src/parquet-type.ts)).

The tests compare the values with those that DuckDB reads from the same files ([src/values.test.ts](./src/values.test.ts), [src/nested.test.ts](./src/nested.test.ts)). [src/parquet-type.test.ts](./src/parquet-type.test.ts) maps every kind to a JSON Schema, and reads lists, maps and decimals, with no type assertion.

## Stop a read

Give an `AbortSignal`. The signal of `openParquet` stops the open and every later read of the file. The signal of `rows()` stops that read only, and the file reads on after it ([src/open.test.ts](./src/open.test.ts)).

```ts title="stop-read.ts"
import { openParquet } from '@eltjs/codec-parquet';

await using file = await openParquet('orders.parquet', {
  signal: AbortSignal.timeout(60_000),
});
for (const group of file.rowGroups) {
  const rows = await group.rows({ signal: AbortSignal.timeout(10_000) });
  console.log(rows.length);
}
```

The promise rejects with the reason of the signal. The package looks at the signal before and after each read of bytes, so a signal does not stop the decoding of bytes that are already there.

## Errors

Each error class of the package has the `path` of the file. `openParquet` checks the footer before any row is read, and refuses a file when the footer shows that the package cannot read it. [ADR 0002](./docs/adr/0002-a-file-that-hyparquet-would-misread-or-crash-on-is-refused-when-it-opens.md) says why a file that hyparquet would misread, crash on or not decode is refused at the open, and lists some of the checks. The table has the errors for all of them.

| Error                     | When                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| ------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `NotParquetError`         | At the open: the file does not start as a Parquet file.                                                                                                                                                                                                                                                                                                                                                                                 |
| `UnfinishedParquetError`  | At the open: the file starts as a Parquet file, or has fewer than 4 bytes and they can be the start of one, and has no whole footer at its end. A writer has not finished it, or it was cut short. A later try can succeed.                                                                                                                                                                                                             |
| `EncryptedParquetError`   | At the open: the footer or a column is encrypted.                                                                                                                                                                                                                                                                                                                                                                                       |
| `UnsupportedParquetError` | At the open: the file uses a part of the format that the package cannot read, such as a compression that it does not decode. The items on LZO, on names and on the other parts in [What the package does not do](#what-the-package-does-not-do) give the cases.                                                                                                                                                                         |
| `DamagedParquetError`     | At the open: the metadata does not decode, or it breaks the format. For example, a row group has no row count, or a column chunk is not in the bytes before the footer. At `rows()`: the pages of the row group do not decode, or the file lost bytes after it was opened. `rowGroup` is the place of the row group, or null for damage that is of no one row group. `cause` is the error that stopped the decoding, when there is one. |
| `ParquetValueError`       | At `rows()`: a value has no exact form. A text is not UTF-8 or is longer than a string of JavaScript can be, the pages of a column chunk end before the row, or a value is not of the type that the schema gives, such as a value in a column of the kind `null`. `column` and `row` say where, and `row` counts from 0 in the file.                                                                                                    |

These errors pass through unchanged, because they say nothing of what the file holds ([src/open-file.ts](./src/open-file.ts)):

- **An error of the file system**, such as `ENOENT` for a path with no file, or `EBADF` for a read after the dispose.
- **A `RangeError` for memory that ran out**, when the package allocates the bytes of a read or decompresses a page itself (GZIP, BROTLI, ZSTD, LZ4 and LZ4_RAW). In a probe with little memory left, a page in LZ4_RAW gave this error. A page in GZIP or ZSTD ended the process inside Node.js, and no `catch` sees that. No probe result is recorded for BROTLI and LZ4.
- **The reason of a signal**, such as an `AbortError`.

A `DamagedParquetError` can also be memory that ran out. hyparquet allocates the memory for a SNAPPY page and for the decoded values itself, and its error does not tell the two apart ([src/errors.ts](./src/errors.ts)). Look at `cause` before you call a large file damaged.

```ts title="read-errors.ts"
import { writeFile } from 'node:fs/promises';

import {
  NotParquetError,
  UnfinishedParquetError,
  openParquet,
} from '@eltjs/codec-parquet';

await writeFile('orders.csv', 'id,total\n1,19.99\n');
await writeFile('draft.parquet', 'PAR1');

for (const path of ['orders.csv', 'draft.parquet', 'missing.parquet']) {
  try {
    await using file = await openParquet(path);
    console.log(`${path}: ${file.rowCount} rows`);
  } catch (error) {
    if (error instanceof UnfinishedParquetError)
      console.log(`try again later: ${error.message}`);
    else if (error instanceof NotParquetError)
      console.log(`skip ${error.path}`);
    else console.log(`not an error of the package: ${error}`);
  }
}
```

Output:

```
skip orders.csv
try again later: draft.parquet starts as a Parquet file and has no footer at its end: it is still being written, or it was cut short
not an error of the package: Error: ENOENT: no such file or directory, open 'missing.parquet'
```

## What the package does not do

- **It does not read a part of a row group.** The whole row group is in memory, as compressed and as decoded, and the writer chose its size. hyparquet has no public way to read a row group by page when the file has no offset index, and DuckDB writes none. A row group with a very large row count ends the process with a heap failure that no `catch` sees: a count of 2^28 did so in a probe (#10184). Look at `rowCount` of the row group before you read a file that you do not trust.
- **It does not check the checksum of a page.** hyparquet decodes the checksum and does not compare it, so a file with changed bytes can read as wrong values with no error (#10146). The package does check the length of each page in LZ4 and LZ4_RAW, and calls a page of another length damaged ([src/compression.test.ts](./src/compression.test.ts)).
- **It does not prove that two files have equal rows.** `footerDigest` covers only the footer. Two files with different rows of the same sizes can have the same footer. This is also so when the writer gives statistics, because they give only the smallest and the largest value of a column ([src/parquet-file.ts](./src/parquet-file.ts)).
- **It does not decrypt.** A file with an encrypted footer or column is refused.
- **It does not read LZO, or a compression of a newer version of the format.** It reads files with no compression and files in SNAPPY, GZIP, BROTLI, ZSTD, LZ4 and LZ4_RAW ([src/decompressors.ts](./src/decompressors.ts)).
- **It does not read a group with two fields of one name, or with a field named `__proto__`.** A group is an object, which holds one value for each name ([src/schema.ts](./src/schema.ts)). Two columns of one name do read, and so does a map with a key named `__proto__`.
- **It does not read some other parts of the format.** `openParquet` refuses a file with one of these ([src/footer.test.ts](./src/footer.test.ts), [src/open.test.ts](./src/open.test.ts)):
  - an encoding, a time unit or a physical type that hyparquet does not know, such as one of a newer version of the format
  - a leaf whose levels can be in the old encoding BIT_PACKED, which hyparquet reads as RLE
  - a column chunk whose rows are in another file, as in the `_metadata` file of Spark
  - a column chunk with no metadata
- **It does not find each leaf whose levels are in BIT_PACKED.** When a leaf has definition levels and no repetition levels, and its column chunk lists both RLE and BIT_PACKED, the file opens. If the levels are in BIT_PACKED, values can be lost with no error, because hyparquet reads the levels as RLE. In a probe of 3,000 random files with such levels, 46 read wrong with no error, the other 2,954 were refused as damage, and none read right. The files of the probe did not list RLE, so the package now refuses them at the open ([src/encodings.ts](./src/encodings.ts)).
- **It does not write.** [@eltjs/elt-parquet](../../destinations/parquet/README.md) writes Parquet files from a pipeline.

## API

`Leaf`, `Stored`, `FixedBytes` and `KnownType` are names of this block only. `ParquetFile` and `ParquetRowGroup` are exported as types: `openParquet` makes them.

```ts
function openParquet(
  path: string,
  options?: ParquetReadOptions,
): Promise<ParquetFile>;

interface ParquetReadOptions {
  readonly signal?: AbortSignal;
}

class ParquetFile implements AsyncDisposable {
  readonly path: string;
  readonly columns: readonly ParquetField[];
  readonly rowGroups: readonly ParquetRowGroup[];
  readonly rowCount: number;
  readonly keyValueMetadata: readonly ParquetKeyValue[];
  readonly footerDigest: string;
  [Symbol.asyncDispose](): Promise<void>;
}

class ParquetRowGroup {
  readonly index: number;
  readonly firstRow: number;
  readonly rowCount: number;
  rows(options?: ParquetReadOptions): Promise<ParquetRow[]>;
}

interface ParquetKeyValue {
  readonly key: string;
  readonly value: string | null;
}

interface ParquetField {
  readonly name: string;
  readonly nullable: boolean;
  readonly type: ParquetType;
}

type PhysicalType =
  | Stored<'BOOLEAN'>
  | Stored<'INT32'>
  | Stored<'INT64'>
  | Stored<'INT96'>
  | Stored<'FLOAT'>
  | Stored<'DOUBLE'>
  | Stored<'BYTE_ARRAY'>
  | FixedBytes;

interface Stored<Name extends string> {
  readonly name: Name;
}

interface FixedBytes<
  Length extends number = number,
> extends Stored<'FIXED_LEN_BYTE_ARRAY'> {
  readonly length: Length;
}

type ParquetTimeUnit = 'millis' | 'micros' | 'nanos';

interface Leaf<Kind extends string, Physical extends PhysicalType> {
  readonly kind: Kind;
  readonly physical: Physical;
}

type ParquetLeafType =
  | Leaf<'boolean', Stored<'BOOLEAN'>>
  | (Leaf<'integer', Stored<'INT32'>> & {
      readonly bitWidth: 8 | 16 | 32;
      readonly signed: boolean;
    })
  | (Leaf<'integer', Stored<'INT64'>> & {
      readonly bitWidth: 64;
      readonly signed: boolean;
    })
  | (Leaf<'float', FixedBytes<2>> & { readonly bitWidth: 16 })
  | (Leaf<'float', Stored<'FLOAT'>> & { readonly bitWidth: 32 })
  | (Leaf<'float', Stored<'DOUBLE'>> & { readonly bitWidth: 64 })
  | (Leaf<
      'decimal',
      Stored<'INT32'> | Stored<'INT64'> | Stored<'BYTE_ARRAY'> | FixedBytes
    > & { readonly precision: number; readonly scale: number })
  | Leaf<'date', Stored<'INT32'>>
  | (Leaf<'time', Stored<'INT32'>> & {
      readonly unit: 'millis';
      readonly isAdjustedToUTC: boolean;
    })
  | (Leaf<'time', Stored<'INT64'>> & {
      readonly unit: 'micros' | 'nanos';
      readonly isAdjustedToUTC: boolean;
    })
  | (Leaf<'timestamp', Stored<'INT64'>> & {
      readonly unit: ParquetTimeUnit;
      readonly isAdjustedToUTC: boolean;
    })
  | Leaf<'int96', Stored<'INT96'>>
  | Leaf<'interval', FixedBytes<12>>
  | Leaf<'string', Stored<'BYTE_ARRAY'>>
  | Leaf<'enum', Stored<'BYTE_ARRAY'>>
  | Leaf<'json', Stored<'BYTE_ARRAY'>>
  | Leaf<'uuid', FixedBytes<16>>
  | Leaf<'bson', Stored<'BYTE_ARRAY'>>
  | Leaf<'bytes', Stored<'BYTE_ARRAY'> | FixedBytes>
  | (Leaf<'geometry', Stored<'BYTE_ARRAY'>> & { readonly crs: string })
  | (Leaf<'geography', Stored<'BYTE_ARRAY'>> & {
      readonly crs: string;
      readonly algorithm: string;
    })
  | Leaf<'null', PhysicalType>;

type KnownType =
  | ParquetLeafType
  | { readonly kind: 'list'; readonly element: ParquetField }
  | {
      readonly kind: 'map';
      readonly key: ParquetField;
      readonly value: ParquetField;
    }
  | { readonly kind: 'group'; readonly fields: readonly ParquetField[] }
  | { readonly kind: 'variant'; readonly fields: readonly ParquetField[] };

type ParquetType =
  | KnownType
  | {
      readonly kind: 'unknown';
      readonly annotation: string | number;
      readonly type: KnownType;
    };

type ParquetRow = ParquetValue[];

type ParquetValue =
  | null
  | boolean
  | number
  | bigint
  | string
  | Uint8Array
  | ParquetDecimal
  | ParquetInt96
  | ParquetInterval
  | ParquetValue[]
  | ParquetGroup;

type ParquetGroup = { [field: string]: ParquetValue };

class ParquetDecimal {
  constructor(unscaled: bigint, scale: number);
  readonly unscaled: bigint;
  readonly scale: number;
  toString(): string;
}

class ParquetInt96 {
  constructor(julianDay: number, nanoseconds: bigint);
  readonly julianDay: number;
  readonly nanoseconds: bigint;
}

class ParquetInterval {
  constructor(months: number, days: number, milliseconds: number);
  readonly months: number;
  readonly days: number;
  readonly milliseconds: number;
}

class NotParquetError extends Error {
  readonly path: string;
}

class UnfinishedParquetError extends Error {
  readonly path: string;
}

class EncryptedParquetError extends Error {
  readonly path: string;
}

class UnsupportedParquetError extends Error {
  readonly path: string;
}

class DamagedParquetError extends Error {
  readonly path: string;
  readonly rowGroup: number | null;
}

class ParquetValueError extends Error {
  readonly path: string;
  readonly column: string;
  readonly row: number;
}
```

## Documentation

**Decisions**

- [ADR 0001](./docs/adr/0001-hyparquet-reads-only-what-the-file-stores-and-the-codec-makes-each-value-exact.md): hyparquet reads only what the file stores, and the codec makes each value exact.
- [ADR 0002](./docs/adr/0002-a-file-that-hyparquet-would-misread-or-crash-on-is-refused-when-it-opens.md): a file that hyparquet would misread or crash on is refused when it opens.
- [ADR 0003](./docs/adr/0003-one-file-handle-serves-every-read-until-the-file-is-disposed.md): one file handle serves every read until the file is disposed.

**Copied code**

- [Code copied between packages](./docs/copied-code.md): the buffer that reads an open file.

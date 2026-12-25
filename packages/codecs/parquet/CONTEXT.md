# codec-parquet

A caller wants the columns and the rows of one Parquet file, with each value as the file stores it. This codec reads the footer when it opens the file, and then the rows of one row group at a time. The words of the file come from the [Parquet format](https://github.com/apache/parquet-format/blob/master/README.md). Where this package uses a word in its own way, the entry says so.

## Language

### The parts of a file

**Row group**:
The rows that the writer closed together, in one column chunk for each leaf. The format calls it a "logical horizontal partitioning of the data into rows" ([glossary of the format](https://github.com/apache/parquet-format/blob/master/README.md#glossary)). It is the unit of a read: `rows()` of a `ParquetRowGroup` gives every row of one row group.
_Avoid_: Batch, partition, chunk (a chunk is a column chunk), stripe (ORC's word)

**Column chunk**:
The data of one leaf in one row group, in one contiguous range of bytes ([glossary of the format](https://github.com/apache/parquet-format/blob/master/README.md#glossary)). A column with nested fields has one column chunk for each of its leaves.
_Avoid_: Column (a column goes through all the row groups), segment

**Page**:
A part of a column chunk, and the unit of compression and encoding ([glossary of the format](https://github.com/apache/parquet-format/blob/master/README.md#glossary)). The codec decodes pages only when it reads the rows of a row group, so a file with a damaged page can open (`src/open.test.ts`).
_Avoid_: Block

**Level**:
A small integer that a page stores beside the values of a leaf, to put them back into rows. A definition level says how many of the optional and repeated fields on the path to the leaf are present, and a repetition level says at which repeated field the value repeats ([nested encoding of the format](https://github.com/apache/parquet-format/blob/master/README.md#nested-encoding)). Levels have their own encoding, `RLE` or the older `BIT_PACKED`, and the error "can have its levels in BIT_PACKED" is about that encoding, which hyparquet does not decode (`src/encodings.ts`, `src/footer.test.ts`).
_Avoid_: Level for a layer of nesting in the schema (say the group or the leaf at that place), depth

**Footer**:
The end of the file, in three parts: the metadata of the file, the length of that metadata in 4 bytes, and the 4 magic bytes `PAR1` ([file format](https://github.com/apache/parquet-format/blob/master/README.md#file-format)). In this package the word always includes the length and the magic bytes (`src/footer.ts`). The metadata gives the schema, the place of each column chunk, and the keys and values of the writer.
_Avoid_: File metadata (it is only the first part of the footer), header, trailer

**Footer digest**:
The SHA-256 of all the bytes of the footer, in base64url, which `ParquetFile` gives as `footerDigest`. It does not cover the rows: two files with different rows of the same sizes can have the same footer digest. This is also possible with statistics, which give only the smallest and the largest value of a column (`src/parquet-file.ts`).
_Avoid_: File hash, content hash, checksum (each says that the rows are covered)

### The schema and its values

**Leaf**:
An element of the schema that has no fields below it. Only a leaf has a physical type and column chunks. A column is a field at the top of the schema: it is one leaf, or it holds one or more leaves, as a list, a map or a group does.
_Avoid_: Column (a column can hold many leaves), primitive

**Physical type**:
How the file stores each value of a leaf: `BOOLEAN`, `INT32`, `INT64`, `INT96`, `FLOAT`, `DOUBLE`, `BYTE_ARRAY` or `FIXED_LEN_BYTE_ARRAY` ([types of the format](https://github.com/apache/parquet-format/blob/master/README.md#types)). `PhysicalType` holds it, with the length for `FIXED_LEN_BYTE_ARRAY`.
_Avoid_: Primitive type, storage type, raw type

**Annotation**:
What the schema adds to a leaf or a group to say what its values mean, such as `DATE` on an `INT32` or `LIST` on a group ([logical types of the format](https://github.com/apache/parquet-format/blob/master/LogicalTypes.md)). A writer sets it as the logical type, as the older converted type, or as both, and the codec reads the three cases as one annotation, with the name that the format gives it (`src/annotation.ts`). A leaf that is always null has the annotation [`UNKNOWN`](https://github.com/apache/parquet-format/blob/master/LogicalTypes.md#unknown-always-null) and a type of the kind `null`, but the kind `unknown` is for an annotation that does not fit what the file stores, or that this package does not know.
_Avoid_: Logical type and converted type (each is one of the two forms of an annotation), `NULL` (hyparquet's name for `UNKNOWN`)

**Unscaled integer**:
The integer that the file stores for a decimal, which `ParquetDecimal` holds as the bigint `unscaled`, beside `scale`. The value of the decimal is the unscaled integer divided by 10 to the power of the scale ([`DECIMAL` of the format](https://github.com/apache/parquet-format/blob/master/LogicalTypes.md#decimal)). For example, 12.34 with the scale 2 has the unscaled integer 1234.
_Avoid_: Raw value, mantissa, significand (these are words for a floating-point number)

### A file that cannot be read

These three words say why the codec refuses a file, and each has its own error class (`src/errors.ts`).

**Unfinished**:
Said of a file that has no whole footer at its end, and that starts as a Parquet file or is a file of 0 to 3 bytes that can be the start of one (`src/footer.ts`, `src/open.test.ts`). A writer has not finished it, or it was cut short, and the bytes do not say which. The error is `UnfinishedParquetError`.
_Avoid_: Incomplete, partial, damaged (a damaged file has a footer at its end)

**Unsupported**:
Said of a file that uses a part of the format that this package cannot read, such as a compression or an encoding that it does not decode. The file itself can be correct. The error is `UnsupportedParquetError`, but an encrypted file has its own error, `EncryptedParquetError`.
_Avoid_: Invalid, damaged

**Damaged**:
Said of a file whose footer or pages break the format: the codec finds damage to the footer when it opens the file, and damage to a page when it reads the row group. The error is `DamagedParquetError`, and its `rowGroup` is the place of the damaged row group, or null for damage that is of no one row group. A page that needs more memory than the machine has can give the same error, because hyparquet's error does not tell the two apart.
_Avoid_: Corrupt, invalid, unsupported

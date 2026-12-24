# A file that hyparquet would misread or crash on is refused when it opens

Status: Accepted 2026-12-24 (backlog #10078).

Decision-makers: the Claude Code session 0278e0c6-49b0-4f3b-92e2-abaffeb32f13 of 2026-12-24, on the evidence of three code reviews and their probes.

The metadata in the footer of a Parquet file can already show that hyparquet would misread the file or crash on it. The codec reads the footer when it opens the file, and it reads the rows later, one row group at a time. hyparquet 1.35.3 decodes both, and it trusts the metadata: it does not check that a required field is there, or that an offset is inside the file. The reviews of the codec before its first commit, and the work on their findings, showed what follows from this:

- **The process ends, and the caller cannot catch it.** When a column chunk lacks both its offset and its size, hyparquet asks for its bytes at `NaN`, in a promise that nothing awaits ([`prefetchAsyncBuffer`](https://github.com/hyparam/hyparquet/blob/master/src/plan.js)). When that read fails, Node.js ends the process on the unhandled rejection. A column chunk that lacks only one of the two gives a `TypeError` that the caller can catch. A probe flipped each of the 3,568 bits in the 446 bytes of metadata of one DuckDB file, one at a time. A listener for unhandled rejections kept the process of the probe alive, and 21 of the flips gave such a rejection. The probe then read the first of these 21 files in a child process that caught every error, and the child process ended with exit code 1.
- **The memory runs out.** hyparquet builds one row for each row that the metadata counts ([`rowgroup.js`](https://github.com/hyparam/hyparquet/blob/master/src/rowgroup.js)). A file of 1 row with a damaged count of 2^28 ended the process with exit code 134.
- **Values are lost with no error.** The definition levels and the repetition levels of a leaf say which values are null and where a list starts. The format has a deprecated encoding for levels, [BIT_PACKED](https://github.com/apache/parquet-format/blob/master/Encodings.md#bit-packed-deprecated-bit_packed--4), which packs the bits in another order than RLE. hyparquet reads all levels as RLE ([`datapage.js`](https://github.com/hyparam/hyparquet/blob/master/src/datapage.js)). A probe made 3,000 random files with levels in BIT_PACKED: 46 read wrong with no error, 2,954 failed as damaged, and none read right.
- **A file that is not damaged fails late, as damaged.** hyparquet finds a compression codec or an encoding that it does not decode only when it reads a page. By then, the caller can have read other row groups.

## Decision

`openParquet` checks the metadata before it gives the file to the caller. It refuses the file when the metadata shows that hyparquet would misread it, crash on it, or not decode it. No row is read for this. The checks that this ADR decided are in [`parquet-file.ts`](../../src/parquet-file.ts) and [`encodings.ts`](../../src/encodings.ts).

The file is damaged, and the error is `DamagedParquetError`, when:

- a row group has no row count, or a count below 0;
- a row group does not have one column chunk for each leaf of the schema;
- the offset or the size of a column chunk is missing or below 0, or the column chunk does not end before the footer starts. A dictionary offset of 0 means no dictionary, because some writers give it;
- a column chunk has no value count, or counts fewer values than its row group has rows. A column chunk counts at least one value for each row, also for a null or an empty list.

The file is unsupported, and the error is `UnsupportedParquetError`, when:

- a column chunk has a compression codec that neither hyparquet nor the codec's own decompressors read;
- a column chunk lists an encoding that hyparquet does not decode;
- a column chunk lists BIT_PACKED and can have its levels in it. This is so when its leaf, or a group above the leaf, is repeated. It is also so when one of them is optional and the column chunk does not list RLE.

BIT_PACKED alone is no reason to refuse a file. Old writers also list it for the levels that a leaf does not have, and then no page holds it.

These two lists are not complete: they name only the checks that this ADR decided. The open refuses a file for other reasons too, such as metadata that does not decode, a leaf with no physical type that hyparquet knows, or a group with two fields of one name. The README's table of errors has all the errors.

## Considered Options

- **Let hyparquet fail when it reads the rows.** A `catch` around the read cannot see a rejection that nothing awaits, or a heap that ran out. The files that read wrong give no error at all.
- **Refuse each file that lists BIT_PACKED.** This refuses valid files: 178 of the 306 Parquet files that the probes read list it.
- **Allow BIT_PACKED always.** The codec did this before the third review. It is how the 46 files read wrong.
- **Let a row group open when a column chunk counts fewer values than the group has rows, and fail at the first row with no value.** An earlier test of the codec asked for this. A damaged count of 2^28 then still ends the process, so the file is refused when it opens.

## Consequences

- A caller learns of these faults before it reads a row, and the error names the file. One bad column chunk refuses the whole file, also when its other row groups are good.
- The list of encodings follows hyparquet 1.35.3. When a new version of hyparquet decodes one more, the codec refuses it until the list has it.
- **Known hole: BIT_PACKED beside RLE.** The column chunk of a leaf that has definition levels and no repetition levels can list both RLE and BIT_PACKED, and have its levels in BIT_PACKED. The footer is the same as when the levels are in RLE, so the codec opens the file, and values can be lost with no error. The third review knew no writer of such files.
- **Two kinds of damaged metadata can still end the process.** In one, the row count and the value counts are damaged together. In the other, the file has no columns, so no column chunk can contradict the row count. A probe of each ended with exit code 134 (#10184).
- A row group that is not damaged but does not fit in memory can also end the process (#10184).
- The checks see only the footer. A page whose header has an unknown encoding that the footer does not list fails when its row group is read, as damaged. A damaged page can also read as wrong values, because hyparquet does not compare the checksum of a page (#10146).

## Confirmation

The checks came in commit `39b101830` (#10078), with their tests except three cases of the table below, which came in `0d2f09fdc`. The red runs below were on the source before each fix, which was never committed.

- The probe of the first review, run again after the fix, gave an unhandled rejection for 0 of the same 3,568 bits of metadata.
- [`footer.test.ts`](../../src/footer.test.ts), "a footer with any one bit flipped is read, or is refused with an error of this package": the test writes another, smaller file with DuckDB. It flips each bit of the metadata and of the 4 length bytes after it, but not of the magic bytes. With DuckDB 2.0.1 that is 2,328 bits, measured on the file that the test writes: 287 bytes of metadata and the 4 length bytes. It reads every row that it can, and it fails on an unhandled rejection or on an error that is not of this package.
- `footer.test.ts`, the table "a file … is refused when it opens", has these cases for the checks above:
  - a row group with fewer column chunks than columns, with no row count, with a row count below 0, and with a row count of 2^28 + 3 for 3 values;
  - a column chunk with no offset, with no offset and no size, with no size, with a size below 0, with an end in the footer, and with a dictionary offset past the end of the file;
  - a column chunk with no value count, with an unknown encoding, and with each of the two forms of BIT_PACKED;
  - from `0d2f09fdc`: a column chunk with an offset below 0, with a data page past the start of the footer, and with a value count below 0.
- The cases for the row count of 2^28 + 3, the missing value count, the unknown encoding and the two forms of BIT_PACKED failed on the source before their fixes.
- `footer.test.ts`, "a dictionary at the offset 0 is no dictionary" and "a column chunk that lists the old encoding of levels for … gives its rows": the checks do not refuse these files.
- [`compression.test.ts`](../../src/compression.test.ts), "a file in LZO is refused when it opens": the check of the compression codec.
- All 3,000 random files with levels in BIT_PACKED are now refused when they open.
- Of the 306 files that the probes read, the BIT_PACKED rule refuses 0 of the 178 that list it. The codec reads 297 of the 306, the same number as before the row count rule and the BIT_PACKED rule.

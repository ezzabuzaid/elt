# Parquet files source

The source that gives the rows of Parquet files in a folder, which another program wrote, as streams. The words of all of elt are in the glossary of [elt](../../../elt/CONTEXT.md). The words for the folder, its manifest, its listing and the columns of many files are in the glossary of the [SDK](../../../sdks/parquet/files/CONTEXT.md). The words for the inside of one file are in the glossary of the [codec](../../../codecs/parquet/CONTEXT.md).

## Language

### The stream

**Stream** (of this source):
The rows of all the files of one table, under the name that the source gives the table. In `ParquetFilesSource`, the host gives each stream its name and its globs in `streams` (`src/parquet-files-source.ts`). Its fields are the file, the place, each merged column and each partition field (`src/stream-fields.ts`).
_Avoid_: Dataset (elt uses it for a derived dataset), table (that is the set of files, and not their rows), file set

**Table**:
A set of Parquet files whose rows are one stream, of the type `ParquetTable` (`src/parquet-table.ts`). Its `list()` gives the files as they are now, as a scan or as a [manifest](../../../sdks/parquet/files/CONTEXT.md#the-folder). It also gives the description of the stream, the key partitions, the partition fields and the column comments.
_Avoid_: Stream (that is the rows), target (elt uses it for the table that a copy loads), folder (one folder can have the files of many tables)

**Scan**:
A list of a table that has the files found in a folder, so a file that is not in it can be deleted, or away with its disk (`kind: 'scan'` in `src/parquet-table.ts`). Its `found` says what the scan saw of the root and of each attached folder. `GlobbedTable` gives a scan, so each table of `ParquetFilesSource` does too (`src/globbed-table.ts`).
_Avoid_: Listing (the glossary of the SDK avoids "scan" for it; here, a scan is one of the two kinds of list, and has a listing in it), manifest (the other kind: a listed file that is away fails the listing)

**File** (of a row):
The path of the file that has the row, relative to the root, with `/` between the names. It is the field `file` of the primary key, after the key partitions and before the place (`src/parquet-source.test.ts`). A renamed file is another file, so its rows are deleted and loaded again (`src/parquet-files-source.test.ts`).
_Avoid_: File name (the path has the folders too), source file

**Place** (of a row):
The number of the row in its file, from 0, counted through all the row groups. It is the field `row`, the last part of the primary key. It says where the row is, and not which record it is: a rewrite that puts a row before it gives it another place (`src/stream-fields.ts`).
_Avoid_: Row id, identity (the file has no key that the source knows), index (a row group has an index)

**Partition field**:
The field of a stream that holds the partition value of each file for one partition key. This glossary makes the term, to keep the field apart from the key. The table declares the field, and the key gives its name:

- In a `GlobbedTable` it is text or null, and in a `ListedTable` it is text and never null (`src/globbed-table.ts`, `src/listed-table.ts`).
- It has the name of the key. A key with the name `file` or `row` gets the next free name, such as `file_1` (`src/field-names.ts`, `src/parquet-files-source.test.ts`).
- A merged column with the name of a partition field, or with the name `file` or `row`, is the one that gets the next free name.

_Avoid_: Partition column (the files do not store it as a column), partition (elt uses it for a part of a checkpoint stream)

**Key partition**:
A partition key whose field is in the primary key, before the file and the place. `keyPartitions` of a table gives them in their order in the key (`src/parquet-source.test.ts`). A manifest that lists one path twice needs those that tell the two apart, and a `GlobbedTable` has none, because a glob finds each file once (`src/listed-table.ts`, `src/globbed-table.ts`).
_Avoid_: Partition key alone (one that is not in the primary key is no key partition), primary key (that has the file and the place too)

**Column comment**:
A text that a table gives for a column, from `columnComments()`, by the name of the column in the files. It comes after the type in the description of the field, with U+FFFD for each NUL and each lone surrogate (`src/stream-fields.ts`, `src/parquet-source.test.ts`). `GlobbedTable` and `ListedTable` give none, and a variant of them can.
_Avoid_: Description (that is the whole text of the field, with the type)

### What a pass compares

**Row fingerprint**:
A digest of what decides the records of one file: `fingerprint` of `FileRows` (`src/stream-fields.ts`). This glossary makes the term. An incremental copy reads the rows of a file again when one of these parts is another one (`src/parquet-files-source.test.ts`):

- the fingerprint that the SDK gives the file, which has its partition values too;
- the field name of each of its partition keys;
- the merged type of each of its columns, which another file can widen;
- the field name of each of its columns, which is another one when a new file has a column with the free name that this column got;
- the version of the reader in this package.

_Avoid_: Fingerprint alone (the SDK uses it for the content of one file), row hash (it does not cover the values)

**Folder state**:
What the STATE of an incremental copy saves about the folders that had the files of the pass (`src/folder-state.ts`):

- `root`: the folder identity of the root;
- `filesInRoot`: whether a file was in the root and in no attached folder;
- `attached`: the `path`, the `by` and the folder identity of each attached folder that had files.

An incremental pass saves it for a scan and for a manifest, but compares only a scan with the last one, also the first scan after a manifest under the same stream name (`src/parquet-source.test.ts`). It is `null` before the first STATE, and a full refresh saves none.

_Avoid_: Snapshot (elt uses it for the rows of the last scan), listing (the folder state names no file)

**Replaced folder**:
The root or an attached folder that had files by the last folder state, when an incremental pass over a scan takes these files for files that can be away with their disk. An example is the empty mount point of a disk that is not mounted. The pass then fails with `ParquetFolderUnavailableError` and deletes no row (`src/folder-state.ts`). It can also do so when no file is away. The README has [the cases](./README.md#know-which-rows-a-run-deletes), and [the case of new globs that leave out a mounted disk](./README.md#what-the-package-does-not-do).
_Avoid_: Empty folder (the same folder can lose its files), deleted folder, moved folder (a folder that moves keeps its folder identity)

### The values

**Unstorable value**:
A value of a file that no field of elt holds exactly, such as `NaN`, an infinity, `-0`, a time stamp outside the years 0000 to 9999, or a JSON value that is not an object. The source does not round it or make it null. The copy fails with `UnstorableParquetValueError`, which names the file, the row and the column (`src/values.test.ts`).
_Avoid_: Invalid value (the file can be correct), damaged value (damage is of the file), unsupported value (the codec uses unsupported for a file)

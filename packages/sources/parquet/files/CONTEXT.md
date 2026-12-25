# Parquet files source

The source that gives the rows of Parquet files in a folder, which another program wrote, as streams. The words of all of elt are in the glossary of [elt](../../../elt/CONTEXT.md). The words for the folder, its listing and the columns of many files are in the glossary of the [SDK](../../../sdks/parquet/files/CONTEXT.md). The words for the inside of one file are in the glossary of the [codec](../../../codecs/parquet/CONTEXT.md).

## Language

### The stream

**Stream** (of this source):
The rows of all the files that one list of globs selects below the root. The host gives each stream its name and its globs in `streams` (`src/parquet-files-source.ts`). Its fields are the file, the place, each merged column and each partition field (`src/stream-fields.ts`).
_Avoid_: Dataset (elt uses it for a derived dataset), table, file set

**File** (of a row):
The path of the file that has the row, relative to the root, with `/` between the names. It is the field `file`, the first part of the primary key. A renamed file is another file, so its rows are deleted and loaded again (`src/parquet-files-source.test.ts`).
_Avoid_: File name (the path has the folders too), source file

**Place** (of a row):
The number of the row in its file, from 0, counted through all the row groups. It is the field `row`, the second part of the primary key. It says where the row is, and not which record it is: a rewrite that puts a row before it gives it another place (`src/stream-fields.ts`).
_Avoid_: Row id, identity (the file has no key that the source knows), index (a row group has an index)

**Partition field**:
The field of a stream that holds the partition value of each file for one partition key. It has the name of the key, and it is text or null (`src/stream-fields.ts`, `src/parquet-files-source.test.ts`). This glossary makes the term, to keep the field apart from the key in the folder names. A partition key with the name of a merged column, or with the name `file` or `row`, is an error, `TakenParquetNameError`.
_Avoid_: Partition column (the files do not store it as a column), partition (elt uses it for a part of a checkpoint stream)

### What a pass compares

**Row fingerprint**:
A digest of what decides the records of one file: the fingerprint that the SDK gives the file, its partition keys, its columns with their merged types, and the version of the reader in this package. This glossary makes the term for `fingerprint` of `FileRows` (`src/stream-fields.ts`). An incremental copy reads the rows of a file again when its row fingerprint is another one. This also occurs for a file that did not change, when another file widens the type of one of its columns. A column that only other files have does not change it (`src/parquet-files-source.test.ts`).
_Avoid_: Fingerprint alone (the SDK uses it for the content of one file), row hash (it does not cover the values)

**Folder state**:
What an incremental copy saves in its checkpoint about the folders of its files: the folder identity of the root, whether the root had files outside the attached folders, and each attached folder that had files, with its folder identity. The next pass compares it with the new listing. A full refresh saves none (`src/folder-state.ts`).
_Avoid_: Snapshot (elt uses it for the rows of the last scan), listing (the folder state names no file)

**Replaced folder**:
A root or an attached folder that had files in the last pass, and that is now gone or is another folder with no files. An example is the empty mount point of a disk that is not mounted. Its files can be away with their disk, so the pass fails with `ParquetFolderUnavailableError` and deletes no row. An attached folder whose link was deleted is not a replaced folder: its rows are deleted (`src/folder-state.ts`, `src/parquet-files-source.test.ts`).
_Avoid_: Empty folder (the same folder can lose its files), deleted folder, moved folder (a folder that moves keeps its folder identity)

### The values

**Unstorable value**:
A value of a file that no field of elt holds exactly, such as `NaN`, an infinity, `-0`, a time stamp outside the years 0000 to 9999, or a JSON value that is not an object. The source does not round it or make it null. The copy fails with `UnstorableParquetValueError`, which names the file, the row and the column (`src/values.test.ts`).
_Avoid_: Invalid value (the file can be correct), damaged value (damage is of the file), unsupported value (the codec uses unsupported for a file)

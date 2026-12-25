# elt-parquet

The Parquet destination of elt: tables as files in a folder. The words of all of elt are in the glossary of [elt](../../elt/CONTEXT.md).

## Language

**Lake folder**:
The folder that one destination writes. It holds one folder for each table, and the state file.
_Avoid_: Bucket (an object store has buckets), data lake (many systems share one)

**Table folder**:
The folder of one target. Its Parquet files together are the table.
_Avoid_: Dataset (Hugging Face and Arrow use it for other things)

**Draft**:
A file that is being written, under a name that no Parquet glob matches.
_Avoid_: Temporary file

**Pending file**:
A finished draft whose checkpoint is saved and whose rename may not have happened yet. The next load of the table finishes it.
_Avoid_: Staged file (a stage is elt's word for the open load of a target)

**State file**:
The SQLite file `_elt/state.sqlite` with the checkpoints, the file log, the owner of each table, the number of its last file, the type of each of its columns, and the sync history. A clear keeps the number, so no number is used twice. The type of a column stays when a later file does not have the column, until an overwrite or a clear of the table, or until the first append with rows after a person removed the files of the table ([source](./src/lake-state.ts), [test](./src/append.test.ts)).
_Avoid_: Catalog (a table format keeps its list of live files there, and readers must ask it)

**File log**:
The part of the state file that lists the pending files and the files to remove. A commit writes its changes of files there before they happen, so the next load of the table can finish them after a crash ([source](./src/file-log.ts), [ADR 0002](./docs/adr/0002-a-commit-saves-its-checkpoint-and-the-name-of-its-file-before-the-file-appears.md)).
_Avoid_: Journal (SQLite keeps one for the state file), manifest (a table format lists its live files there)

**Type** (of a column):
What the state file records of a column of a table, as two texts: its storage and its spelling. Whether the column may be null is not part of it. An append to a table that holds rows compares only the storage: it is refused when a column of the stream has another storage than the state file records, and a column that differs only in its spelling is taken ([source](./src/lake-state.ts), [columns](./src/column-types.ts), [test](./src/append.test.ts), #10098).
_Avoid_: Shape (elt's word for what a value of a field is; two scalar shapes can have one storage), schema

**Storage** (of a column):
The part of the type that an append compares. For a scalar, it is the element of the Parquet file without its name and without whether it may be null, so `integer` and `int64` have one storage, and so do `text` and a `decimal` with no precision ([source](./src/values/decimal-text-value.ts)). For a list, a struct or an open object, it is the spelling of the column.
_Avoid_: Physical type (the storage of a scalar also has its annotation, such as DECIMAL)

**Spelling** (of a column):
The part of the type that a refusal prints: `column parts is integer[] in the table, and is text[] in the stream`. It is the spelling of the shape, as the glossary of [elt](../../elt/CONTEXT.md) defines it. When the file gives a field inside a list or a struct another name, the spelling adds that name, such as `struct(Name text, name integer)[] ("name" as name_1)`, because DuckDB joins the objects of two files by the names in the files.
_Avoid_: Type name, recorded shape (the word of the SQL destinations, for lists and objects only)

**Table format**:
A record of which Parquet files make up a table now, which readers must follow, such as Iceberg, Delta Lake or DuckLake. This package is not one.
_Avoid_: File format (Parquet is the format of one file)

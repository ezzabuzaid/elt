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
The SQLite file `_elt/state.sqlite` with the checkpoints, the pending files, the files to remove, the owner of each table and the sync history.
_Avoid_: Catalog (a table format keeps its list of live files there, and readers must ask it)

**Table format**:
A record of which Parquet files make up a table now, which readers must follow, such as Iceberg, Delta Lake or DuckLake. This package is not one.

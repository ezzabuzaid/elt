# An overwritten table is one file that a rename replaces

Status: Proposed 2026-12-22 (backlog #9651).

Decision-makers: the elt session of #9651, from a measurement. Ezz chose the local folder.

A replace of several files is not atomic. dlt deletes the old files first, so a reader can find no table. Airbyte deletes them last, so a reader can find old and new rows together.

## Decision

An `overwrite` writes one draft, syncs it to the disk, and renames it over `<table>/data.parquet`. The rows are in row groups inside that one file, so the memory of a load does not grow with the table. An extraction with no rows writes a file with the columns and no rows. An overwrite of a table that an append wrote also removes the numbered files, and that one replace is not atomic.

## Considered Options

- **Several files of a fixed size, as Airbyte and Sling write.** Each order of the deletes gave failed reads.
- **A folder for each version, behind a symlink.** The reader lists the files through the link and opens them after it moved.

## Consequences

- One large table is one large file. A reader still skips row groups by their min and max.
- An object store has no rename, but its upload replaces one object in one step, so the decision holds there too.

## Confirmation

One process replaced a table of 4,000 rows for 6 seconds while a DuckDB 2.0.1 reader counted its rows (Linux, local disk, 2026-12-22):

| Method                      | Reads | Right | Wrong rows | Failed |
| --------------------------- | ----- | ----- | ---------- | ------ |
| Delete, then add 4 files    | 4,249 | 4,073 | 5          | 171    |
| Add 4 files, then delete    | 4,252 | 4,066 | 0          | 186    |
| Symlink to a version folder | 4,213 | 4,062 | 0          | 151    |
| One file, one rename        | 5,966 | 5,966 | 0          | 0      |

`hyparquet-writer` 0.18.12 wrote 300,000 rows and 1,500,000 rows at the same peak memory, about 250 MB.

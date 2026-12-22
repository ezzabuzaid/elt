# Each file keeps the columns it was written with

Status: Accepted 2026-12-22 (backlog #9651).

Decision-makers: the elt session of #9651, from the leading tools and a probe.

An appended table has files from many runs, and the stream can change between them. A finished file cannot get a new column.

## Decision

- An added or removed column changes only the files written after it. Readers join the files by column name, and a missing column reads as null.
- A column of an appended table that changes its type fails the copy with elt's `StoredRowsRefusedError`, before a file is written. The person clears the copy or changes the stream.
- An `overwrite` keeps no old file, so any change is allowed.

## Considered Options

- **Write the new type beside the old one.** With `union_by_name`, DuckDB reads a column that is a number in one file and text in another as text, so a reader's sum breaks with no error at the load.
- **Rewrite the old files.** The cost grows with the table, and the replace is not atomic (ADR 0001).

## Confirmation

DuckDB 2.0.1, 2026-12-22: without `union_by_name`, a column added by a later file was dropped with no error, and a wider integer failed the read. With it, both read correctly, and an integer column with one text file became `VARCHAR`.

# The destination appends and overwrites, and refuses to deduplicate

Status: Accepted 2026-12-22 (backlog #9651).

Decision-makers: Ezz, who chose to follow the leading tools; the elt session of #9651 for the refusal.

A Parquet file is written once. To change one row, a writer makes the whole file again.

## Decision

`supportedDestinationSyncModes` is `overwrite` and `append`. A copy that asks for a dedup mode is refused when the pipeline runs, before its source is read. An `incremental` copy of a stream that emits deletions cannot use `append`: elt's core already refuses it. A `full_refresh` of such a stream can, since it gives every row again; a deletion that a source sends in it fails the copy.

## Considered Options

- **Append with a warning, as dlt does for `merge`.** The table then holds two rows for one key, and only a log says so.
- **Rewrite the table at each commit.** The cost of a commit grows with the table.
- **A table format.** It can update by key, but its files are wrong to read without its catalog: a direct read of DuckLake's files gave 1,002 rows for a table of 1,000. It is a package of its own when a host needs it.

## Confirmation

Airbyte's S3 destination supports neither deduped mode ([s3.md](https://github.com/airbytehq/airbyte/blob/36be773d005497ffed634180486791a4be5c9fa2/docs/integrations/destinations/s3.md#L298-L302)).

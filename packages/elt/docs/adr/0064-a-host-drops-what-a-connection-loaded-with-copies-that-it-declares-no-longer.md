# A host drops what a connection loaded with copies that it declares no longer

Status: withdrawn 2026-12-27 (accepted the same day). No host called `Pipeline.retired` or `Pipeline.drop`, reviews confirmed faults in them, and stored data can be wiped and loaded again at any time, which removes each leftover table. So both calls went, with the `_elt_copies` table. Backlog #11491 holds the faults, and the design to start from when a host has a table that a rebuild of the warehouse may not remove. The text below is the decision as it was.

Decision-makers: the implementer, by the leading tools below, on the request of the main session. Ezz has not reviewed it.

`pipeline.clear()` reaches the copies that the pipeline declares. When a source drops a stream, or a host removes a copy, the table, the history, the stored files and the checkpoint of that copy stay in the warehouse, and no call reaches them. A person who deleted what a connector loaded could still read the rows of a stream that only an older version of the connector had.

## Decision

A **retired copy** is a copy that a connection loaded and that no copy of the pipeline declares. Two calls of `Pipeline` serve it:

```ts
const retired = await pipeline.retired('notes', destination);
// { record: { connection, stream, relation, … }, rows } for each one
await pipeline.drop(retired, { files: [destination.files()] });
```

- **`retired` names what goes, and `drop` takes that list.** `retired` changes nothing, so a host can count the rows and ask a person first. A drop never removes a copy that its caller did not name.
- **The connection is a name, not a `Connection`.** A host whose source is gone has no `Source` to build one from. With no connection of that name in the pipeline, each copy that the name loaded is retired.
- **The destination records each copy.** The first commit of each load writes a row in `_elt_copies`, in the transaction that records the owner of the target: the target, the connection, the stream, the writer, the reader relation, and each field with stored files and the identity of its storage. The row stays after a clear, so an emptied table can be dropped too.
- **A copy is declared by its location and its writer.** A copy of any connection of the pipeline counts, so a connection with a new name does not lose what it loaded under the old one.
- **The target is dropped, not emptied.** No later load fills it. One transaction resets the checkpoint, which fences a live run, and drops the table, its history, its open reload and its reader view with its grants. Each position before it expires with the reason `clear`, as in [ADR 0023](./0023-a-clear-forgets-the-rows-it-removes.md).
- **A target that an object of the host reads is emptied in place of dropped**, such as a table below a view that a person made. The rows go in each case, and the view keeps working. The empty table and its reader view then stay, and `retired` does not list them again.
- **A target that another copy took over is left as it is.** The drop reads the row of `_elt_copies` in its transaction and does nothing when the row names another connection or writer.
- **Stored files go after the rows.** `files` holds the storages, because a storage can be outside the database. When one that a copy used is missing, the drop is refused before anything goes. A host whose files stay in place, such as `OriginalFiles`, gives that storage too, and it removes nothing.
- **Derived datasets follow** as in [ADR 0063](./0063-a-clear-removes-what-the-derived-datasets-made-of-the-rows-it-removes.md). A dataset whose declaration still reads a dropped table loses all its rows, as nothing tells what they were made of.
- **The row of `_elt_copies` goes last.** After a stop or a failure `retired` still gives the copy, with 0 rows when its table is gone, and the same drop removes the rest. The same drop again is safe.
- **The sync history keeps its attempts**, which hold names and counts and no rows. The checkpoint store keeps the epoch of a reset checkpoint, with its name and no position, as it does after a clear.

SQLite, Postgres and SQL Server have it. A Parquet lake rejects `retired` with a `TypeError`: its state does not record the connection of a table, and a person can delete the folder of a table.

## Precedents

- **dlt**: [`dlt pipeline drop`](https://github.com/dlt-hub/dlt/blob/devel/docs/website/docs/reference/command-line-interface.md) drops the tables of the named resources and resets their state. Its `DropCommand` computes what it will drop, in `info`, before it runs. It works from the stored schema of the pipeline, not from the source.
- **Airbyte**: a stream that its source removed [is also removed from the connection](https://docs.airbyte.com/platform/using-airbyte/schema-change-management). Its [Clear](https://docs.airbyte.com/platform/operator-guides/clear) says "The tables are not removed, they will only be emptied", and works on the streams of the connection. These pages name no call for this case.
- **Fivetran**: its pages on tables that a connection stopped to sync could not be read for this decision, so it decides nothing here.

So the shape is that of dlt.

## Considered Options

- **A clear that also removes retired copies.** A clear is followed by a load, and it empties. This one is final, and it drops. A host that clears one copy to load it again would lose others that it did not name.
- **To infer the connection of a target** from `_elt_writers` and the coverage of the attempts. The writer names a copy or a source, not a connection, and the coverage also holds attempts that another writer refused. A guess must not decide what is deleted.
- **A column `connection` in `_elt_writers`.** A clear deletes that row, and a `NOT NULL` column makes the `apply` of the declaration with rows `'keep'` fail on each warehouse with rows. A new table is made empty beside them.

## Consequences

- A host applies the warehouse declaration again, because `_elt_copies` is new.
- A target is known from the first load after that. A copy that was retired before it is not listed.
- A SQL Server load of a table that a clear released now records its owner again, as SQLite and Postgres did. Before, a second writer could load the table.
- A file field that a copy no longer declares keeps its files, since the record holds the fields of the last load.

# A stream whose fields change keeps its rows and its checkpoint

Amended on 2026-12-22 (#9598) for elt-sqlserver: the evolve drops only the `CHECK` that the destination gives an array column, so a `CHECK` of the host on a changed or dropped column stays, as elt-postgresql keeps it. SQL Server alters or drops no column that a `CHECK` reads, so such an evolve fails the copy with error 5074, which names the `CHECK`, refuses no stored row and reloads no stream. Before, the evolve dropped every `CHECK` on the column, and the host lost its own with no error.

Amended on 2026-12-22 (#9543, step 3) for elt-postgresql and elt-sqlserver, which decide as elt-sqlite does: all three destinations turn a refused evolve into a reload through `afterRefusal()` of [ADR 0052](./0052-a-stream-whose-every-sync-lists-every-row-declares-it-so-a-destination-can-load-it-again-from-its-upstream.md). elt-postgresql evolves in a savepoint, and elt-sqlserver in a commit of its own that rolls back. In elt-postgresql rows that repeat a new key or break a host's `CHECK` once their column converts, and in both a null under a new `NOT NULL`, fail the copy of every stream, since a reload would meet them again. In all three destinations only such a refusal of the stored rows is a `StoredRowsRefusedError`; every other error of the evolve fails the copy with its own class. In elt-sqlserver a changed key refuses at its stored key hashes before any `ALTER`, so a stream that declares `listsEveryRow` reloads.

Amended on 2026-12-22 (#9543, step 2) for elt-sqlite. The evolve runs in a savepoint. When the new definition refuses a stored value of a stream that declares `listsEveryRow`, in a load whose table keeps no row of a past sync (every mode but `append`), the savepoint undoes the evolve and the load opens a reload into a hidden table: the checkpoint resets, the source sends every row, and the hidden table replaces the table once a read ends with no failure. A stored table whose rows fit evolves in place and keeps its checkpoint, so only a change that would fail the copy reloads it. For every other stream, and for an `append` copy, the advice of the failure holds: a clear empties the table, so the next load evolves an empty table and loads every row again. A reset keeps the rows, so the evolve still refuses them.

Amended on 2026-12-22 (#9543) by [ADR 0052](./0052-a-stream-whose-every-sync-lists-every-row-declares-it-so-a-destination-can-load-it-again-from-its-upstream.md): a stream declares `listsEveryRow` when every sync lists every row its upstream holds, or every row of each partition it reads. The upstream then holds every row the copy keeps, so the stream can be loaded again from it with no loss. Steps 2 and 3 of #9543 change the evolve below for such a stream, in elt-sqlite first and then in elt-postgresql and elt-sqlserver: a stored table that no longer fits its new shape reloads into a hidden table and swaps, as an overwrite does, in place of failing the copy. Every other stream keeps the failure, since some of its rows exist only in the copy.

Before, a change to the fields of a stream started its copy again. elt discarded the checkpoint and reloaded the copy into a hidden table. Thus rows that the upstream did not hold now were lost. Examples are a notification that usernoted dropped, and Activity and Safari records past their retention (#2437). Airbyte never reads a source again on a schema change.

Thus a changed field (added, removed, a new type, nullable or required) keeps the checkpoint and the rows. Before the copy reads, the destination evolves the stored table in place. SQLite copies the rows into a table of the new definition in one transaction. Postgres runs `ALTER TABLE`: add a nullable column, drop a column, `TYPE ... USING` a cast, `DROP NOT NULL`. A stored value that the new shape refuses fails the copy. The error names the column, and the table and the checkpoint stay as they were.

An overwrite replaces each row in all cases, so its target that does not fit reloads into a hidden table, as the truncate syncs of Airbyte do.

A changed declaration (name, `primaryKey`, `partitionKey`, `supportedSyncModes`, `supportsFileTransfer`, `sourceDefinedCursor`, `emitsDeletes`, `expiresBy`) stops the copy with `StreamChangeError`. The host then resets the checkpoint, which keeps the rows, or clears the copy.

## Considered Options

- **Start the copy again on each change of the shape.** Rows that the upstream does not hold now are lost.
- **Evolve the stored table in place and keep the checkpoint; stop the copy on a changed declaration.** This option was selected.

## Consequences

- A stored table is `NOT NULL` only on `loaded_at` and on the explicit primary key columns. The destination still checks the required fields of each record that it writes.
- A new field gets values only from the source. A snapshot diff emits again each changed record. The rowversion and Change Tracking states of SQL Server record the fields that they read, and a new field makes them read again.
- 2026-11-13: Postgres checks that each cast is exact before `TYPE ... USING`, as the STRICT tables of SQLite do: a stored value that the cast would change, such as `1.5` to `bigint`, fails the copy and names the column (#4295).
- Live, a Notification Center import kept a Calendar alert that usernoted had expired, through a field that was added to notifications.

Sources: elt c77d75db; backlog #2437, #2464, #2465, #2469.

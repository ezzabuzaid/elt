# A load takes no schema lock

Superseded in part on 2026-12-27 for a load and a clear of one table. A full refresh has no checkpoint, so the checkpoint store does not keep a clear apart from it: a clear next to the open first commit of a full refresh left the rows of that commit. The first commit of a load, the commit that completes a reload and a clear now each hold the row of their table in `_elt_writers` to the end of their transaction (`holdOwner` in `postgres-writer.ts`). It is a row lock of one table, so loads of different tables still run side by side.

Superseded in part on 2026-12-18 (zukhruf #9064) for the checkpoint store: it makes its two tables. Each load's `CheckpointStore` over a `PostgresDatabase` of the load's connection provisions `zukhruf_checkpoints` and `zukhruf_checkpoint_states` at its first operation, and that provision takes the lock of `@zukhruf/schema-drift` ([checkpoint ADR 0021](https://github.com/JanuaryLabs/zukhruf/blob/main/packages/checkpoint/docs/adr/0021-the-store-provisions-its-two-tables-at-its-first-operation-and-keeps-their-rows.md)). The rest of the 2026-12-02 paragraph holds.

Superseded in part on 2026-12-02 (#2625) for the DDL locks of the fixed objects. The checkpoint store and `install()` make no tables, so they take no lock of the schema; the host's `warehouse.apply` takes a lock that its transaction owns (schema-drift ADR 0014). `publishPostgresViews` keeps the lock of `marts` ([ADR 0014](./0014-the-host-applies-the-warehouse-declaration-that-the-destination-exports.md)).

Superseded in part on 2026-11-20 (#4886) by [ADR 0010](./0010-readers-look-in-marts-and-elt-keeps-its-tables-in-warehouse.md): the tables of the writers are made in a transaction of their own, under the lock of `_warehouse`, before the commits of a load, so the first commit of a table takes no schema lock.

Superseded in part on 2026-11-22 (#5170): `blob().from(file)` and its staged file chunks are gone. A file storage in the database, the next step of #5170, keeps the bytes of files in Postgres.

`PostgresLoad.open` held a session advisory lock on the schema for the full load, and `PostgresWriter.clear` held it across its commit. The lock protected no case that a host can make:

- Two runs of one copy: `PostgresCheckpointStore` holds the key of each copy for the run and for a clear, and the replication takes it before `destination.load()`.
- Pending file chunks are staged in `pg_temp` and get to the store with their rows, so no other load can remove them.
- Each host loads its own schema: the Google app its raw schema, and each SQL Server connector `sql_server_<name>`.

Thus a load takes no schema lock, and loads into one schema run side by side.

The DDL locks stay. They are transaction locks on the schema around the table that `PostgresCheckpointStore` makes, `publishPostgresViews` and `PostgresSyncHistory.install`, which each app runs at start against the shared warehouse. A probe on `postgres:18` showed that when four sessions run `CREATE SCHEMA IF NOT EXISTS` together, 3 of 4 fail with `23505` on `pg_namespace_nspname_index`, in 40 of 40 trials.

## Considered Options

- **A schema lock for each load.** Loads into one schema wait for each other with no case to protect.
- **No schema lock on a load; a lock only around DDL.** This option was selected.

## Consequences

- A second load or clear of a schema does not wait for one that runs. A checkpoint store keeps runs of one copy apart, as each host does.
- The first commit of a table is DDL too: it can make the schema and `<schema>._elt_writers`. Datahub loaded several connections into one schema, and four of five first commits failed with `23505` (backlog #3250). Thus the first commit takes the lock of the schema, and makes the schema in a transaction of its own before the commit, which begins only when it holds the lock. A transaction that waits for an advisory lock inside it does not refresh its catalog cache, so its `CREATE SCHEMA IF NOT EXISTS` does not see the schema that the holder made.

Sources: elt ed76393a, d973cd3; #3250.

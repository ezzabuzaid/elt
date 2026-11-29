# Checkpoints are kept beside the data

Superseded on 2026-11-28 (#6281) by [ADR 0013](./0013-the-checkpoints-are-kept-on-the-connection-of-the-load.md): the destination keeps the checkpoints in `_warehouse.zukhruf_checkpoints` and `_warehouse.zukhruf_checkpoint_states` of `@zukhruf/checkpoint`, on the load's connection, and `PostgresCheckpointStore` of elt-postgresql is gone.

Superseded in part on 2026-11-20 (#4886) by [ADR 0010](./0010-readers-look-in-marts-and-elt-keeps-its-tables-in-warehouse.md): `PostgresCheckpointStore({ url })` takes no schema, and the checkpoints of every connection are in `_warehouse._elt_checkpoints`, beside the raw tables.

`PostgresCheckpointStore({ url, schema })` saves the binding and the state of each copy in `<schema>._elt_checkpoints`, beside the data. Dropping the schema resets both. Each save is in its own transaction, after the load commits, so delivery is at least once, as with SQLite. A two-key advisory lock for each copy `id` lets copies run in parallel, and a second run of one copy fails fast. The store makes its table in a committed transaction first, so a writer never waits for a checkpoint transaction that is idle. `JSON` columns keep state that `JSONB` would refuse.

## Considered Options

- **A checkpoint store apart from the data, for example a SQLite file.** A drop of the schema then does not reset the checkpoints.
- **A table of checkpoints in the schema of the data.** This option was selected.

## Consequences

- `DROP SCHEMA … CASCADE` resets the data and the checkpoints together.
- The checkpoint store and the destination share the checks of the connection, the URL and the schema.

Sources: elt c9f576c1.

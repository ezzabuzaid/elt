# The host applies the warehouse declaration that the destination exports

Superseded in part on 2026-12-18 (zukhruf #9064) for the checkpoint tables: `warehouse` no longer holds the statements of `PostgresCheckpointStore.declaration(…)`, which `@zukhruf/checkpoint` 0.8.649 removed. The one `CheckpointStore` over a `@zukhruf/database` database makes its two tables at its first operation ([checkpoint ADR 0021](https://github.com/JanuaryLabs/zukhruf/blob/main/packages/checkpoint/docs/adr/0021-the-store-provisions-its-two-tables-at-its-first-operation-and-keeps-their-rows.md)). The rest of this decision holds.

Superseded in part on 2026-12-03 (#7070) for how `postgresSession` runs a transaction. It runs the work in `sql.begin`: since `@zukhruf/schema-drift` 0.8.324 (zukhruf 02ebef68, #7010), `apply` asks the catalog whether its ledger exists (`to_regclass`) instead of reading the ledger in a savepoint, and the session contract says a work never goes on after a failed query, so the error that `sql.begin` rethrows at its end is the work's own. On it, `src/warehouse.test.ts` applies to a database with no ledger and passes (elt-postgresql 245 of 246; the red one is #7064). The bullet on `postgresSession` under Consequences and the line on `sql.begin` under Confirmation describe the version before.

Status: Accepted 2026-12-02 (backlog #2625).

Decision-makers: Ezz, on who applies the tables (2026-12-01, "Package declares, host applies", over "the package declares and applies" and "the host declares"); the zukhruf session ab798a6e, from the evidence, on the rest.

Before this decision, the destination made its fixed objects at run time with `CREATE … IF NOT EXISTS`: the numbering at the first load (`installNumbering`), the tables of the writers at the first commit, `_warehouse._elt_files` at the first call of the file storage, the tables of the sync history, `_warehouse.derived_status` and the `marts` views in `PostgresSyncHistory.install()`, and the checkpoint tables in `PostgresCheckpointStore.open`. `IF NOT EXISTS` skips a table that has an old shape. Thus, after a change of elt that adds or changes a column, a pass into a warehouse made by an older version failed with `42703` (a column that is not there) or `23502` (a null in a `NOT NULL` column). #2625 reproduced it on 2026-12-01. The Postgres store of `@zukhruf/checkpoint` had the same gap (its ADR 0011).

## Decision

elt-postgresql declares each object of a warehouse whose shape no stream decides, and exports the declaration as `warehouse`, a `PostgresDeclaration` of `@zukhruf/schema-drift/postgres`. The host applies it before the first pass and again after each upgrade: `warehouse.apply(postgresSession(sql), { rows })`. The destination runs no DDL on these objects. A load, `install()`, a clear, the file storage and a view's refresh only call `warehouse.check(...)`, which throws `SchemaDriftError` that names each missing or stale object. The failure type of `SchemaDriftError` is `config`: a person, or the deploy step of the host, must apply the declaration, so a retry does not help.

- **The declaration is composed.** `warehouse` holds the statements of the destination and `PostgresCheckpointStore.declaration('_warehouse').statements` of `@zukhruf/checkpoint/postgres`, with the ledger of schema-drift in `_warehouse`. One apply makes the checkpoint tables too, and one ledger records them (checkpoint ADR 0014).
- **The objects:** the schemas `_warehouse` and `marts`; the tables of the sync history, its function `_elt_unversioned()` and `_warehouse.derived_status`; the numbering (`_elt_epoch`, `_elt_loads`, `_elt_commits`, the sequence `_elt_commit_numbers` and their indexes); `_elt_writers`, `_elt_reloads` and `_elt_files`; the two checkpoint tables; and the `marts` views of the sync history and the catalog.
- **One file holds the statements and builds the declaration** (zukhruf #6876, the convention of `island/no-runtime-ddl`): `src/postgres-warehouse.ts` holds the statement of each fixed object. The modules that read and write the objects (`postgres-numbering.ts`, `postgres-sync-history-schema.ts`, `postgres-derived-status.ts`) export only their names, which the declaration imports (#6877).
- **The comments are declared.** The description of each `marts` view of the declaration, and of each of its columns, is a `COMMENT ON` statement of the declaration (schema-drift ADR 0017). A changed description is drift, which `apply` repairs. Before, each install wrote the comments.
- **A grant is a call of the host.** The reader roles are the host's. After each apply, the host calls `grantReading(postgresSession(sql), role)`, which grants the role `USAGE` on `_warehouse` and `SELECT` on the numbering, and nothing else. The `readers` option of `PostgresSyncHistory` is removed.
- **The first load writes the seed row.** A declaration holds statements that make objects, and no rows. The first load writes the row of `_warehouse._elt_epoch` with `INSERT … ON CONFLICT ("id") DO NOTHING`, in `openLoad` and in `commitOnce`. Thus a warehouse that `rows: 'replace'` makes again starts a new epoch, and the positions of the old epoch expire. Delta Lake writes the id of a table in the `metaData` of its first commit in the same way.
- **The objects of each stream stay the output of a load.** The raw tables, their histories, the reader views, the indexes, the computed datasets and the views that a host declares depend on the streams, which a declaration of the package cannot know. A load makes them, and `postgres-fit.ts` checks them, as dlt and Airbyte make the tables of each stream at load.

## Considered Options

- **The destination makes its objects at run time with `IF NOT EXISTS`.** This was the old design. It skips a stale table, so a pass fails after an upgrade (#2625).
- **The destination applies its declaration at the first load.** Ezz chose against it: the database, its roles, the deploy step and the migration tool are the host's, and a role that only loads would need the right to change the fixed objects.
- **The host declares the objects.** The shape is the knowledge of the destination: its queries read each column.
- **The sync history grants the reader roles at each install (ADR 0007).** The install now only checks, and a role is the host's, as the database is.
- **The declaration writes the seed row.** A declaration of schema-drift holds DDL only; `rows` is an option of `apply` that tells what happens to the rows of a stale table.

## Consequences

- Each host applies `warehouse` before its first pass: apps/google `src/main.ts`, apps/proactive `src/main.ts` (with its own declaration `cursors` for the checkpoints of its automations), and the vectorizer. The tests clone a template database where `warehouse` is applied (`src/testing/warehouse-databases.ts`).
- A warehouse that an older version made has no ledger rows, so each declared object is stale. `apply` with `rows: 'keep'` makes each one again and keeps its rows (schema-drift ADRs 0009 and 0012).
- A role that only loads needs no right to make `_warehouse`, `marts` or their fixed objects. It needs the right to make the tables of its streams in `_warehouse`.
- `postgresSession(sql)`, the session port that a host applies with, runs a transaction with `BEGIN` and `COMMIT` on a connection that it reserves of `sql`, not in `sql.begin`. postgres.js rethrows at the end of `sql.begin` the error of each query of the transaction, a caught one too (`uncaughtError` of `postgres/src/index.js`, 3.4.9). `apply` reads the ledger in a savepoint and rolls back to it when the ledger is not there, so in `sql.begin` each apply to a database with no ledger failed with `42P01`.
- A change by hand to a declared object after an apply is not seen, because the ledger compares a checksum of each statement (schema-drift ADR 0009).
- elt-sqlite and elt-sqlserver follow the same ruling for their checkpoint tables, which each exports as `checkpointTables` (elt-sqlite ADR 0011, elt-sqlserver ADR 0018). Since #6877 each exports `warehouse` in place of `checkpointTables`, which holds all their fixed objects (elt-sqlite ADR 0012, elt-sqlserver ADR 0020).
- This decision supersedes ADR 0005 and ADR 0007, and ADR 0003 in part, for the DDL locks.

## Confirmation

- `src/warehouse.test.ts`: a pass into a database where the host applied no warehouse declaration fails with `SchemaDriftError`, makes neither `_warehouse` nor `marts`, and passes once the host applies the declaration. With `postgresSession` over `sql.begin`, its apply failed with `42P01` on `_warehouse.zukhruf_schema_drift`; over a reserved connection it passes.
- `src/pass-status.test.ts`: a load into a database where the host applied no warehouse declaration records the pass with the failure type `config`. A mutant of `postgres-failure-type.ts` that does not know `SchemaDriftError` fails it.
- `repro-2625-s4.ts` (#2625) on `postgres:18-alpine`: on a warehouse of the old shape, `install()` throws `SchemaDriftError` that names the stale and missing objects; `apply` with `rows: 'keep'` makes the warehouse fit, keeps its rows, and `install()` and a load then succeed.
- The leaders split the work in the same way: Spring Batch (`spring.batch.jdbc.initialize-schema=never` in production), Django (`migrate` is a step of the deploy), pg-boss (`migrate: false`) and Temporal (the server checks the schema version at start, and `temporal-sql-tool` applies it).

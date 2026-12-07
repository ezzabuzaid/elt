# The host applies the warehouse declaration that the destination exports

Status: Accepted 2026-12-02 (backlog #6877).

Status on 2026-12-07 (#7518): the last decision bullet and the consequence "The declarations of each stream use `SqliteDeclaration`" no longer hold. Only the fixed objects are declarations: `warehouse`, `catalog`, `numberingTables` and `syncHistory`. The destination makes the raw tables, the tables of a computed dataset and the views of `publishSQLiteViews` from DDL text, as elt-postgresql and elt-sqlserver make theirs. It compares that text with the text that SQLite keeps in `sqlite_schema`. A stream table that evolves is rebuilt with its rows ([the ledger of the copied rebuild](../copied-table-rebuild-from-schema-drift.md)). Thus the ledger `zukhruf_schema_drift` names only the objects of the declarations that the host applies.

Decision-makers: Ezz, on who applies the tables (2026-12-01, "Package declares, host applies", the ruling of [elt-postgresql ADR 0014](../../../postgresql/docs/adr/0014-the-host-applies-the-warehouse-declaration-that-the-destination-exports.md)); the zukhruf session ab798a6e, from the evidence, on the rest.

Before this decision, the destination made its fixed objects at run time. A load applied the numbering (`_elt_epoch`, `_elt_loads`, `_elt_commits`) and `_elt_writers`, and the first reload of some partitions ran `CREATE TABLE IF NOT EXISTS "_elt_reloads"`. The file storage applied `_elt_files`, a history applied `_elt_histories`, a description applied `_elt_descriptions`, a derived status applied `_elt_derived_status`, and `SQLiteSyncHistory.install()` applied the tables of the sync history, published its views, and made the catalog view. Each `apply` was one of `@zukhruf/sqlite-drift` with `rows: 'replace'`, so a table of another shape lost its rows at the next load or install, and `IF NOT EXISTS` skipped a stale `_elt_reloads`. Since bb846066 only the checkpoint tables were the host's, as `checkpointTables` (ADR 0011).

## Decision

elt-sqlite declares each object of a destination's file whose shape no stream decides, and exports the declaration as `warehouse`, a `SqliteDeclaration` of `@zukhruf/schema-drift/sqlite`, with the same name and the same role as elt-postgresql's. The host applies it to the file before the first load and again after each upgrade: `warehouse.apply(openDestination(path), { rows: 'keep' })`. The destination runs no DDL on these objects. A load, a clear, the file storage, the install of the sync history and `SQLiteDerivedStatus` (thus each refresh of a view, a computed dataset and the vectorizer's keyword index) only call `warehouse.check(database)`, and `installSQLiteCatalog` only calls `catalog.check(database)`. Each check throws `SchemaDriftError`, which names each missing or stale object. Its failure type is `config`.

- **One export.** `warehouse` holds the statements of `SqliteCheckpointStore.declaration` of `@zukhruf/checkpoint/sqlite` too, so one apply makes the checkpoint tables. `checkpointTables` is removed: a host that applied only it would fail its first load anyway, because the load checks the whole declaration.
- **The objects:** the numbering (`_elt_epoch`, `_elt_loads`, `_elt_commits` and the index `_elt_commits_load`), `_elt_writers`, `_elt_reloads`, `_elt_files`, `_elt_histories`, `_elt_descriptions` and the view `catalog`, the tables of the sync history (`_elt_sync_attempts` with its index, `_elt_extraction_coverage`, `_elt_stream_checks`), `_elt_derived_status`, the views `sync_attempts`, `extraction_coverage`, `sync_status`, `stream_status` and `derived_status`, and `zukhruf_checkpoints` and `zukhruf_checkpoint_states`.
- **The descriptions stay rows.** SQLite has no `COMMENT ON`, so the descriptions of the views of the declaration are rows of `_elt_descriptions`. `install()` of the sync history and `installSQLiteCatalog` write them, after the check. A declaration holds no rows.
- **The first load writes the seed row** of `_elt_epoch`, with `INSERT … ON CONFLICT DO NOTHING`, as before.
- **The catalog has a declaration of its own.** `catalog` holds `_elt_descriptions` and the view `catalog`, and `warehouse` composes it. `installSQLiteCatalog` checks only `catalog`. A file that only takes the views that its host publishes, such as the settings file of a context-compiler host, applies `catalog` alone and holds no table of a load. Each concern declares its own objects and the host installs the concerns that it uses, as a Django project lists the apps whose migrations it runs in `INSTALLED_APPS`.
- **One file holds the statements.** `src/sqlite-warehouse.ts` holds each statement of the declaration and the names of the objects, and builds `warehouse`, `catalog`, and the two narrower declarations that readers compare: `numberingTables`, which `positions()` and a reading compare, and `syncHistory`, which `readPassStatus` compares. The modules that read and write the objects import their names from it, and it imports none of them. This is the convention of zukhruf #6876: the file that holds the statements of a declaration builds and exports the declaration.
- **The objects of each stream stay the output of a load.** The raw tables, their histories, the hidden targets of a reload, the reader views, the tables of a computed dataset and the views that a host publishes depend on the streams. A load, a refresh or `publishSQLiteViews` makes them, each from a `SqliteDeclaration` of its own, as elt-postgresql ADR 0014 decides.

## Considered Options

- **The destination applies the declaration at run time, with `rows: 'replace'`.** This was the old design. A load lost the rows of a table that another version declared otherwise, such as the sync history.
- **The destination applies the declaration at the first load.** Ezz chose against it for the three destinations: the file, the deploy step and the upgrade are the host's.
- **Keep `checkpointTables` and add a second export for the other objects.** A host would then apply two declarations in the right order, and the name would not say what a load checks.
- **Name the export after the file, not `warehouse`.** One name for the fixed objects of each destination lets a host move between them with no new word.

## Consequences

- Each host applies `warehouse` before its first load: apps/web `src/pipeline.ts`, every test, and every recipe and README program. A context-compiler host that applied `checkpointTables` (#6879) must apply `warehouse`, and its settings file, which only takes published views, applies `catalog`.
- On a file that an older version made, `apply` with `rows: 'keep'` makes each missing object, rebuilds each stale table and keeps its rows, and replaces each stale view; an object whose stored text is the declared one fits and is not touched. SQLite drops `IF NOT EXISTS` from the text that it stores, so the `_elt_reloads` that the old writer made fits (schema-drift's [Keep the rows on SQLite](https://github.com/JanuaryLabs/zukhruf/tree/main/packages/schema-drift#keep-the-rows-on-sqlite)).
- A load into a `:memory:` destination fails, since each open is a new empty database that no host can apply to. It already failed since bb846066, for the checkpoint tables.
- The reads of `_elt_writers`, `_elt_reloads` and `_elt_histories` no longer test whether the table is there: the check of the load or the clear did.
- The dependency on `@zukhruf/sqlite-drift` is removed. The declarations of each stream use `SqliteDeclaration`, with `rows` given to `apply`.
- This decision supersedes ADR 0011 in part, for who makes the checkpoint tables.

## Confirmation

- `src/warehouse.test.ts`: a pass into a file where the host applied nothing fails with `SchemaDriftError` of the failure type `config`, which names each object as missing, and makes no object in the file; it loads once the host applies the declaration. A load, the file storage, the install of the catalog and a derived status each refuse such a file and make nothing. An `_elt_epoch` of an older shape is stale, and `apply` with `rows: 'keep'` keeps its epoch. A file where the host applied only `catalog` takes a published view, lists it in the catalog, and holds no other object.
- `src/stored-drift.test.ts`: a sync history view or table of an older shape makes the next pass refuse the file, and the host's apply repairs it and keeps the history.

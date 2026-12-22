# Code copied from elt-sqlite

The state of a lake folder is a SQLite file, so this package holds two things that elt-sqlite holds too.

## The failure type

`src/failure-type.ts` is a copy of `packages/destinations/sqlite/src/sqlite-failure-type.ts`. The state of a lake folder is a SQLite file too ([ADR 0003](./adr/0003-the-state-of-the-folder-is-a-sqlite-file-beside-the-tables.md)), so the same SQLite and file system codes tell whose failure it is.

These are the first two places that hold this rule. Until a third one appears, mirror every fix in both files, and name both in the commit (#9655).

**elt-sqlite `failureType(error)` → `src/failure-type.ts` `failureType(error)`.** Only the comments differ: they speak of a lake folder.

## The sync history

`src/parquet-sync-history.ts` and `src/sync-history-schema.ts` are copies of `sqlite-sync-history.ts` and of the history part of `sqlite-warehouse.ts` in `packages/destinations/sqlite/src`. These are the first two sync histories in a SQLite file. Until a third one appears, mirror every fix in both, and name both in the commit (#9682). elt-postgresql and elt-sqlserver hold the same steps in the SQL of their engines.

| elt-sqlite                                                                                     | elt-parquet                                                                        | Difference and why                                                                                                                    |
| ---------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------- |
| `SQLiteSyncHistory({ soleWriter })`                                                            | `ParquetSyncHistory()`                                                             | No option: a presence tells which passes ended                                                                                        |
| `install` checks the warehouse that the host applied, and writes the descriptions of the views | `install` makes the tables and views                                               | A host of a lake folder applies nothing, and there is no catalog                                                                      |
| `#failUnfinished` of a sole writer                                                             | `failEnded`, always                                                                | `install` and `begin` call it. It takes only the attempts whose presence has ended; the same error text and type                      |
| `begin`                                                                                        | `begin`                                                                            | It holds the presence before it records the attempt, which names it; the coverage also holds the location of the table                |
| `write` with `@zukhruf/sqlite-transaction`                                                     | `write` over `LakeState`                                                           | The state is open with `synchronous = FULL` (ADR 0002)                                                                                |
| `failureType` compares `errcode` with 1                                                        | `failureType` compares the extended code of `sqliteResultCode` with `SQLITE_ERROR` | The same rule, by the names of `@zukhruf/sqlite-open`; the comment there calls a locked file a system failure, which is stale (#9683) |
| `target_exists` looks for the reader view                                                      | `target_exists` reads whether the commits gave the table files                     | The table is a folder                                                                                                                 |
| `derived_status`, the catalog, the numbered commits                                            | none                                                                               | No derived datasets and no readings as of a position                                                                                  |
| `finish`, `fail`, the queries of `sync_attempts`, `sync_status` and `stream_status`            | the same                                                                           | The same SQL                                                                                                                          |

`src/passes-folder.ts` repeats the presence rules of `src/drafts-folder.ts`: a lock file with a random name, whether it is held, and the removal of those that ended. That is the second place inside this package.

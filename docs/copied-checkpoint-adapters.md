# Code copied between packages

This note records each piece of code that is in two places, what changed in the copy and why. Until a third place appears, mirror every fix in both copies and name both files in the commit.

No package of elt holds a checkpoint adapter. `@zukhruf/checkpoint` takes a `Database` of `@zukhruf/database`, which each destination builds over its own connection. `@zukhruf/schema-drift` takes the queryable ports of `@zukhruf/sql`: elt-postgresql gives it a `PostgresJsQueryable` (`postgresSession(sql)` for a host), and elt-sqlserver gives it a `SqlServerDataSource`.

## Writing the changes of a keyed collection into a map state

Both copies write the puts and the removals of one collection into its map state, for the next STATE to commit, and refuse a value that JSON does not carry exactly (`lossless` and `wellFormed` of `@eltjs/elt`).

| Copy                                                           | Source                                               | What changed                                                                         |
| -------------------------------------------------------------- | ---------------------------------------------------- | ------------------------------------------------------------------------------------ |
| `packages/sources/web/pages/src/web-source.ts` (`writtenUrls`) | `packages/elt/src/core/snapshot.ts` (`writeChanges`) | It writes the crawl's URL records into the map state `crawl`, with their own format. |

## Naming the field a column adds beside itself

Both copies give the field that a column adds beside itself the next free name: `<column><suffix>`, then `_1`, `_2`, with names compared without case. The rule is ADR 0003 of the SQL Server source.

| Copy                                                                    | Source                                                                           | What changed                                                                                                                                                                                |
| ----------------------------------------------------------------------- | -------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `packages/sources/sqlite/database/src/sqlite-fields.ts` (`TableFields`) | `packages/sources/microsoft/sql-server/src/sql-server-fields.ts` (`TableFields`) | One suffix per class of cell its main field cannot hold (`_integer`, `_real`, `_text`, `_blob`, `_malformed`), each a side field of the column; a column resolves once to a `ColumnFields`. |

## Opening a DataVersion at the first read of its gauge

`DataVersion` of `@zukhruf/sqlite-data-version` opens its connection when it is made, and elt's ADR 0020 asks a gauge to open what it reads at its first read. Both copies make the `DataVersion` at the gauge's first read. The gap is filed in zukhruf; once `DataVersion` opens lazily, both copies go.

| Copy                                                                    | Source                                                                                | What changed                                                                                                                        |
| ----------------------------------------------------------------------- | ------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------- |
| `packages/sdks/sqlite/database/src/sqlite-version.ts` (`SQLiteVersion`) | `packages/sdks/macos/app-database/src/app-database-version.ts` (`AppDatabaseVersion`) | It takes the path and makes the `DataVersion` itself; `AppDatabaseVersion` takes a function that makes the one of the owner's kind. |

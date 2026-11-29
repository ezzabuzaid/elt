# Checkpoint adapters copied between packages

Two adapters of `@zukhruf/checkpoint` are in two places each. This note records where each copy is, what changed and why. Until a third place appears, mirror every fix in both copies and name both files in the commit.

## `PostgresSession` over postgres.js

The checkpoint store of `@zukhruf/checkpoint/postgres` talks to Postgres through a `PostgresSession`: `query(text, parameters, options)` and `transaction(work)`. Both copies adapt postgres.js `unsafe` to it, pass the bytes (`bytea`) and the arrays that the store sends, send a bigint as a typed `int8` (oid 20) and cancel a query when its signal aborts.

| Copy                                                                  | Source                                                   | What changed                                                                                                                                                                                                                                                                        |
| --------------------------------------------------------------------- | -------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `packages/destinations/postgresql/src/postgres-checkpoint-session.ts` | `apps/proactive/src/engine/automations.ts` (`sessionOf`) | The transaction is the load's: it runs `BEGIN` and `COMMIT` on the load's `max: 1` connection, through the function it is given, so a stage's merge runs on the connection that holds its `TEMP` tables. `inTransaction` gives that function for a connection that no load numbers. |

A third copy moves the shared part into a package of elt that the destinations and the apps can import, not into `@zukhruf/checkpoint`, whose session port is free of drivers (checkpoint ADR 0011; backlog #6429).

## Writing the changes of a keyed collection into a map state

Both copies write the puts and the removals of one collection into its map state, for the next STATE to commit, and refuse a value that JSON does not carry exactly (`lossless` and `wellFormed` of `@eltjs/elt`).

| Copy                                                           | Source                                               | What changed                                                                         |
| -------------------------------------------------------------- | ---------------------------------------------------- | ------------------------------------------------------------------------------------ |
| `packages/sources/web/pages/src/web-source.ts` (`writtenUrls`) | `packages/elt/src/core/snapshot.ts` (`writeChanges`) | It writes the crawl's URL records into the map state `crawl`, with their own format. |

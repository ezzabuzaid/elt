# Checkpoint adapters copied between packages

One adapter of `@zukhruf/checkpoint` is in two places, and one moved into a package at its third place. This note records where each copy is, what changed and why. Until a third place appears, mirror every fix in both copies and name both files in the commit.

## `PostgresSession` over postgres.js

Moved at the third place (#6429). `packages/destinations/postgresql/src/postgres-checkpoint-session.ts` exports `postgresSession(sql)`, the session port of `@zukhruf/schema-drift` and `@zukhruf/checkpoint` (one shape) over postgres.js, and `@eltjs/elt-postgresql` exports it. The hosts apply the warehouse declaration with it, grant their readers with it, `apps/proactive` opens its checkpoint store with it, and so does `PostgresDestination.checkpoints()`, the store of `pipeline.reset` and `pipeline.clear`, whose transaction runs in `sql.begin` (62710c40); the copy `sessionOf` in `apps/proactive/src/engine/automations.ts` is gone. `checkpointSession` in the same file stays the load's variant: its transaction runs `BEGIN` and `COMMIT` on the load's `max: 1` connection, so a stage's merge runs on the connection that holds its `TEMP` tables.

## Writing the changes of a keyed collection into a map state

Both copies write the puts and the removals of one collection into its map state, for the next STATE to commit, and refuse a value that JSON does not carry exactly (`lossless` and `wellFormed` of `@eltjs/elt`).

| Copy                                                           | Source                                               | What changed                                                                         |
| -------------------------------------------------------------- | ---------------------------------------------------- | ------------------------------------------------------------------------------------ |
| `packages/sources/web/pages/src/web-source.ts` (`writtenUrls`) | `packages/elt/src/core/snapshot.ts` (`writeChanges`) | It writes the crawl's URL records into the map state `crawl`, with their own format. |

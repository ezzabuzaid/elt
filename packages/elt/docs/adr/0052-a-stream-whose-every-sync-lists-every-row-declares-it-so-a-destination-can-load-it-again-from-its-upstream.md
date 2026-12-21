# A stream whose every sync lists every row declares it, so a destination can load it again from its upstream

Status: Accepted 2026-12-22 (backlog #9543, step 1 of 3).

Decision-makers: Ezz chose option E on 2026-12-22 (decision #5037), after the leaders' research, an architect's plan for D (widen, never narrow) and a critique that found D does not converge. He approved the new stream declaration in elt's API.

## Context and Problem Statement

ADR 0006 evolves a stored table in place when the fields of a stream change, and a stored value that the new shape refuses fails the copy. The property test of source-sqlite-database found a case where that failure never heals: a column is dropped and added again with another type (#9543, CI run 50828493944). SQLite has no column identity, so the source gives the new column the same field with a new type, elt-sqlite rebuilds the table before the read, and the stored TEXT `'1.5'` does not fit the STRICT INTEGER column. The upstream no longer holds that value, and the read that would replace it never runs. A probe showed that a `pipeline.reset()` does not help: the evolve runs in `prepare`, before any read.

The failure protects rows that exist only in the copy: a stream whose upstream drops rows (Retention), holds only part of them (Coverage) or forgets them (no deletions). A stream whose every sync lists every row its upstream holds is different. The diff deletes every key the sync no longer lists (`ClosedWorld`), so the copy holds no row that its upstream does not, and the stream can be loaded again from its upstream with no loss, as ADR 0006 already does for an overwrite. The critique's option E is that reload: the hidden table and swap of ADR 0007, with the checkpoint reset that a fresh target already gets, which deletes the diff snapshot so that the next read sends every row again (probed).

Passing `ClosedWorld` to the diff does not say that. Of the 48 places that pass it, 7 do not list every row in one sync. The lists, `media` and `comments` of source-instagram-web scan in parts that span runs under a page budget (`continues`), so a swap after one read would hold only the first pages. The failures of source-web-pages hold rows only for the inputs whose crawl ended in the read. The dated analytics of source-google-search-console read again only the days Google may still restate (`rereads`) and keep the older days as loaded. A destination that reloaded these would lose rows. And a destination receives a `CopyConfiguration`, whose `Stream` did not carry the fact at all.

## Decision

1. **`Stream` declares `listsEveryRow?: true`.** It sits beside the other declarations of how a stream is read and deleted (`sourceDefinedCursor`, `emitsDeletes`, `expiresBy`). It means that every sync lists every row the upstream holds, or, for a partitioned stream, every row of each partition it reads. The constructor refuses it unless the stream emits deletions and does not expire, so a stream whose copy keeps rows the upstream dropped cannot declare it.
2. **The declaration decides the policy.** `diffSnapshot`, `diffVersionedSnapshot` and `diffGroupedSnapshot` diff a stream that declares it with `ClosedWorld`, and refuse a `policy` from the source, so the declaration and the diff cannot disagree. `diffSnapshot` and `diffVersionedSnapshot` also refuse `rereads`, since a sync that repeats only a window does not list every row. A scan in parts within one read (`continues`) is allowed: the last part of the read ends the scan.
3. **`ClosedWorld` does not imply the declaration.** The 7 places above keep passing `ClosedWorld` and do not declare it; their streams keep the failure of ADR 0006.
4. **The sources that list every row on every sync declare it**, 41 places: the keyed tables of source-sqlite-database, the snapshot tables of source-microsoft-sql-server, `IterableSource` with `deletions: 'closed-world'`, the six snapshot streams of source-microsoft-sharepoint, the listings of source-google-search-console, source-arc-desktop, the streams of source-chromium-browser and source-whatsapp-desktop that do not expire, `following`, `profiles`, `highlights` and `highlight_items` of source-instagram-web, and the whole-store streams of the Apple sources (Mail, the Notification Center streams that emit deletions, and the Safari streams that do not expire among them). A partitioned stream among them reads every partition whole on each sync.
5. **The name says what the stream does, not the policy.** `closedWorld`, the name of the first draft, is the closed-world assumption (Reiter, 1978) that `ClosedWorld` and `IterableSource` already use. But the 7 places above also diff with `ClosedWorld`, so a stream field of that name would read as true for them. `listsEveryRow` names the fact a destination relies on. Airbyte has no such declaration; Singer's `FULL_TABLE` and dlt's `replace` name a full read that replaces the target, which elt calls `full_refresh`, while a stream that lists every row also diffs incrementally.
6. **The declaration is not one of the declarations that stop a copy** (`StreamChangeError`, ADR 0006). It changes what a destination may do when the shape changes, not what the stored rows mean, so a source that starts to declare it keeps every checkpoint.

## Considered Options

- **A boolean on `CopyConfiguration`.** The fact belongs to the stream and holds for every copy of it.
- **Derive the fact from a `ClosedWorld` policy.** The policy is passed at each diff, after the destination prepared its target, and 7 of its 48 places do not list every row.
- **Derive the fact from `emitsDeletes` without `expiresBy`.** A stream with `Coverage` has the same declarations and keeps rows that its read does not cover.
- **A `deletions` union that replaces `emitsDeletes` and `expiresBy`.** It would also model Retention and Coverage, but it renames a declaration that every checkpoint stores and every destination reads. It is not needed to carry the one fact that #9543 needs.
- **`listsEveryRow` on `Stream`, which decides the diff's policy.** This option was selected.

## Consequences

- A source no longer imports `ClosedWorld` for a stream that declares `listsEveryRow`; it passes no policy.
- Steps 2 and 3 of #9543: elt-sqlite, then elt-postgresql and elt-sqlserver, reload a declared stream whose stored table no longer fits its new shape into a hidden table and swap it in (ADR 0007), as an overwrite does. The swap keeps every old live row in the history, gives every live row a new commit, and resets the checkpoint of every partition. This follows the leaders that give a re-added column a new identity or rewrite the table: Iceberg and Delta give each column an id, so a re-added name never reads the old values; Estuary re-backfills a binding from its collection on a narrowing; BigQuery overwrites the table with a query for a change that is not a widening.
- A reload of a partitioned stream reads every partition the source lists. The rows of a partition the source no longer lists leave the live table at the swap and stay in the history; today they stay live. Step 2 decides whether to keep them.
- A stream that transfers files transfers each file again on a reload, since every row is sent again.

Sources: backlog #9543 (decision #5037, 2026-12-22); the inventory of every `ClosedWorld` place and the reload probes behind it (2026-12-22).

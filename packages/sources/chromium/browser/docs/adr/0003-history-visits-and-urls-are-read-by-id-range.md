# History visits and URLs are read by id range

Status: accepted, 2026-12-21.

## Context

Each pass read every History whole and diffed one snapshot per stream. On 2026-12-19, a V8 CPU profile of a watch showed that one Dia pass read, validated and fingerprinted 95,790 visits and 36,622 URLs. This took about 2.6 s of CPU, and a watch made 131 passes in a day. Nearly every pass changed only a few rows.

History gives no change log to read:

- History has no table of deletions, and Chromium tells deletions only to its observers and to Sync. History uses a rollback journal, so there is no WAL to follow.
- `visits.id` and `urls.id` are `INTEGER PRIMARY KEY AUTOINCREMENT`. A new row gets a larger id than every row before it, while the table lives.
- Chromium changes old rows in place. `UpdateVisitRow` writes the duration and the sync flags of a visit again. `DeleteVisit` writes `from_visit` of other visits. The deletion of the last visits of a URL writes the counts and the last visit of the URL.
- "Clear all history" drops the `visits` table and creates it again, so the ids start at 1 again.

## Decision

`historyVisits` and `historyItems` read each History by id range, as pt-table-checksum compares a table chunk by chunk. A range holds 1,000 ids, the default chunk of pt-table-checksum: ids 0 to 999, 1000 to 1999, and so on, in each profile.

- `ChromiumHistory.visitRanges(size)` and `urlRanges(size)` give each range that holds rows, with a SHA-256 digest. One SQL statement for each table and profile joins the quoted columns of each row, and the rows of each range in id order (`group_concat ... ORDER BY id`, SQLite 3.44 or later). The digest covers each column that the read of the range gives, from the same tables, so a change that the read can see changes the digest.
- `visits(range)` and `urls(range)` read the rows of one range.
- Each range is a group of a grouped snapshot (`resumeGroupedSnapshot` and `diffGroupedSnapshot` of elt). Its key is `<profileId>/<first id>`. Its fingerprint is a record version, then the digest. For visits, the digest also names the dates of the import scope. A group whose fingerprint did not change is not read.
- The deletion policy does not change (ADR 0001): `ClosedWorld` for a browser that keeps its history, and `Retention` from the start of the pass for a browser that removes it.

So each change gets to the warehouse:

- A new visit is in a range whose digest changed.
- A change in place changes the digest of its range. A deletion that writes rows in other ranges changes their digests too.
- A deleted row is not in the read of its range. A range with no rows is not listed. The policy judges each key that no range holds.
- After "clear all history", the content of each range changes. Ids that the new rows use again are updated, and the other ids are judged by the policy.
- The ranges of a profile that is gone are not listed, so the policy judges all of its keys.

`recordVersion` in `chromium-stream.ts` is part of each fingerprint. Increase it when `record()` or the fields of a range stream change, so that every range is read again.

`downloads`, `searchTerms`, `bookmarks` and `profiles` are small. They stay whole-store snapshots.

## Rejected options

- **An id cursor (`id > last max`) with a full read from time to time**, as Airbyte and dlt do for cursor streams. It misses changes in place, and it misses each new visit after "clear all history". A deletion waits for the next full read, but a visit that the user deletes in Dia must leave the warehouse at the next pass.
- **A fingerprint of count, max id and sum of ids for each range.** A change in place changes none of them.
- **Triggers that write a change log in History**, as the Debezium SQLite connector does. They need write access and WAL. The browser holds History in exclusive locking mode, the source reads only a copy, and "clear all history" drops the triggers with the table.
- **A diff in SQLite against the last copy** (`ATTACH` and `EXCEPT`). It is faster, but the last copy is a second snapshot outside the checkpoint, which needs its own fence against the committed checkpoint.

## Consequences

- On 2026-12-21, a pass with no change over APFS clones of Dia's five History files (95,833 visits, 36,650 URLs) took 0.90 s of CPU, against 2.47 s before.
- The digests take about 0.2 s of that time. `resumeGroupedSnapshot` filled the grouped index from the checkpoint at each pass, and `diffGroupedSnapshot` marks each key of a group that did not change. These took most of the rest.
- Amended 2026-12-21: a watch keeps the grouped index from one pass to the next while it equals the checkpoint (elt ADR 0049, b5b38889). A no-change watch pass over a synthetic History of 95,000 visits and 30,000 URLs then took about 0.4 s of CPU, against 0.8 s. A pass with no kept index, such as the first pass or a one-shot `run()`, still fills it.
- A range that changes is read whole, up to 1,000 rows.

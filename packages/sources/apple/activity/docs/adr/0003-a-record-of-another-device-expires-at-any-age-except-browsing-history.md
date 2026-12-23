# A record of another device expires at any age, except browsing history

Status: Accepted 2026-12-24 (backlog #2243).

Decision-makers: Ezz, on what happens to the rows when the activity of the iPhone disappears early: "Keep, except browsing (Recommended)". The evidence did not decide it, because Biome does not say who removed the records.

[ADR 0001](./0001-a-record-older-than-its-maximum-age-expires-and-keeps-its-row.md) deleted the row of each record that left Biome before its maximum age, from any device. On 2026-12-10, `biomesyncd`, the sync daemon of Biome, removed 4,157 `Media.NowPlaying` and 1,992 `App.InFocus` records of the iPhone that were less than 28 days old. The source then deleted 5,467 rows: 3,677 and 1,704 on 2026-12-13, and 86 on 2026-12-21. The tombstones give an explicit deletion as the reason, but not whether the iPhone cleaned up or the user deleted. Biome removed no record of this Mac early.

## Decision

A record of another device, whose `origin` is not `local`, expires when it leaves Biome, at any age: its key leaves the snapshot, and its row stays. There are two exceptions, which keep the rule of ADR 0001:

- **Browsing history.** A record of `safariNavigations` or `webUsage` that leaves Biome before its maximum age is deleted, from any device. A user who clears the browsing history means to delete it.
- **The records of this Mac.** A `local` record that leaves Biome before its maximum age is deleted.

Each Biome stream says whether its records are browsing history (`browsing`). The deletion policy `SyncedRetention` judges the records of the other streams by their origin. The knowledgeC streams and `devices` do not change.

## Considered Options

- **Delete each record that leaves early, from any device.** The sync daemon then removes activity that the user did not delete.
- **Keep each record that leaves early, from any device and in each stream.** Browsing history that the user cleared then stays in the destination.
- **Read the reason in the tombstones of Biome.** The reason of these removals is an explicit deletion, as when a user deletes, so it does not separate the two. Biome also keeps the tombstones for about 7 days only.
- **Keep the records of other devices, except browsing history.** This option was selected.

## Consequences

- A deletion that the user makes on another device, outside the browsing history, does not reach the destination.
- When a segment file of another device or its whole folder leaves Biome, the rows stay. The young rows of `safariNavigations` and `webUsage` from that device are deleted, also when the user cleared no history.
- A record that comes back at the same address loads again onto its row, because `(origin, segment, slot)` is the key. If a device comes back with a new identifier, Biome's copies of its old records load as new rows beside the old ones.
- A stream at its maximum number of events or maximum size prunes younger records. The rows of other devices then stay. The rows of this Mac, and the rows of browsing history, are deleted.

## Confirmation

The tests in `src/activity.test.ts` load real Biome files into SQLite. On the code before this decision, the test of a young record of another device failed: the rows of the removed record, of the removed segment and of the removed device were gone. The test of the browsing streams and the check that a young record of this Mac loses its row passed before and after. In-memory mutations of `SyncedRetention` and of `browsing` made these tests fail.

On 2026-12-24, the 18,776 `App.InFocus` and 5,353 `Media.NowPlaying` records of other devices on the examined Mac had no two with the same write time and payload.

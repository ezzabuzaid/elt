# Code copied: the reuse-or-fill rule of a claim's snapshot index

A claim gives each diff of a pass the snapshot index of its partition: the one kept from the last pass, or the one an earlier diff of the claim used, else a new one filled from the map states, which makes the claim ahead of its checkpoint ([ADR 0049](./adr/0049-a-connection-keeps-each-snapshot-index-from-one-pass-to-the-next-while-it-equals-the-checkpoint.md)).

Two places hold that rule, so it is copied, not extracted. The Rule of Three counts places: a third kind of snapshot index is the time to extract it (backlog item with the event "a third consumer").

| Source                                                                                     | Copy                                                                                                     | What differs                                                                                                                                                                                                                                   |
| ------------------------------------------------------------------------------------------ | -------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `src/core/snapshot-indexes.ts`, `ClaimedStates.snapshotIndex`: the index of `diffSnapshot` | `src/core/snapshot-indexes.ts`, `ClaimedStates.groupedSnapshotIndex`: the index of `diffGroupedSnapshot` | The flat fill makes and returns its own index. The grouped claim makes a `LentGroupedSnapshotIndex`, which its caller's disposal leaves open, gives it to the fill, and releases it when the fill fails. Each sets its own field of `Indexes`. |

Until the extraction, a fix of one copy is made in both, and the commit names both.

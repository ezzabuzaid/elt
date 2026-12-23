# A commit saves its checkpoint and the name of its file before the file appears

Status: Accepted 2026-12-22 (backlog #9651).

Amended on 2026-12-23 (#9715): the loads that run are a `PresenceGroup` of `@zukhruf/fs`, which holds the `Presence` of each load in `_elt/drafts/<load>.presence`. The rules below did not change.

Decision-makers: the elt session of #9651, from the source of Estuary and Kafka Connect.

A file and a checkpoint cannot commit in one transaction. If the file appears first, a crash before the checkpoint makes the next run load the same rows again, and an append then holds them twice. If the checkpoint is saved first and nothing else is, a crash loses the file.

## Decision

The commit of an append is a write-ahead log of one entry:

1. Finish the draft and sync it to the disk.
2. In one transaction of the state file, save the checkpoint and the name of the file as pending. This is the `write` that elt's stage gives its checkpoint ([elt ADR 0038](../../../../elt/docs/adr/0038-a-copys-checkpoint-is-a-partition-of-a-consumer-group-kept-by-the-destination-and-a-commit-writes-the-stage-in-its-transaction.md)).
3. Rename the draft to its number, and sync the folder.

No step marks the file as done. The next commit of the table, or its next load, forgets a pending name whose file is in place, so a process cannot die between the rename and the mark.

The next load of a table first finishes the files that an ended load left pending for it: it renames the draft, or only forgets the name when the file is already there. So each row is in the table exactly once. A table that cannot be finished, such as one in a folder without write permission, fails alone, and the other tables of the lake folder load.

Each load keeps its drafts in a folder of its own and holds a `Presence` of `@zukhruf/fs` for it, a file lock that the operating system frees when the process dies, also after a `SIGKILL`. A free lock means that the load has ended. A load that still runs finishes its own files, and no other load touches its folder.

An overwrite and a clear go through the same log: one transaction records the draft that becomes `data.parquet` and the files to remove, then the rename happens, then the removals. The state file is written with `synchronous = FULL`, since a power loss could otherwise take back a commit whose rename is already on the disk. The log forgets a removal only after the folder of the file is synced, or a power loss could bring the old file back for good.

An append target is fresh, so that elt starts its copy over, when the copy never committed to it since the last clear, or when a person removed its files. A table to which the copy committed no rows is not fresh: its checkpoint counts, or a source that reads changes from now on would lose those between two runs.

## Considered Options

- **Rows first, then the checkpoint: at least once.** elt allows it, but an append would hold rows twice after a crash.
- **A file name made from the offset, as Kafka Connect does.** It needs a source that gives the same batches again. elt's sources do not promise that.

## Consequences

- After a crash between steps 2 and 3, readers do not see the last file until the next load.
- There is no reload. elt sends a RESET only for a stream that emits deletions, and refuses an `incremental` append of such a stream; a `full_refresh` sends none.
- When a person removes the files of a table while a copy appends rows to it, the commit fails, since its checkpoint would skip the removed rows. The next run starts over.
- One case of a power loss is open, on a file system that tells letter case apart: while an overwrite that spells the table in another case already reads, a clear of the old spelling dies after it decided; the overwrite commits, and then the power fails. On btrfs the old file can come back in the old folder (67 of 1,986 states). A clear that died before the overwrite started is no such case, since the overwrite syncs the old folder first. The log forgets the removal by the name of the file, since the two spellings are one folder on a Mac, where a later removal would take the new file.
- A table that no copy loads again keeps its last file pending, and readers do not see it.
- No change to elt's core is needed.

## Confirmation

Estuary completes its uploads only after the checkpoint is saved ([filesink.go](https://github.com/estuary/connectors/blob/8e1ea1bb5fa5267fb09d0f46993090839287f388/filesink/filesink.go#L41-L59)).

`src/append.test.ts` stops a child process inside its commit, with no seam in the source: the child wraps `exec` of `node:sqlite` and sends itself SIGSTOP in the call that commits, before the rename. The test then sends SIGKILL. The next run shows each row once. Each step of the commit was also broken on purpose, and a test caught each break. A power loss was tested on 2026-12-23 (#9651), as CrashMonkey tests a file system: a virtual machine recorded each disk write of real loads, and 45,940 states of the disk between those writes were mounted, read, loaded again and read again, on ext4, xfs and btrfs. No append (9,188 states) and no overwrite (10,839) had a wrong row. Without the sync of the draft, or with `synchronous = NORMAL`, the same test failed on each file system. The first commit of a clear also resets the checkpoint of its copy (elt [ADR 0054](../../../../elt/docs/adr/0054-a-clear-empties-the-target-in-the-transaction-that-resets-its-checkpoint.md)), so a clear that stops leaves the rows with their checkpoint, or neither. A test sends SIGKILL at each commit of a clear, and the next append shows each row once. The clears then ran again in that machine: 11,327 states, and none was wrong, where 667 of 16,292 were wrong before (#9700). Not tested: macOS, where a sync does not flush the drive, and a drive that loses what it said it wrote.

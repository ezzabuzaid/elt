# A commit saves its checkpoint and the name of its file before the file appears

Status: Proposed 2026-12-22 (backlog #9651).

Decision-makers: the elt session of #9651, from the source of Estuary and Kafka Connect.

A file and a checkpoint cannot commit in one transaction. If the file appears first, a crash before the checkpoint makes the next run load the same rows again, and an append then holds them twice. If the checkpoint is saved first and nothing else is, a crash loses the file.

## Decision

The commit of an append is a write-ahead log of one entry:

1. Finish the draft and sync it to the disk.
2. In one transaction of the state file, save the checkpoint and the name of the file as pending. This is the `write` that elt's stage gives its checkpoint ([elt ADR 0038](../../../../elt/docs/adr/0038-a-copys-checkpoint-is-a-partition-of-a-consumer-group-kept-by-the-destination-and-a-commit-writes-the-stage-in-its-transaction.md)).
3. Rename the draft to its number, and mark it done.

A load first finishes each pending file, and removes each draft that is not pending. A pending file whose rename already happened is only marked done. So each row is in the table exactly once.

A reload of an appended table writes drafts only. Its completion saves the new files and the old files as one pending change, adds the new ones, and then removes the old ones.

## Considered Options

- **Rows first, then the checkpoint: at least once.** elt allows it, but an append would hold rows twice after a crash.
- **A file name made from the offset, as Kafka Connect does.** It needs a source that gives the same batches again. elt's sources do not promise that.

## Consequences

- After a crash between steps 2 and 3, readers do not see the last file until the next load.
- A reader that reads while a reload completes can fail or see old and new rows, as ADR 0001 measured. A crash there is repaired by the next load.
- No change to elt's core is needed.

## Confirmation

Estuary completes its uploads only after the checkpoint is saved ([filesink.go](https://github.com/estuary/connectors/blob/8e1ea1bb5fa5267fb09d0f46993090839287f388/filesink/filesink.go#L41-L59)). The build must add a test that kills the process after each step and then loads again.

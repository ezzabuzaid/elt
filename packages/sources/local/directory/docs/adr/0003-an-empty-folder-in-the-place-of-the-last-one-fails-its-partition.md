# An empty folder in the place of the last one fails its partition

Status: Proposed 2026-12-22 (backlog #7168).

Decision-makers: the elt session of #7168, from measurements.

When a disk is not mounted, its mount point can stay as an empty folder. The listing works and finds nothing, so every row would be deleted, and the text of every file would be extracted again when the disk is back. rsync has this fault: an empty source deletes the copy.

## Decision

The state of a partition keeps the inode of its folder. A listing that finds no file, in a folder whose inode is not the saved one, fails the partition with a `DirectoryUnavailableError` and deletes nothing. A missing folder fails in the same way. A listing that finds files saves the new inode and goes on.

## Considered Options

- **A marker file in the folder, as Syncthing's `.stfolder`.** It writes into the upstream, which a source never does.
- **Fail each time that the inode changes, as Watchman starts over.** A folder that the user restored or cloned again would then fail until someone resets the copy.
- **A limit on deletions, as `--max-delete` of rsync and rclone.** Both delete up to the limit first, and no number is right for every folder.

## Consequences

- A user who empties the folder in place loses the rows, as intended.
- A user who makes the folder again and leaves it empty gets the error until a file is in it.
- A different disk with files at the same path replaces the rows. The path is what the user chose.

## Confirmation

A disk image on macOS 27.2.1 (2026-12-22) gave inode 2 for its root in two mounts, and 19776547 for the empty mount point. The prototype kept every row while the folder was missing and while an empty folder stood in its place, and wrote nothing when the folder came back.

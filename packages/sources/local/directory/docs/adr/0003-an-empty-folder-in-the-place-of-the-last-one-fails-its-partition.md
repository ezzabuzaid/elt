# An empty folder in the place of the last one fails its partition

Amended on 2026-12-23 (#7168), after a review found that a disk below a folder of `directories` lost its rows when it was unmounted:

- The state keeps an identity in place of the inode: the inode with the birth time. ext4 gave a folder that was made again the inode of the deleted one, and the roots of two APFS disks both have inode 2.
- The state also keeps the identity of each disk below the folder that held files. A disk that is gone, or that an empty folder or another empty disk replaced, hides its files: the rows stay, and the pass names the disk while a row is on it. A new empty disk that covers a folder with files hides them in the same way. To end the error, mount the disk or exclude its folder: a disk hides only files that the options still take.
- Files at the path of a disk replace its rows, whatever is mounted there.
- A file is only on the nearest disk that is mounted above it. Before, a file on an inner disk also counted for each disk above it and for the folder itself, so an outer disk that was away lost its rows while an inner one was mounted. In the same way, the nearest disk that is mounted, or that hides files, tells whether a vanished file was deleted. So an inner disk that is there loses the row of a deleted file, also while the outer one is away.
- The state keeps the identity of the folder itself only from its first own file, one that is on no disk below it. A folder that only holds disks, such as `/run/media/<user>`, is made again at each boot, and must not fail because of that. When another folder takes the place of one that had an own file, the error ends when the first folder is back or the new one has an own file.
- Each disk is judged on its own, so two disks, one on the other, that are both away are both named. Only a disk that held files is saved. For a short time (e9faf6fd) a disk that hid no row was saved too, so that the error named the right disk. A random test of mounts, writes and deletions then lost rows: a disk whose rows were covered by another empty disk below it was forgotten.
- The source asks which disk is mounted only when a file has vanished, for the folders above that file. So a disk that comes or goes after the pass listed its folder hides the files too (#9724). Before, the pass checked at its end only the disks that it had met, and a disk that was mounted over a folder in the middle of the pass deleted the rows below that folder. A random test that also changes disks inside a pass lost rows in 222 of 28,923 sequences before, and in 5 of 27,036 now. The ones that are left need a disk that comes or goes at the moment a pass lists its folder. The question is not asked for a file that the options no longer take: `lstat` is synchronous there, and a disk that never answers, which the user excludes for that reason, would stop the process.
- A folder that the system still shows, but whose listing gives `ENOENT`, is an unread entry and was not deleted. This was run only with a stand-in for that answer. A real autofs mount on Linux does not come to it: the `lstat` of Node starts the mount itself, so with the server down it gives `ENOENT` too, and the saved identity of the disk hides the files.

Tested on real network disks on 2026-12-23: SMB 3.1.1, NFS 4.2, NFS 3 and autofs on Linux 6.18, SMB and NFS 4 on macOS 27.2.1. In each, the rows stayed while the share was away or its server was down, and a run wrote nothing once it was back. Samba can give a birth time for the folder of a share that moves with each change in it, so an emptied share counts as another disk. NFS 3 gives no birth time, so two shares can have one identity, as two ExFAT disks do.

Measured on the Mac mini (macOS 27.2.1, 2026-12-23): an APFS disk has one identity in each mount, and another disk has another one. ExFAT and FAT32 disks have no birth time, so two of them have one identity. An empty mount point differs from each of them.

Status: Accepted 2026-12-22 (backlog #7168).

Decision-makers: the elt session of #7168, from measurements.

When a disk is not mounted, its mount point can stay as an empty folder. The listing works and finds nothing, so every row would be deleted, and the text of every file would be extracted again when the disk is back. rsync has this fault: an empty source deletes the copy.

## Decision

The state of a partition keeps the inode of its folder. A listing that finds no file, in a folder whose inode is not the saved one, fails the partition with a `DirectoryUnavailableError` and deletes nothing. A missing folder fails in the same way. A listing that finds files saves the new inode and goes on.

The source reads the inode again at the end of the listing, since a disk that goes away during a pass takes its folders with it. Each `STATE` of a pass carries the inode, so a first load that stops after some files knows their folder.

## Considered Options

- **A marker file in the folder, as Syncthing's `.stfolder`.** It writes into the upstream, which a source never does.
- **Fail each time that the inode changes, as Watchman starts over.** A folder that the user restored or cloned again would then fail until someone resets the copy.
- **A limit on deletions, as `--max-delete` of rsync and rclone.** Both delete up to the limit first, and no number is right for every folder.

## Consequences

- A user who empties the folder in place loses the rows, as intended.
- A user who makes the folder again and leaves it empty gets the error until a file is in it.
- A different disk with files at the same path replaces the rows. The path is what the user chose.
- A full refresh saves no state, so it cannot tell. An empty folder then replaces the table with no rows. Use an incremental copy for a folder on a disk that can go away.

## Confirmation

A disk image on macOS 27.2.1 (2026-12-22) gave inode 2 for its root in two mounts, and 19776547 for the empty mount point. The prototype kept every row while the folder was missing and while an empty folder stood in its place, and wrote nothing when the folder came back.

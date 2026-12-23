# Local directory

The source of the files in folders on this machine. The words of all of elt are in the glossary of [elt](../../../elt/CONTEXT.md).

## Language

**Folder**:
One path of `directories`, with everything below it. It is one partition of the `files` stream.
_Avoid_: Root (the root of the file system), workspace, library

**Listing**:
The names and the stat of every file of a folder that the options take, read on each pass. On macOS it leaves out the files below an iCloud folder that is not on this Mac, and their rows stay.
_Avoid_: Crawl (the web source crawls), index

**Unread entry**:
What a pass could not read below the listed folder, which the pass names. Its rows stay. A folder that the system refused: the listing says nothing about what is in it, so its rows stay. A name that is not UTF-8: it gets no row. A file that this process may not read, in a copy that reads that file: its row and its text stay as they were, and a file that was refused from the start gets no row. A file with a time that a row cannot hold. A disk that hides files.
_Avoid_: Skipped file, missing file

**Disk**:
A folder below the listed one that is on another device than the folder above it, such as a USB disk or a network folder. It holds the files below it, except those on another disk that is mounted further down. It counts from when a listing finds files on it. A disk that went away, or an empty one that covers a folder, hides the files that have rows.
_Avoid_: Volume, mount, drive

**Identity**:
Which folder is at a path: its inode with its birth time. A folder that is made again, and another disk at the same path, have another identity. So does the folder of an SMB share whose server gives a birth time that moves with each change in the folder. Two ExFAT or FAT disks, or two NFS 3 shares, can have one identity, since they have no birth time.
_Avoid_: Inode (a new folder can get the one of a deleted folder), id

**Original**:
The file where the user keeps it, in contrast to a stored copy.
_Avoid_: Source file (a source is the elt class)

**File state**:
The size, the write time and the change time of a file, to the nanosecond. Two equal states of one path mean the same content, except on a disk with coarse times, such as FAT.
_Avoid_: Version, fingerprint (elt uses it for a group of a snapshot)

**Change time**:
`ctime`: when the file or its record last changed. The system sets it. A write, a rename over the file, a new permission or a Finder tag moves it.
_Avoid_: Creation time (`birthtime`)

**Change event**:
A notice of the system that something changed under a folder. It can be late, merged or lost, so it only starts a pass.
_Avoid_: Change feed (a feed is complete, and has a position to go on from)

# Local directory

The source of the files in folders on this machine. The words of all of elt are in the glossary of [elt](../../../elt/CONTEXT.md).

## Language

**Folder**:
One path of `directories`, with everything below it. It is one partition of the `files` stream.
_Avoid_: Root (the root of the file system), workspace, library

**Listing**:
The names and the stat of every file of a folder that the options take, read on each pass.
_Avoid_: Crawl (the web source crawls), index

**Unread entry**:
A folder below the listed one that the system refused, or a name that is not UTF-8. The listing says nothing about what is in it, so its rows stay.
_Avoid_: Skipped file, missing file

**Original**:
The file where the user keeps it, in contrast to a stored copy.
_Avoid_: Source file (a source is the elt class)

**File state**:
The size, the write time and the change time of a file, to the nanosecond. Two equal states of one path mean the same content.
_Avoid_: Version, fingerprint (elt uses it for a group of a snapshot)

**Change time**:
`ctime`: when the file or its record last changed. The system sets it. A write, a rename over the file, a new permission or a Finder tag moves it.
_Avoid_: Creation time (`birthtime`)

**Change event**:
A notice of the system that something changed under a folder. It can be late, merged or lost, so it only starts a pass.
_Avoid_: Change feed (a feed is complete, and has a position to go on from)

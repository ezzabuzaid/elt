# A row is deleted only when the folder that held its file was read

Amended on 2026-12-23 (#7168), after a review: each row has a column `readable`, so a file whose text did not load loads again when the process gets access, also when the file itself did not change. Ezz chose the column. A file with a time that a row cannot hold, such as the year 10000, is an unread entry, and the row that it has stays.

Status: Accepted 2026-12-22 (backlog #7168).

Decision-makers: the elt session of #7168, from measurements.

A file that is not in the listing was deleted, or the source could not see it. `fs.glob` of Node hides the difference: it leaves out a folder that it may not read, with no error. In a prototype, one such folder deleted 3 of 5 rows.

## Decision

The source walks folder by folder and notes each unread entry. The diff judges a vanished file with `Coverage`: deleted when its folder was read, unknown when it is below an unread entry. The pass loads and commits everything else, and then fails with an `UnreadEntriesError` that names each unread entry, so the rows that can be old are never silent.

A folder that went away between the listing of its parent and its own listing was deleted, and is no unread entry.

A file that this process may not read is an unread entry of a copy that reads files. Its row loads with no file, and each pass names it. The source asks for the permission and does not open the file, because an open of an iCloud file can download it.

## Considered Options

- **Stop at the first unread folder.** No row is lost, but one folder that is always refused stops the whole load for good.
- **Any unread folder stops all deletions, as rsync and rclone do.** One folder that is always refused would then stop deletions for good. Syncthing decides per file, as here.
- **Load the rest and report nothing.** A reader could not tell an old row from a current one.

## Consequences

- The stream does not declare `listsEveryRow`, so a destination never loads it again by itself to fit a new shape (elt ADR 0052).
- A user who does not want the error excludes the folder.

## Confirmation

A prototype through a real pipeline into SQLite (2026-12-22): with one folder unreadable, its rows stayed, a file deleted beside it lost its row, a new file of another folder loaded, and the run named the folder. When the folder was readable again, the next run deleted the one file that was gone from it.

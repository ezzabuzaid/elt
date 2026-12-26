# Code copied between packages

Code that another package also has, as the Rule of Three asks. Make each fix in both places, and name both files in the commit.

## The count of the change events of a folder

`src/watched-folder.ts` keeps the same knowledge as `packages/sdks/apple/mail/src/mail-version.ts`: a recursive `fs.watch` whose events are counted into the value of a gauge, opened again after it failed, and refused after the dispose. The two were written apart. A third place extracts it (backlog #9681).

- Here, the folder is read through a `TargetGauge` (`src/folder-presence.ts`): one that goes away reads as `undefined`, and one that comes back gets a new watcher. Mail finds its version folder first, and also reads the version of its index.
- Here, the first check after a watcher opens counts as a change (ADR 0001). Mail needs no such change: its first read also opens the index, and macOS watches by then. One Mail store missed none of 45 edits, on a Mac at rest and while another source opened its watch (backlog #9680, closed).

## The flag of an iCloud file that is not on this Mac

`src/icloud-files.ts` knows the same facts as `packages/sdks/apple/books/src/icloud-files.ts`: macOS marks a placeholder with `SF_DATALESS`, the `stat` of Node does not show it, and a read or a listing of a placeholder downloads it. A third place extracts it (backlog #9687).

- Here, `/usr/bin/find` answers for the entries of up to 256 folders at once. Books asks `/usr/bin/stat` for the flags of a few dozen items.

## Which folder is at a path

`folderIdentity` of `src/folder-identity.ts`, `stat` of `src/folder.ts`, `#device` and `#assertSameFolder` of `src/listing.ts`, `src/folder-state.ts`, and `src/disks.ts` keep the same knowledge as `folderIdentity` of `src/folder-identity.ts`, and `atOneMoment` of `LinkedFileSystem` and `rootIdentity`, `attachedFolders` and `#attached` of `DiskWalk` in `src/linked-file-system.ts` in `packages/sdks/parquet/files`, and `src/folder-state.ts` in `packages/sources/parquet/files`, which has the other half, the compare with the last pass. Together they are one copy of the code here. The knowledge is this: a folder is opened before its listing is trusted, and its identity is its inode and its birth time, so that an empty folder in the place of the last one is not a folder whose files were deleted. Each folder below on another device than the one that holds it has its own identity, so that a disk that goes away takes no rows with it (ADR 0003). `openLinuxMounts` of `src/disks.test.ts` is copied there too. A third place extracts it (backlog #10232).

- Here, each error of the open is an unavailable folder. The SDK takes only `ENOENT`, `ENOTDIR`, `ELOOP`, `EACCES` and `EPERM` for one, and passes every other error unchanged.
- Here, the listing has the state of the last pass and compares the identities itself, and `src/disks.ts` decides which vanished files a disk hides. The SDK gives the identities with each listing, and the source that reads them compares them with those of the last pass, in `src/folder-state.ts` in `packages/sources/parquet/files`.
- Here, a listing follows no link. The SDK does, so a folder that a link leads to has an identity too, and each entry says whether a link or another device attaches it: a link that is gone was deleted.
- Here, a refused folder below, a name that is not UTF-8 and a disk that comes or goes during the pass leave the rest of the pass to go on. In the SDK, each fails the listing, a name that is not UTF-8 only when a glob goes into it or could match it.

## The years that a date-time can have

`firstTime` and `lastTime` of `src/files-stream.ts` keep the same knowledge as `first` and `last` of `src/fields/time-text.ts` in `packages/sources/parquet/files`, which are a copy of them: the date-time format of elt has the years 0000 to 9999. Nothing differs in the bounds. A third place extracts it.

- Here, a file with a time outside them is an unread entry. There, a value outside them is an error that names its file, row and column.

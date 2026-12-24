# Code copied between packages

Code that another package also has, as the Rule of Three asks. Make each fix in both places, and name both files in the commit.

## The count of the change events of a folder

`src/watched-folder.ts` keeps the same knowledge as `packages/sdks/apple/mail/src/mail-version.ts`: a recursive `fs.watch` whose events are counted into the value of a gauge, opened again after it failed, and refused after the dispose. The two were written apart. A third place extracts it (backlog #9681).

- Here, a folder that goes away reads as unavailable, and one that comes back gets a new watcher. Mail finds its version folder first, and also reads the version of its index.
- Here, the first check after a watcher opens counts as a change (ADR 0001). Mail needs no such change: its first read also opens the index, and macOS watches by then. One Mail store missed none of 45 edits, on a Mac at rest and while another source opened its watch (backlog #9680, closed).

## The flag of an iCloud file that is not on this Mac

`src/icloud-files.ts` knows the same facts as `packages/sdks/apple/books/src/icloud-files.ts`: macOS marks a placeholder with `SF_DATALESS`, the `stat` of Node does not show it, and a read or a listing of a placeholder downloads it. A third place extracts it (backlog #9687).

- Here, `/usr/bin/find` answers for the entries of up to 256 folders at once. Books asks `/usr/bin/stat` for the flags of a few dozen items.

## Which folder is at a path

`folderIdentity` of `src/folder-identity.ts`, `stat` of `src/folder.ts` and `#assertSameFolder` of `src/listing.ts` keep the same knowledge as `list` and `#identity` of `packages/sdks/parquet/files/src/parquet-folder.ts`, which is a copy of them: a folder is opened before its listing is trusted, and its identity is its inode and its birth time, so that an empty folder in the place of the last one is not a folder whose files were deleted (ADR 0003). A third place extracts it (backlog #10232).

- Here, each error of the open is an unavailable folder. The SDK takes only `ENOENT`, `ENOTDIR`, `EACCES` and `EPERM` for one, and passes every other error unchanged.
- Here, the listing has the state of the last pass and compares the identity itself. The SDK gives the identity with each listing, and the source that reads it compares.

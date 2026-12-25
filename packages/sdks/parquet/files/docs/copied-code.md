# Code copied between packages

Code that another package also has, as the Rule of Three asks. Make each fix in every place that its section lists, and name those files in the commits.

## Which folder is at a path

Before a listing is trusted, the folder is opened, so that a missing or refused one is an error and not a folder with no files. Its identity is its inode and its birth time, so that an empty folder in the place of the last one, such as the mount point of a disk that is not mounted, is not a folder whose files were deleted. The identity is read again after the listing, so that a folder that goes away meanwhile is an error too.

A disk below the folder can go away without it. Each folder below that is on another device than the one that holds it has its own identity, by its path, so that its files are not taken for deleted either.

It is in two places:

- `list` of `src/parquet-folder.ts`, `folderIdentity` of `src/folder-identity.ts`, and `rootIdentity`, `attachedFolders` and `#attached` of `src/linked-file-system.ts` in this package, a copy of the one in source-local-directory
- `folderIdentity` of `src/folder-identity.ts`, `stat` of `src/folder.ts`, `#device` and `#assertSameFolder` of `src/listing.ts`, and `src/disks.ts` in `packages/sources/local/directory`

The tests of both mount real disks in a user namespace: `openMounts` of `src/disks.test.ts` in this package is a copy of `openLinuxMounts` of the file of that name there. There, `disk()` gives a promise, because the macOS side of that file tries `hdiutil create` again when the system holds the new device; this copy has no macOS side, so its `disk()` gives the disk at once.

A third place extracts it (backlog #10232).

What differs here:

- Only the codes `ENOENT`, `ENOTDIR`, `ELOOP`, `EACCES` and `EPERM` are an unavailable folder, and every other error passes unchanged. There, each error of the open is one.
- The identities are a part of the listing. The source that reads them compares them with those of the last pass, since an SDK keeps no state. There, the listing has the state of the last pass and compares them itself, and `src/disks.ts` decides which vanished files a disk hides.
- A folder that a link leads to has an identity too, also on the same device: this package follows links, and the empty mount point of a disk that is away is on the device of its parent. Each entry says whether a link or another device attaches the folder: a link that is gone was deleted, and a folder on another device that is gone can be a disk that is not mounted. There, a listing follows no link, so each of its entries is a device.
- A folder that was on a disk at the start of the listing and is not at its end fails the listing, and so does the reverse. There, the pass goes on and `src/disks.ts` asks again for each vanished file.
- A folder below the root that the system refuses fails the listing, since it has no way to say that a part was not read. There, it is an unread entry.
- A name that is not UTF-8 fails the listing for the same reason, but only when a glob goes into the folder or the link, or could match the file. There, each such name is an unread entry.
- A folder that the system still shows, but whose listing gives `ENOENT`, has no files. There, it is an unread entry, which was run only with a stand-in for that answer.
- The tests run on Linux only. There, they mount disk images on macOS too.

## A store that is away is a value of its gauge

elt stops the reads of a gauge that fails for a reason that only the user can fix ([ADR 0020 of elt](../../../../elt/docs/adr/0020-a-source-gives-its-change-signals-and-a-failed-signal-fails-only-its-streams.md)). So a gauge whose store is away gives the value `'unavailable'` and does not fail: the value changes when the store goes away, and again when it is back. Only the error or the codes that say so give it, and every other error passes unchanged.

It is in four places:

- `read` of `src/parquet-folder-version.ts` in this package, a copy of the one in source-local-directory
- `#presence` of `src/folder.ts` in `packages/sources/local/directory`
- `read` of `src/app-files-version.ts` in `packages/sdks/macos/app-database`
- `Closed` and `Opened` of `src/app-database-version.ts` in `packages/sdks/macos/app-database`

What differs is how each store says that it is away: this one by `ParquetFolderUnavailableError`, which is also for a folder that is there and cannot be read whole, such as one with a link that leads to nothing.

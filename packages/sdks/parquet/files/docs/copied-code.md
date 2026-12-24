# Code copied between packages

Code that another package also has, as the Rule of Three asks. Make each fix in every place that its section lists, and name those files in the commits.

## Which folder is at a path

Before a listing is trusted, the folder is opened, so that a missing or refused one is an error and not a folder with no files. Its identity is its inode and its birth time, so that an empty folder in the place of the last one, such as the mount point of a disk that is not mounted, is not a folder whose files were deleted. The identity is read again after the listing, so that a folder that goes away meanwhile is an error too. It is in two places:

- `list` and `#identity` of `src/parquet-folder.ts` in this package, a copy of the one in source-local-directory
- `folderIdentity` of `src/folder-identity.ts`, `stat` of `src/folder.ts` and `#assertSameFolder` of `src/listing.ts` in `packages/sources/local/directory`

A third place extracts it.

What differs here:

- Only the codes `ENOENT`, `ENOTDIR`, `EACCES` and `EPERM` are an unavailable folder, and every other error passes unchanged. There, each error of the open is one.
- The identity is a part of the listing. The source that reads it compares it with that of the last pass, since an SDK keeps no state. There, the listing has the state of the last pass and compares it itself.

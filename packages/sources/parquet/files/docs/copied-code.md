# Code copied between packages

Code that another package also has, as the Rule of Three asks. Make each fix in every place that its section lists, and name those files in the commits.

## Whether files are away with their disk

`src/folder-state.ts` keeps the same knowledge as `src/folder-state.ts`, `#assertSameFolder` of `src/listing.ts` and `src/disks.ts` in `packages/sources/local/directory`: a STATE saves which folder had the files that the pass read. When the pass finds its files in the folder itself, and no manifest names them, a folder that is another one now, with no files in it, is a disk that went away and not files that were deleted.

It is one copy together with `packages/sdks/parquet/files`, which has the other half, the identities of a listing (`docs/copied-code.md` there). So the knowledge is in two places. A third place extracts it (backlog #10232).

What differs here:

- Only a scan is compared with the last state. For a manifest, the base saves the state and compares nothing: a listed file that is away fails the listing with `MissingListedFileError`. There, no manifest names the files.
- A folder that is away fails the whole read, since a stream that declares `listsEveryRow` takes each row that a pass does not list for deleted. There, only the rows of that disk stay unread, and the rest of the pass goes on.
- A link has an identity too, since the SDK follows links. A link that is gone was deleted, and its files with it. There, a listing follows no link.
- The state names a folder below the root only when files are in it now, and says whether files were in the root itself. There, it keeps the last identity while a folder has no files.
- An empty folder in the place of the root is refused also when all the last files were behind links, which go away with the root. There, a listing follows no link.
- A copy fails until it is cleared when the last pass loaded files of a disk that is mounted below the root, and no new glob goes into its folder: the listing does not say whether the globs reach that folder. When the disk is mounted and a new glob goes into its folder but matches nothing, or when the folder is behind a link that no new glob goes into, its rows are deleted, if the globs still match another file. There, `reachesFile` of `src/file-selection.ts` answers that.

## The years that a date-time can have

`first` and `last` of `src/fields/time-text.ts` are a copy of `firstTime` and `lastTime` of `src/files-stream.ts` in `packages/sources/local/directory`: the date-time format of elt has the years 0000 to 9999. Nothing differs in the bounds. Here, a time outside them is an error that names the value, and there its file is an unread entry. The ledger of that package names this copy too. A third place extracts it.

import {
  type ParquetFolder,
  ParquetFolderUnavailableError,
  type ParquetListing,
} from '@eltjs/sdk-parquet-files';

// A folder below the root that can go away without it, and had files.
type LoadedFolder = {
  readonly path: string;
  readonly by: 'link' | 'device';
  readonly identity: string;
};

// What a STATE saves beside the snapshot: which folders had the files that the
// pass read. A disk that is not mounted looks as if its files were deleted. elt
// saves no state for a full refresh, so only an incremental copy can tell.
type FolderState = {
  // The identity of the root.
  readonly root: string;
  // Whether a file was in the root and in none of the folders below that can go
  // away without it.
  readonly filesInRoot: boolean;
  readonly attached: readonly LoadedFolder[];
};

export function folderState({
  identity,
  attachedFolders,
  files,
}: ParquetListing): FolderState {
  const attached = [...attachedFolders].map(([path, { by, identity: at }]) => ({
    path,
    by,
    identity: at,
  }));
  return {
    root: identity,
    filesInRoot: files.some(
      (file) => !attached.some(({ path }) => isBelow(file.path, path)),
    ),
    attached: attached.filter(({ path }) => holdsFiles(files, path)),
  };
}

// Throws for a listing with no file, when no STATE says whether files were there
// before: they can be away with their disk.
export function refuseEmpty(
  { root, globs }: ParquetFolder,
  stream: string,
  { files }: ParquetListing,
): void {
  if (files.length === 0)
    throw new ParquetFolderUnavailableError(
      root,
      `no file in it matched the globs ${JSON.stringify(globs)} of the stream ${JSON.stringify(stream)}. Check the globs, and that the disk of the folder is mounted`,
    );
}

// Throws when files of the last pass can be away with their disk.
export function refuseReplaced(
  { root }: ParquetFolder,
  last: FolderState,
  { identity, attachedFolders, files }: ParquetListing,
  now: FolderState,
): void {
  const unavailable = (folder: string) =>
    new ParquetFolderUnavailableError(
      root,
      `${folder} had files that the last pass loaded, and is gone or is another folder with no files now. Bring it back, or clear the copy when its files are gone for good`,
    );
  // The links of a root go away with it, so with no file at all it does not
  // matter whether its last files were behind them.
  const emptied =
    (last.filesInRoot && !now.filesInRoot) ||
    (last.attached.length > 0 && files.length === 0);
  if (last.root !== identity && emptied) throw unavailable('the folder itself');
  const away = last.attached.filter(
    ({ path, identity: at }) =>
      !holdsFiles(files, path) && attachedFolders.get(path)?.identity !== at,
  );
  for (const { path, by } of away) {
    // One that is in another one went away with it.
    if (away.some((above) => isBelow(path, above.path))) continue;
    // A link that is not there any more was deleted, and its files with it.
    if (by === 'device' || attachedFolders.has(path))
      throw unavailable(JSON.stringify(path));
  }
}

function holdsFiles(files: ParquetListing['files'], folder: string): boolean {
  return files.some(({ path }) => isBelow(path, folder));
}

function isBelow(path: string, folder: string): boolean {
  return path.startsWith(`${folder}/`);
}

// null before the first STATE.
export function parseFolderState(state: unknown): FolderState | null {
  if (state === null) return null;
  if (
    typeof state === 'object' &&
    'root' in state &&
    typeof state.root === 'string' &&
    'filesInRoot' in state &&
    typeof state.filesInRoot === 'boolean' &&
    'attached' in state &&
    isLoadedFolders(state.attached)
  )
    return {
      root: state.root,
      filesInRoot: state.filesInRoot,
      attached: state.attached,
    };
  throw new TypeError('The saved state of a folder has no root and folders');
}

function isLoadedFolders(value: unknown): value is readonly LoadedFolder[] {
  return Array.isArray(value) && value.every(isLoadedFolder);
}

function isLoadedFolder(value: unknown): value is LoadedFolder {
  return (
    typeof value === 'object' &&
    value !== null &&
    'path' in value &&
    typeof value.path === 'string' &&
    'by' in value &&
    (value.by === 'link' || value.by === 'device') &&
    'identity' in value &&
    typeof value.identity === 'string'
  );
}

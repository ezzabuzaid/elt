// A disk that is mounted below a folder, by its path in the folder.
export type Disk = { readonly path: string; readonly identity: string };

// What a STATE saves of a folder beside the snapshot: which folder was at the
// path when the pass listed it, and which disks were below it (ADR 0003). The
// identity is null until a listing finds a file of the folder's own, one that
// is on no disk below it.
export type FolderState = {
  readonly identity: string | null;
  readonly disks: readonly Disk[];
};

// null before the first STATE.
export function parseFolderState(state: unknown): FolderState | null {
  if (state === null) return null;
  if (
    typeof state === 'object' &&
    'identity' in state &&
    (state.identity === null || typeof state.identity === 'string') &&
    'disks' in state &&
    isDisks(state.disks)
  )
    return { identity: state.identity, disks: state.disks };
  throw new TypeError('The saved state of a folder has no identity and disks');
}

function isDisks(value: unknown): value is readonly Disk[] {
  return Array.isArray(value) && value.every(isDisk);
}

function isDisk(value: unknown): value is Disk {
  return (
    typeof value === 'object' &&
    value !== null &&
    'path' in value &&
    typeof value.path === 'string' &&
    'identity' in value &&
    typeof value.identity === 'string'
  );
}

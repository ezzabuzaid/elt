// What a STATE saves of a folder beside the snapshot: which folder was at the
// path when the pass listed it (ADR 0003).
export type FolderState = { readonly inode: string };

// null before the first STATE.
export function parseFolderState(state: unknown): FolderState | null {
  if (state === null) return null;
  if (
    typeof state === 'object' &&
    'inode' in state &&
    typeof state.inode === 'string'
  )
    return { inode: state.inode };
  throw new TypeError('The saved state of a folder has no inode');
}

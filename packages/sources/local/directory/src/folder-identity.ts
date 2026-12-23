import type { BigIntStats } from 'node:fs';

// Which folder is at a path. A new folder can get the inode of a deleted one,
// and the roots of two disks can have one inode, so the birth time is beside
// it.
export function folderIdentity({ ino, birthtimeNs }: BigIntStats): string {
  return `${ino}:${birthtimeNs}`;
}

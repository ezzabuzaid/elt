import type { AttachedFolder } from '@eltjs/sdk-parquet-files';

import { DatasetListing } from './dataset-listing.ts';
import type { DatasetOrigin } from './dataset-origin.ts';

// The files of a folder that a program wrote. Only a scan of the folder says which
// ones there are, so a file that is not here can be deleted, or away with its
// disk. The two folders of the last listing and of this one tell which.
export class WrittenListing extends DatasetListing {
  // Which folder was at the root.
  readonly identity: string;
  // Each folder below the root that can go away without it, by its path, also one
  // that has no file now.
  readonly attachedFolders: ReadonlyMap<string, AttachedFolder>;

  constructor(
    {
      root,
      paths,
      identity,
      attachedFolders,
    }: Pick<WrittenListing, 'root' | 'paths' | 'identity' | 'attachedFolders'>,
    origin: DatasetOrigin,
  ) {
    super({ root, commit: undefined, paths, missing: [] }, origin);
    this.identity = identity;
    this.attachedFolders = attachedFolders;
  }
}

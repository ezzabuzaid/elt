import { isAbsolute, resolve, sep } from 'node:path';

// The root as one path for each spelling of it. Throws a TypeError for one that
// can be another folder than the one that its author meant.
export function absoluteRoot(root: string): string {
  if (!isAbsolute(root))
    throw new TypeError(
      `The folder ${JSON.stringify(root)} is not an absolute path`,
    );
  // The system goes up from where a link before it leads, and `resolve` from
  // where the link is.
  if (root.split(sep).includes('..'))
    throw new TypeError(
      `The folder ${JSON.stringify(root)} has a ".." part: write the path of the folder itself`,
    );
  return resolve(root);
}

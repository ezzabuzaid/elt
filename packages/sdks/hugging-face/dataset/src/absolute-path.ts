import { isAbsolute, resolve, sep } from 'node:path';

// Throws a TypeError for a relative path, and for one with a `..` part: the
// system goes up from where a link before it leads, and `resolve` from where the
// link is.
export function absolutePath(path: string): string {
  if (!isAbsolute(path) || path.split(sep).includes('..'))
    throw new TypeError(
      `The path ${JSON.stringify(path)} is not an absolute path with no ".." part`,
    );
  return resolve(path);
}

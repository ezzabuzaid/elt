import { dirname, matchesGlob } from 'node:path';

import { upward } from './upward.ts';

// The files that the options take, by their path in the folder.
export class FileSelection {
  readonly globs: readonly string[];
  readonly exclude: readonly string[];
  readonly #enters: readonly ((folder: string) => boolean)[];

  constructor(globs: readonly string[], exclude: readonly string[]) {
    this.globs = globs;
    this.exclude = exclude;
    this.#enters = globs.map(folderTest);
  }

  takesFile(path: string): boolean {
    return matchesAny(path, this.globs) && !matchesAny(path, this.exclude);
  }

  // Whether the options can take a file below the folder of path.
  entersFolder(path: string): boolean {
    return (
      this.#enters.some((enters) => enters(path)) &&
      !matchesAny(path, this.exclude)
    );
  }

  // Whether a listing comes to the file of path: it enters each folder above
  // the file, and takes it.
  reachesFile(path: string): boolean {
    return (
      this.takesFile(path) &&
      upward(dirname(path)).every((folder) => this.entersFolder(folder))
    );
  }
}

function matchesAny(path: string, globs: readonly string[]): boolean {
  return globs.some((glob) => matchesGlob(path, glob));
}

// Tells whether glob can take a file below a folder: below each one that a
// beginning of glob matches, cut at one of its slashes, and below each one
// that glob itself matches when it ends in **. A glob that cannot be cut so
// can take a file below any folder.
function folderTest(glob: string): (folder: string) => boolean {
  // matchesGlob reads a backslash as a slash on each system.
  const segments = glob.split(/[/\\]/);
  if (segments.includes('..') || hasSlashInGroup(glob)) return () => true;
  const cuts = segments.at(-1) === '**' ? segments.length : segments.length - 1;
  const beginnings = Array.from({ length: cuts }, (_, index) =>
    segments.slice(0, index + 1).join('/'),
  );
  return (folder) => matchesAny(folder, beginnings);
}

// Whether a group such as {a/b,c} holds a slash: a group is then left once
// every group with no slash is out.
function hasSlashInGroup(glob: string): boolean {
  const left = glob.replaceAll(/[{(][^{}()/\\]*[})]/g, '');
  return left === glob ? /[{(]/.test(glob) : hasSlashInGroup(left);
}

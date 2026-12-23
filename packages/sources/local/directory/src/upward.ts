import { dirname } from 'node:path';

// A path in the source's folder, then each folder above it, up to the
// source's folder itself, which it leaves out.
export function* upward(path: string): Generator<string> {
  for (let at = path; at !== '.'; at = dirname(at)) yield at;
}

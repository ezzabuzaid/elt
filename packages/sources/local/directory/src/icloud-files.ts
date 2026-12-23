import { execFile } from 'node:child_process';

import type { Availability } from './listing.ts';

// The files of macOS, which can keep a file or a folder only in iCloud and
// marks its placeholder with the flag SF_DATALESS. The stat of Node has no
// flags, so find reads them (ADR 0006).
export class ICloudFiles implements Availability {
  async away(
    folders: readonly string[],
    signal: AbortSignal | undefined,
  ): Promise<ReadonlySet<string>> {
    const { promise, resolve, reject } = Promise.withResolvers<Buffer>();
    execFile(
      '/usr/bin/find',
      [
        // The user can choose a folder through a symbolic link.
        '-H',
        ...folders,
        ...['-mindepth', '1', '-maxdepth', '1'],
        ...['-flags', '+dataless', '-print0'],
      ],
      { encoding: 'buffer', maxBuffer: Infinity, signal },
      (error, stdout) => {
        // The exit code is 1 when a folder is refused or went away. find
        // still prints the rest, and the listing meets that folder itself.
        if (error === null || error.code === 1) resolve(stdout);
        else reject(signal?.aborted === true ? signal.reason : error);
      },
    );
    const paths = (await promise).toString().split('\0');
    return new Set(paths.filter((path) => path !== ''));
  }
}

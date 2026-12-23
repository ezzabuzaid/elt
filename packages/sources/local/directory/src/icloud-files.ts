import { Command } from '@zukhruf/process';

import type { Availability } from './listing.ts';

// The files of macOS, which can keep a file or a folder only in iCloud and
// marks its placeholder with the flag SF_DATALESS. The stat of Node has no
// flags, so find reads them (ADR 0006).
export class ICloudFiles implements Availability {
  async away(
    folders: readonly string[],
    signal: AbortSignal | undefined,
  ): Promise<ReadonlySet<string>> {
    const find = new Command(
      '/usr/bin/find',
      [
        // The user can choose a folder through a symbolic link.
        '-H',
        ...folders,
        ...['-mindepth', '1', '-maxdepth', '1'],
        ...['-flags', '+dataless', '-print0'],
      ],
      { env: {}, clock: globalThis },
    );
    const { exitCode, stdout, stderr } = await find.run({ signal });
    // The exit code is 1 when a folder is refused or went away. find still
    // prints the rest, and the listing meets that folder itself.
    if (exitCode !== 0 && exitCode !== 1)
      throw new Error(`find could not look for iCloud files: ${stderr}`);
    return new Set(stdout.split('\0').filter((path) => path !== ''));
  }
}

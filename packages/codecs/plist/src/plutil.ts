import { buffer } from 'node:stream/consumers';

import { Command, ExitError } from '@zukhruf/process';

import { type PlistValue, parseBinaryPlist } from './plist.ts';

export async function readPlist(path: string): Promise<PlistValue> {
  // plutil reads any plist format (XML or binary) and rewrites it
  // as binary1, which parseBinaryPlist decodes with dates and data kept native.
  const command = new Command(
    '/usr/bin/plutil',
    ['-convert', 'binary1', '-o', '-', path],
    { name: 'plutil', env: {}, clock: globalThis },
  );
  await using plutil = await command.start({
    stdin: 'ignore',
    stdout: 'stream',
  });
  const bytes = await buffer(plutil.stdout);
  const end = await plutil.ended;
  if (end.exitCode !== 0)
    throw new ExitError(plutil.name, { ...end, stderr: plutil.stderrTail() });
  return parseBinaryPlist(bytes);
}

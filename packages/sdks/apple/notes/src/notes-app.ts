import { execFile as execFileCallback } from 'node:child_process';
import { promisify } from 'node:util';

import { appRunning } from '@eltjs/sdk-apple-launch-services';

const execFile = promisify(execFileCallback);
const bundle = 'com.apple.Notes';

// Only Notes.app syncs iCloud notes on the Mac; while it is closed the store
// holds its last synced state. Launching it hidden and in the background
// syncs without a window or taking focus. A running Notes is left as it is,
// since `open -j` would hide a window the user has open. An aborted signal
// starts nothing, and an abort during the launch stops `open`, so a stopping
// caller does not wait for the launch.
export async function launchNotesHidden(signal: AbortSignal): Promise<boolean> {
  signal.throwIfAborted();
  if (await notesRunning()) return false;
  await execFile('/usr/bin/open', ['-g', '-j', '-b', bundle], { signal });
  return true;
}

export function notesRunning(): Promise<boolean> {
  return appRunning(bundle);
}

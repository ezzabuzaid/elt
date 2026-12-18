import { appRunning } from '@eltjs/sdk-apple-launch-services';

const bundle = 'com.apple.Notes';

// Only Notes.app syncs iCloud notes on the Mac; while it is closed the store
// holds its last synced state.
export function notesRunning(): Promise<boolean> {
  return appRunning(bundle);
}

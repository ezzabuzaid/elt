import { App } from '@eltjs/sdk-apple-launch-services';

// Only Notes.app syncs iCloud notes on the Mac; while it is closed the store
// holds its last synced state.
export const notesApp = new App({ id: 'com.apple.Notes', name: 'Notes' });

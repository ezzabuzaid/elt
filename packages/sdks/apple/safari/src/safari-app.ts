import { App } from '@eltjs/sdk-apple-launch-services';

// Safari syncs history and cloud tabs from iCloud only while it runs; tab
// groups and bookmarks sync through helpers that run without it.
export const safariApp = new App({ id: 'com.apple.Safari', name: 'Safari' });

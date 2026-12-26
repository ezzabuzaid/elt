import { App } from '@eltjs/sdk-apple-launch-services';

// The app that keeps Mail's store, with its daemon.
export const mailApp = new App({ id: 'com.apple.mail', name: 'Mail' });

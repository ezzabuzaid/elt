import { App } from '@eltjs/sdk-apple-launch-services';

// Only Slack writes its store, and only while it runs.
export const slackApp = new App({
  id: 'com.tinyspeck.slackmacgap',
  name: 'Slack',
});

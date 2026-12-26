import { App } from '@eltjs/sdk-apple-launch-services';

// Only Teams writes its store, and only while it runs.
export const teamsApp = new App({
  id: 'com.microsoft.teams2',
  name: 'Microsoft Teams',
});

import { App } from '@eltjs/sdk-apple-launch-services';

// WhatsApp writes its chats and messages only while the app runs. Its
// notification extension, which runs while the app is closed, writes only
// LocalKeyValue.sqlite.
export const whatsappApp = new App({
  id: 'net.whatsapp.WhatsApp',
  name: 'WhatsApp',
});

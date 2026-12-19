import { homedir } from 'node:os';

import { Connection, Copy } from '@eltjs/elt';
import { PostgresDestination } from '@eltjs/elt-postgresql';
import { whatsappContainer } from '@eltjs/sdk-whatsapp-desktop';
import { WhatsAppDesktopSource } from '@eltjs/source-whatsapp-desktop/whatsapp-desktop-source';

import { warehouseUrl } from '../warehouse.ts';

const source = new WhatsAppDesktopSource({
  container: whatsappContainer(homedir()),
});
const destination = new PostgresDestination({ url: warehouseUrl });

export default new Connection({
  name: 'whatsapp',
  source,
  destination,
  // The personal chats, with who the people in them are.
  steps: [
    new Copy(source.chats, destination.table('whatsapp_chats'), {
      id: 'whatsapp:chats',
      syncMode: 'incremental',
      destinationSyncMode: 'append_dedup',
    }),
    new Copy(source.messages, destination.table('whatsapp_messages'), {
      id: 'whatsapp:messages',
      syncMode: 'incremental',
      destinationSyncMode: 'append_dedup',
    }),
    new Copy(
      source.messageReactions,
      destination.table('whatsapp_message_reactions'),
      {
        id: 'whatsapp:messageReactions',
        syncMode: 'incremental',
        destinationSyncMode: 'append_dedup',
      },
    ),
    new Copy(source.users, destination.table('whatsapp_users'), {
      id: 'whatsapp:users',
      syncMode: 'incremental',
      destinationSyncMode: 'append_dedup',
    }),
    new Copy(source.contacts, destination.table('whatsapp_contacts'), {
      id: 'whatsapp:contacts',
      syncMode: 'incremental',
      destinationSyncMode: 'append_dedup',
    }),
    new Copy(source.pushNames, destination.table('whatsapp_push_names'), {
      id: 'whatsapp:pushNames',
      syncMode: 'incremental',
      destinationSyncMode: 'append_dedup',
    }),
  ],
});

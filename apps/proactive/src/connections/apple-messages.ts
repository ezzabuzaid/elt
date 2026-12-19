import { homedir } from 'node:os';

import { Connection, Copy } from '@eltjs/elt';
import { PostgresDestination } from '@eltjs/elt-postgresql';
import { chatDatabasePath } from '@eltjs/sdk-apple-messages';
import { AppleMessagesSource } from '@eltjs/source-apple-messages/apple-messages-source';

import { warehouseUrl } from '../warehouse.ts';

// macOS grants Full Disk Access, which chat.db needs, to the terminal that
// runs proactive.
const source = new AppleMessagesSource({
  path: chatDatabasePath(homedir()),
  home: homedir(),
});
const destination = new PostgresDestination({ url: warehouseUrl });

export default new Connection({
  name: 'apple-messages',
  source,
  destination,
  steps: [
    new Copy(source.chats, destination.table('messages_chats'), {
      id: 'messages:chats',
      syncMode: 'incremental',
      destinationSyncMode: 'append_dedup',
    }),
    new Copy(source.handles, destination.table('messages_handles'), {
      id: 'messages:handles',
      syncMode: 'incremental',
      destinationSyncMode: 'append_dedup',
    }),
    new Copy(source.chatLookups, destination.table('messages_chat_lookups'), {
      id: 'messages:chatLookups',
      syncMode: 'incremental',
      destinationSyncMode: 'append_dedup',
    }),
    new Copy(source.chatServices, destination.table('messages_chat_services'), {
      id: 'messages:chatServices',
      syncMode: 'incremental',
      destinationSyncMode: 'append_dedup',
    }),
    new Copy(source.chatHandles, destination.table('messages_chat_handles'), {
      id: 'messages:chatHandles',
      syncMode: 'incremental',
      destinationSyncMode: 'append_dedup',
    }),
    new Copy(source.messages, destination.table('messages_messages'), {
      id: 'messages:messages',
      syncMode: 'incremental',
      destinationSyncMode: 'append_dedup',
    }),
    new Copy(source.chatMessages, destination.table('messages_chat_messages'), {
      id: 'messages:chatMessages',
      syncMode: 'incremental',
      destinationSyncMode: 'append_dedup',
    }),
    new Copy(source.linkPreviews, destination.table('messages_link_previews'), {
      id: 'messages:linkPreviews',
      syncMode: 'incremental',
      destinationSyncMode: 'append_dedup',
    }),
    new Copy(source.messageEdits, destination.table('messages_message_edits'), {
      id: 'messages:messageEdits',
      syncMode: 'incremental',
      destinationSyncMode: 'append_dedup',
    }),
    new Copy(
      source.recoverableMessages,
      destination.table('messages_recoverable_messages'),
      {
        id: 'messages:recoverableMessages',
        syncMode: 'incremental',
        destinationSyncMode: 'append_dedup',
      },
    ),
    new Copy(
      source.recoverableMessageParts,
      destination.table('messages_recoverable_message_parts'),
      {
        id: 'messages:recoverableMessageParts',
        syncMode: 'incremental',
        destinationSyncMode: 'append_dedup',
      },
    ),
    new Copy(source.attachments, destination.table('messages_attachments'), {
      id: 'messages:attachments',
      syncMode: 'incremental',
      destinationSyncMode: 'append_dedup',
    }),
    new Copy(
      source.messageAttachments,
      destination.table('messages_message_attachments'),
      {
        id: 'messages:messageAttachments',
        syncMode: 'incremental',
        destinationSyncMode: 'append_dedup',
      },
    ),
  ],
});

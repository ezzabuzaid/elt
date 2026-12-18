import { homedir } from 'node:os';

import { Connection } from '@eltjs/elt';
import { PostgresDestination } from '@eltjs/elt-postgresql';
import { chatDatabasePath } from '@eltjs/sdk-apple-messages';
import { AppleMessagesSource } from '@eltjs/source-apple-messages/apple-messages-source';

import { warehouseUrl } from '../warehouse.ts';
import { martsCopy } from './marts-copy.ts';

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
    source.chats,
    source.handles,
    source.chatLookups,
    source.chatServices,
    source.chatHandles,
    source.messages,
    source.chatMessages,
    source.linkPreviews,
    source.messageEdits,
    source.recoverableMessages,
    source.recoverableMessageParts,
    source.attachments,
    source.messageAttachments,
  ].map(martsCopy(destination, 'messages')),
});

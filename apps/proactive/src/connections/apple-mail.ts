import { homedir } from 'node:os';

import { Connection, Copy } from '@eltjs/elt';
import { PostgresDestination } from '@eltjs/elt-postgresql';
import { AccountsStore, accountsStorePath } from '@eltjs/sdk-apple-accounts';
import { mailDirectory } from '@eltjs/sdk-apple-mail';
import { AppleMailSource } from '@eltjs/source-apple-mail/apple-mail-source';

import { warehouseUrl } from '../warehouse.ts';

const source = new AppleMailSource({
  path: mailDirectory(homedir()),
  accounts: new AccountsStore(accountsStorePath(homedir())),
});
const destination = new PostgresDestination({ url: warehouseUrl });

export default new Connection({
  name: 'apple-mail',
  source,
  destination,
  steps: [
    new Copy(source.messages, destination.table('mail_messages'), {
      id: 'mail:messages',
      syncMode: 'incremental',
      destinationSyncMode: 'append_dedup',
    }),
    new Copy(source.addresses, destination.table('mail_addresses'), {
      id: 'mail:addresses',
      syncMode: 'incremental',
      destinationSyncMode: 'append_dedup',
    }),
    new Copy(source.subjects, destination.table('mail_subjects'), {
      id: 'mail:subjects',
      syncMode: 'incremental',
      destinationSyncMode: 'append_dedup',
    }),
    new Copy(source.messageParts, destination.table('mail_message_parts'), {
      id: 'mail:messageParts',
      syncMode: 'incremental',
      destinationSyncMode: 'append_dedup',
    }),
    new Copy(
      source.messageGlobalData,
      destination.table('mail_message_global_data'),
      {
        id: 'mail:messageGlobalData',
        syncMode: 'incremental',
        destinationSyncMode: 'append_dedup',
      },
    ),
    new Copy(
      source.conversationMessages,
      destination.table('mail_conversation_messages'),
      {
        id: 'mail:conversationMessages',
        syncMode: 'incremental',
        destinationSyncMode: 'append_dedup',
      },
    ),
  ],
});

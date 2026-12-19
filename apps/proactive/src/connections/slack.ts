import { homedir } from 'node:os';

import { Connection, Copy } from '@eltjs/elt';
import { PostgresDestination } from '@eltjs/elt-postgresql';
import { slackDesktopDirectory } from '@eltjs/sdk-slack-desktop';
import { SlackDesktopSource } from '@eltjs/source-slack-desktop/slack-desktop-source';

import { warehouseUrl } from '../warehouse.ts';

const source = new SlackDesktopSource({
  directory: slackDesktopDirectory(homedir()),
});
const destination = new PostgresDestination({ url: warehouseUrl });

export default new Connection({
  name: 'slack',
  source,
  destination,
  steps: [
    new Copy(source.messages, destination.table('slack_messages'), {
      id: 'slack:messages',
      syncMode: 'incremental',
      destinationSyncMode: 'append_dedup',
    }),
    new Copy(source.threadReplies, destination.table('slack_thread_replies'), {
      id: 'slack:threadReplies',
      syncMode: 'incremental',
      destinationSyncMode: 'append_dedup',
    }),
  ],
});

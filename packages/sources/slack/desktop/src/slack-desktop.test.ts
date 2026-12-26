import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import {
  chmod,
  mkdir,
  readFile,
  readdir,
  rm,
  utimes,
  writeFile,
} from 'node:fs/promises';
import { homedir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';

import { createClock } from '@sinonjs/fake-timers';
import { SemaphoreSlim } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { open } from '@zukhruf/sqlite-open';
import { Client, FullDiskAccess } from '@zukhruf/tcc';
import { waitFor } from '@zukhruf/testing/async';

import {
  BlinkHostObject,
  type IndexedDBWrite,
  IndexedDBWriter,
} from '@eltjs/codec-chromium-indexeddb/testing';
import {
  Connection,
  Copy,
  type CopyResult,
  LocalFiles,
  Pipeline,
  type PipelineClock,
  PipelineError,
  type Stream,
  type Target,
} from '@eltjs/elt';
import {
  SQLiteColumns,
  SQLiteDestination,
  SQLiteSyncHistory,
  warehouse,
} from '@eltjs/elt-sqlite';
import {
  SlackDesktopFormatError,
  SlackDesktopStore,
  StoreUnavailableError,
  slackDesktopDirectory,
} from '@eltjs/sdk-slack-desktop';

import { SlackDesktopSource } from './slack-desktop-source.ts';

// The destination, with the warehouse declaration applied to its file, as a
// host applies it before the first load.
function withWarehouse(destination: SQLiteDestination): SQLiteDestination {
  using database = open(destination.path);
  warehouse.apply(database, { rows: 'keep' });
  return destination;
}

// The remedy that a denied store gives: the Full Disk Access sentence of
// @zukhruf/tcc for the client that macOS charges this test process to.
const fullDiskAccess = new FullDiskAccess().remedy(
  Client.responsibleFor(process.pid),
);

type ClientRecord = {
  readonly team: string;
  readonly user: string;
  readonly state: unknown;
  readonly form?: IndexedDBWrite['form'];
  readonly version?: number;
};

// The Slack app keeps each signed-in workspace's client state in Chromium's
// IndexedDB for app.slack.com, in a blob file unless a test says otherwise.
const indexedDBPath = 'IndexedDB/https_app.slack.com_0.indexeddb.leveldb';

const saved = ({
  team,
  user,
  state,
  form = 'blob',
  version,
}: ClientRecord): IndexedDBWrite => ({
  database: 'reduxPersistence',
  objectStore: 'reduxPersistenceStore',
  key: `persist:slack-client-${team}-${user}`,
  value: state,
  form,
  ...(version === undefined ? {} : { version }),
});

const dropped = (client: ClientRecord): IndexedDBWrite => ({
  ...saved(client),
  value: null,
});

// Writes the Slack app's store under home, as the app leaves it after saving
// these clients: in a log, or compacted into a table with later writes in the
// log.
class SlackStore {
  readonly directory: string;
  readonly #indexedDB: IndexedDBWriter;

  constructor(home: string) {
    this.directory = join(
      home,
      'Library/Containers/com.tinyspeck.slackmacgap/Data/Library/Application Support/Slack',
    );
    this.#indexedDB = new IndexedDBWriter(join(this.directory, indexedDBPath));
  }

  // The app saving these clients and dropping these records, all in its log.
  async save(
    clients: readonly ClientRecord[],
    drops: readonly ClientRecord[] = [],
  ): Promise<void> {
    await this.#indexedDB.save([...clients.map(saved), ...drops.map(dropped)]);
  }

  // The app's web client having made these writes, all in its log.
  async write(records: readonly IndexedDBWrite[]): Promise<void> {
    await this.#indexedDB.save(records);
  }

  // The app having compacted these clients into a table, with the records
  // tableDropped deletes kept there as newer deletions, then saving later
  // writes, and dropping records, in a new log.
  async compact(
    compacted: readonly ClientRecord[],
    later: readonly ClientRecord[],
    drops: readonly ClientRecord[] = [],
    tableDropped: readonly ClientRecord[] = [],
  ): Promise<void> {
    await this.#indexedDB.compact(
      [...compacted.map(saved), ...tableDropped.map(dropped)],
      [...later.map(saved), ...drops.map(dropped)],
    );
  }

  // The app's main process recording these downloads by workspace, as it
  // keeps them in storage/root-state.json beside the rest of its own state.
  async download(
    downloads: Readonly<Record<string, readonly DownloadFixture[]>>,
  ): Promise<void> {
    await this.rootState(
      JSON.stringify({
        appTeams: { lastActiveTeamId: 'T1' },
        bookmarks: [],
        diagnostics: { hasRunDiagnostics: false },
        downloads: Object.fromEntries(
          Object.entries(downloads).map(([team, list]) => [
            team,
            Object.fromEntries(
              list.map(({ id, path, state = 'completed', progress = 1 }) => [
                id,
                {
                  id,
                  teamId: team,
                  url: `https://files.slack.com/files-pri/${team}-${id}/download/report.pdf`,
                  userId: 'U1',
                  appVersion: '4.52.171',
                  downloadState: state,
                  startTime: 1790000000123,
                  progress,
                  downloadPath: path,
                  ...(state === 'completed' ? { endTime: 1790000004567 } : {}),
                },
              ]),
            ),
          ]),
        ),
        settings: { releaseChannel: 'prod' },
        teams: {},
        _persist: { version: 1, rehydrated: true },
      }),
    );
  }

  async rootState(contents: string): Promise<void> {
    await mkdir(join(this.directory, 'storage'), { recursive: true });
    await writeFile(join(this.directory, 'storage/root-state.json'), contents);
  }
}

type DownloadFixture = {
  readonly id: string;
  readonly path: string;
  readonly state?: 'completed' | 'progressing';
  readonly progress?: number;
};

type MessageFixture = {
  readonly ts: string;
  readonly user?: string;
  readonly text?: string;
  readonly subtype?: string;
  readonly edited?: { readonly user: string; readonly ts: string };
  readonly reactions?: readonly {
    readonly name: string;
    readonly users: readonly string[];
    readonly count: number;
  }[];
  readonly attachments?: readonly Record<string, unknown>[];
  // The thread it replies in, as a reply's thread_ts.
  readonly reply?: string;
  readonly gone?: true;
  readonly thread?: {
    readonly replies: number;
    readonly users: readonly string[];
    readonly latest: string;
  };
  // The files it shares, by ID, as the client keeps them.
  readonly files?: readonly string[];
  // Who pinned it in its channel and when, in seconds, as the message keeps.
  readonly pinned?: { readonly by: string; readonly at: number };
  // Saved for later, as the message keeps it.
  readonly saved?: {
    readonly state: string;
    readonly todoState: string;
    readonly archived: boolean;
  };
};

type FileFixture = {
  readonly id: string;
  readonly name: string;
  readonly mode: 'hosted' | 'snippet' | 'list';
  // Where it was shared: a public channel and the sharing message's ts.
  readonly shared?: readonly (readonly [string, string])[];
  // A snippet's whole text.
  readonly content?: string;
};

type ListFixture = {
  readonly id: string;
  readonly records: readonly {
    readonly id: string;
    readonly position: string;
    readonly name: string;
  }[];
};

type ChannelFixture = {
  readonly id: string;
  readonly name: string;
  readonly kind?: 'public' | 'private' | 'im' | 'mpim';
  readonly members?: readonly string[];
  readonly topic?: unknown;
  // The pins the client loaded with the channel's pin list, each with the
  // pinned message as it was then.
  readonly pinnedItems?: readonly {
    readonly ts: string;
    readonly by: string;
    readonly at: number;
  }[];
};

type MemberFixture = {
  readonly id: string;
  readonly name: string;
  readonly realName: string;
  readonly gone?: true;
};

const created = 1767963142;

// A client's state as the Slack app persists it: Slack's own slice and field
// names, collections keyed by id, messages by channel and ts, and the history
// ranges the client holds. UI slices the reader ignores sit beside them.
function clientState({
  team,
  user,
  channels,
  members,
  messages = {},
  held = {},
  sections = [],
  files = [],
  lists = [],
  pins = {},
  pinsLoading = {},
  userGroups = {},
}: {
  team: { readonly id: string; readonly name: string; readonly plan?: string };
  user: string;
  channels: readonly ChannelFixture[];
  members: readonly MemberFixture[];
  messages?: Readonly<Record<string, readonly MessageFixture[]>>;
  held?: Readonly<Record<string, readonly (readonly [string, string])[]>>;
  sections?: readonly {
    readonly id: string;
    readonly name: string;
    readonly channels: readonly string[];
  }[];
  files?: readonly FileFixture[];
  lists?: readonly ListFixture[];
  // The ts of each pinned message, by channel, and whether the client
  // loaded each channel's pin list.
  pins?: Readonly<Record<string, readonly string[]>>;
  pinsLoading?: Readonly<Record<string, 'loaded' | 'loading'>>;
  // Whether the signed-in user is in each user group the client checked.
  userGroups?: Readonly<Record<string, boolean>>;
}) {
  const reactionKey = (channel: string, ts: string) =>
    `message-${ts}-${channel}`;
  return {
    selfTeamIds: {
      teamId: team.id,
      internalWorkspaceIds: [team.id],
      defaultWorkspaceId: team.id,
    },
    teams: {
      [team.id]: {
        id: team.id,
        name: team.name,
        domain: team.name.toLowerCase(),
        url: `https://${team.name.toLowerCase()}.slack.com/`,
        email_domain: '',
        plan: team.plan ?? '',
        date_created: created,
        icon: {
          image_230: `https://avatars.slack-edge.com/${team.id}_230.png`,
        },
      },
    },
    channels: Object.fromEntries(
      channels.map(
        ({
          id,
          name,
          kind = 'public',
          members: channelMembers,
          topic,
          pinnedItems,
        }) => [
          id,
          {
            id,
            name,
            is_channel: kind === 'public' || kind === 'private',
            is_im: kind === 'im',
            is_mpim: kind === 'mpim',
            is_private: kind !== 'public',
            is_archived: false,
            is_general: id === 'C1',
            is_member: true,
            created,
            creator: user,
            updated: 1781864461637,
            topic: topic ?? { value: '', creator: '', last_set: 0 },
            purpose: {
              value: `About ${name}`,
              creator: user,
              last_set: created,
            },
            previous_names: [],
            ...(kind === 'im' ? { user: channelMembers?.[0] } : {}),
            ...(kind === 'mpim' ? { members: channelMembers } : {}),
            ...(pinnedItems
              ? {
                  pinned_items: pinnedItems.map(({ ts, by, at }) => ({
                    type: 'message',
                    created: at,
                    created_by: by,
                    channel: id,
                    message: {
                      user: user,
                      type: 'message',
                      ts,
                      client_msg_id: `client-${ts}`,
                      text: 'pinned',
                      team: team.id,
                      blocks: [],
                      pinned_to: [id],
                    },
                  })),
                }
              : {}),
            scroll_top: 120,
            unreads: [],
          },
        ],
      ),
    ),
    members: Object.fromEntries(
      members.map(({ id, name, realName, gone }) => [
        id,
        gone
          ? { id, isNonExistent: true }
          : {
              id,
              team_id: team.id,
              name,
              real_name: realName,
              deleted: false,
              tz: 'Europe/London',
              is_bot: false,
              is_self: id === user,
              updated: 1772116148,
              profile: {
                real_name: realName,
                display_name: name,
                email: `${name}@example.com`,
                image_192: `https://avatars.slack-edge.com/${id}_192.png`,
                status_text: '',
                status_emoji: '',
                status_expiration: 0,
              },
            },
      ]),
    ),
    bots: {
      B1: {
        id: 'B1',
        name: 'deploys',
        app_id: 'A1',
        deleted: false,
        updated: created,
      },
    },
    apps: {
      A1: {
        id: 'A1',
        name: 'Deploys',
        desc: 'Ships builds',
        is_installed: true,
      },
    },
    messages: Object.fromEntries(
      Object.entries(messages).map(([channel, list]) => [
        channel,
        Object.fromEntries(
          list.map(
            ({
              ts,
              user: author = user,
              text = '',
              subtype,
              edited,
              attachments,
              files: fileIds,
              reply,
              gone,
              thread,
              pinned,
              saved,
            }) => [
              ts,
              gone
                ? { channel, ts, id: ts, isNonExistent: true }
                : {
                    type: 'message',
                    ts,
                    channel,
                    user: author,
                    text,
                    client_msg_id: `client-${ts}`,
                    _rxn_key: reactionKey(channel, ts),
                    __meta__: { lastUpdatedTs: ts },
                    blocks: [{ type: 'rich_text', block_id: ts, elements: [] }],
                    ...(subtype === undefined ? {} : { subtype }),
                    ...(edited ? { edited } : {}),
                    ...(attachments ? { attachments } : {}),
                    ...(fileIds ? { files: fileIds } : {}),
                    ...(reply === undefined
                      ? {}
                      : { _hidden_reply: true, thread_ts: reply }),
                    ...(pinned
                      ? {
                          pinned_to: [channel],
                          pinned_info: {
                            pinned_by: pinned.by,
                            pinned_ts: pinned.at,
                          },
                        }
                      : {}),
                    ...(saved
                      ? {
                          saved: {
                            is_archived: saved.archived,
                            state: saved.state,
                            todo_state: saved.todoState,
                          },
                        }
                      : {}),
                    ...(thread
                      ? {
                          thread_ts: ts,
                          reply_count: thread.replies,
                          reply_users: thread.users,
                          latest_reply: thread.latest,
                        }
                      : {}),
                  },
            ],
          ),
        ),
      ]),
    ),
    reactions: Object.fromEntries(
      Object.entries(messages).flatMap(([channel, list]) =>
        list.flatMap(({ ts, reactions }) =>
          reactions === undefined
            ? []
            : [
                [
                  reactionKey(channel, ts),
                  reactions.map((reaction) => ({
                    ...reaction,
                    baseName: reaction.name,
                  })),
                ],
              ],
        ),
      ),
    ),
    channelHistory: Object.fromEntries(
      Object.entries(held).map(([channel, ranges]) => [
        channel,
        {
          reachedStart: false,
          reachedEnd: true,
          // A conversation the client opened and holds nothing of has one
          // slice with no ends, as the app saved D-conversations on 2026-10-09.
          slices:
            ranges.length === 0
              ? [{ timestamps: [] }]
              : ranges.map(([start, end]) => ({
                  start,
                  end,
                  timestamps: (messages[channel] ?? [])
                    .filter(
                      ({ ts, reply }) =>
                        reply === undefined && ts >= start && ts <= end,
                    )
                    .map(({ ts }) => ts),
                })),
        },
      ]),
    ),
    files: Object.fromEntries(
      files.map(({ id, name, mode, shared = [], content }) => [
        id,
        {
          id,
          name,
          title: name,
          mode,
          filetype: mode === 'list' ? 'list' : 'markdown',
          mimetype: 'text/markdown',
          pretty_type: mode === 'list' ? 'List' : 'Markdown (raw)',
          size: 37,
          user,
          created: created,
          timestamp: created,
          is_external: false,
          is_public: true,
          is_deleted: false,
          is_tombstoned: false,
          url_private: `https://files.slack.com/files-pri/${team.id}-${id}/${name}`,
          permalink: `https://${team.name.toLowerCase()}.slack.com/files/${user}/${id}/${name}`,
          ...(mode === 'snippet' ? { preview: 'line one', lines: 2 } : {}),
          ...(content === undefined ? {} : { content }),
          ...(mode === 'list'
            ? {
                list_metadata: {
                  schema: [{ id: 'Col1', name: 'Task', type: 'text' }],
                },
              }
            : {}),
          shares: {
            public: Object.fromEntries(
              shared.map(([channel, ts]) => [
                channel,
                [{ ts, share_user_id: user, source: 'UNKNOWN' }],
              ]),
            ),
          },
          comments: [],
          localUpdated: 1790000000000,
        },
      ]),
    ),
    lists: {
      listsById: Object.fromEntries(
        lists.map(({ id, records }) => [
          id,
          {
            records: Object.fromEntries(
              records.map(({ id: record, position, name }) => [
                `${id}-${record}`,
                {
                  id: record,
                  fields: { id: record, name, Col1: name },
                  dateCreated: created,
                  createdBy: user,
                  threadTs: '1790000000.000900',
                  position,
                  parentRecordId: '',
                  updatedTimestamp: '1790000100',
                  updatedBy: user,
                  isArchived: false,
                },
              ]),
            ),
            parentRecordsById: {},
          },
        ]),
      ),
      clock: { _milliseconds: 1, _counter: 0, _node: 'node' },
    },
    channelCursors: Object.fromEntries(
      channels.map(({ id }) => [id, '1790000000.000100']),
    ),
    channelLatests: Object.fromEntries(
      channels.map(({ id }) => [id, '0000000000.000000']),
    ),
    channelSections: {
      channelSectionById: {},
      orderedChannelSectionList: sections.map(({ id, name }, index) => ({
        id,
        type: 'standard',
        name,
        emoji: '',
        nextChannelSectionId: sections[index + 1]?.id ?? null,
      })),
      channelIdsByChannelSectionId: Object.fromEntries(
        sections.map(({ id, channels: ids }) => [id, ids]),
      ),
    },
    pins: {
      pinsByChannel: Object.fromEntries(
        Object.entries(pins).map(([channel, list]) => [
          channel,
          list.map((ts) => ({ type: 'message', channel, ts })),
        ]),
      ),
      loadingStateByChannel: pinsLoading,
      popoverScrollTop: { channelId: null, value: null },
    },
    threadSub: {
      [`C2-1790000000.000200`]: {
        id: 'C2-1790000000.000200',
        subscribed: true,
        lastRead: '1790000000.000300',
      },
    },
    // The client keeps no group itself, only its checks of the user's
    // membership, as Delivery Associates' record held on 2026-10-09.
    userGroups: {},
    adminUserGroups: { userGroupsListReducer: { adminUserGroupsList: [] } },
    hasFetchedInitialAdminUserGroups: false,
    userGroupMembership: Object.fromEntries(
      Object.entries(userGroups).map(([id, isMember]) => [id, { isMember }]),
    ),
    userPrefs: { time24: true, tz: 'Europe/London' },
    teamPrefs: { [team.id]: { display_real_names: false } },
    view: { 'v2::main::home::sidebar': { scroll: 3 } },
    experiments: { agents_in_dm_sidebar: { group: 'on' } },
  };
}

const january = { id: 'T1', name: 'January' };
const self = { id: 'U1', name: 'ezz', realName: 'Ezz Abuzaid' };
const sara = { id: 'U2', name: 'sara', realName: 'Sara Haddad' };
const omar = { id: 'U3', name: 'omar', realName: 'Omar Said' };
const general = { id: 'C1', name: 'general' };
const random = { id: 'C2', name: 'random' };

// A workspace with two channels, a direct message and a group direct message,
// and messages in the channels' held history.
function januaryClient(
  overrides: Partial<Parameters<typeof clientState>[0]> = {},
): ClientRecord {
  return {
    team: january.id,
    user: self.id,
    state: clientState({
      team: january,
      user: self.id,
      channels: [
        general,
        random,
        { id: 'D1', name: 'U2', kind: 'im', members: ['U2'] },
        {
          id: 'G1',
          name: 'mpdm-ezz--sara--omar-1',
          kind: 'mpim',
          members: ['U1', 'U2', 'U3'],
        },
      ],
      members: [self, sara, omar],
      messages: {
        C1: [
          { ts: '1790000000.000100', text: 'welcome' },
          { ts: '1790000000.000200', user: 'U2', text: 'hi' },
          { ts: '1790000000.000300', text: 'agenda' },
        ],
      },
      held: { C1: [['1790000000.000100', '1790000000.000300']] },
      ...overrides,
    }),
  };
}

function rows(path: string, sql: string) {
  using db = open(path, { readOnly: true });
  return db
    .prepare(sql)
    .all()
    .map((row) => ({ ...row }));
}

async function pipeline(
  source: SlackDesktopSource,
  directory: string,
  clock: PipelineClock,
  signal: AbortSignal,
) {
  const destination = withWarehouse(
    new SQLiteDestination({
      path: join(directory, 'out.sqlite'),
    }),
  );
  const { streams } = await source.discover({ signal });
  return new Pipeline({
    clock,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name: 'test',
        source,
        destination,
        steps: streams.map(
          (stream: Stream) =>
            new Copy(stream, destination.table(stream.name), {
              id: stream.name,
              syncMode: 'incremental',
              destinationSyncMode: 'append_dedup',
            }),
        ),
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
}

const counts = (results: readonly CopyResult<Target>[]) =>
  Object.fromEntries(
    results.map(({ copy, count, deleted }) => [
      copy.from.name,
      { count, deleted },
    ]),
  );

const nothing = { count: 0, deleted: 0 };
const unchanged = Object.fromEntries(
  [
    'workspaces',
    'channels',
    'channelMembers',
    'members',
    'bots',
    'apps',
    'messages',
    'threadReplies',
    'messageAttachments',
    'messageReactions',
    'messageFiles',
    'pins',
    'files',
    'fileShares',
    'listRecords',
    'channelSections',
    'channelSectionChannels',
    'threadSubscriptions',
    'preferences',
    'userGroupMemberships',
    'downloads',
  ].map((name) => [name, nothing]),
);

async function scratch() {
  const dir = await new TemporaryFiles().directory('slack-desktop-');
  return {
    dir,
    store: new SlackStore(dir.path),
    out: join(dir.path, 'out.sqlite'),
  };
}

// Each kind of failure a run's copies reported, once.
function failureTypes(error: {
  readonly results: readonly {
    readonly failures: readonly { readonly failureType: string }[];
  }[];
}): string[] {
  return [
    ...new Set(
      error.results.flatMap(({ failures }) =>
        failures.map(({ failureType }) => failureType),
      ),
    ),
  ];
}

test('every stream loads what the Slack app keeps, ts exact and sent times to the microsecond', async (t) => {
  const { dir, store, out } = await scratch();
  await using _ = dir;
  await store.save([
    januaryClient({
      members: [
        self,
        sara,
        omar,
        { id: 'U9', name: '', realName: '', gone: true },
      ],
      messages: {
        C1: [
          {
            ts: '1790000000.000100',
            text: 'see <https://example.com|the plan>',
            edited: { user: 'U1', ts: '1790000005.000000' },
            reactions: [{ name: 'thumbsup', users: ['U2', 'U3'], count: 2 }],
            attachments: [
              {
                id: '1',
                fallback: 'the plan',
                from_url: 'https://example.com',
                is_msg_unfurl: false,
              },
            ],
            thread: { replies: 2, users: ['U2'], latest: '1790000009.000001' },
            files: ['F1'],
            saved: {
              state: 'in_progress',
              todoState: 'saved',
              archived: false,
            },
          },
          {
            ts: '1790000000.000200',
            user: 'U2',
            text: 'hi',
            subtype: 'thread_broadcast',
            pinned: { by: 'U3', at: 1790000100 },
          },
          {
            ts: '1790000001.000001',
            text: 'a reply',
            reply: '1790000000.000100',
          },
          { ts: '1790000000.000250', gone: true },
        ],
      },
      sections: [{ id: 'S1', name: 'Projects', channels: ['C2', 'C1'] }],
      // C1's pin list, loaded with a message the app holds no more of, and a
      // pin of a held message; C2's pin of a message the app does not hold,
      // with no list loaded.
      channels: [
        {
          ...general,
          pinnedItems: [{ ts: '1789000000.000100', by: 'U2', at: 1789000500 }],
        },
        random,
        { id: 'D1', name: 'U2', kind: 'im', members: ['U2'] },
        {
          id: 'G1',
          name: 'mpdm-ezz--sara--omar-1',
          kind: 'mpim',
          members: ['U1', 'U2', 'U3'],
        },
      ],
      pins: {
        C1: ['1789000000.000100', '1790000000.000200'],
        C2: ['1790000000.000700'],
      },
      pinsLoading: { C1: 'loaded' },
      userGroups: { S0G1: true, S0G2: false },
      files: [
        {
          id: 'F1',
          name: 'notes.md',
          mode: 'snippet',
          shared: [['C1', '1790000000.000100']],
          content: 'line one\nline two',
        },
        { id: 'L1', name: 'Launch', mode: 'list' },
      ],
      lists: [
        {
          id: 'L1',
          records: [{ id: 'Rec1', position: '1790000050', name: 'Ship it' }],
        },
      ],
    }),
  ]);
  await store.download({
    T1: [{ id: 'F1', path: join(dir.path, 'notes.md') }],
  });
  const run = await pipeline(
    new SlackDesktopSource({ directory: store.directory }),
    dir.path,
    globalThis,
    t.signal,
  );

  const results = counts(await run.run());

  assert.deepEqual(results, {
    workspaces: { count: 1, deleted: 0 },
    channels: { count: 4, deleted: 0 },
    channelMembers: { count: 3, deleted: 0 },
    members: { count: 3, deleted: 0 },
    bots: { count: 1, deleted: 0 },
    apps: { count: 1, deleted: 0 },
    messages: { count: 2, deleted: 0 },
    threadReplies: { count: 1, deleted: 0 },
    messageAttachments: { count: 1, deleted: 0 },
    messageReactions: { count: 1, deleted: 0 },
    messageFiles: { count: 1, deleted: 0 },
    pins: { count: 3, deleted: 0 },
    files: { count: 2, deleted: 0 },
    fileShares: { count: 1, deleted: 0 },
    listRecords: { count: 1, deleted: 0 },
    channelSections: { count: 1, deleted: 0 },
    channelSectionChannels: { count: 2, deleted: 0 },
    threadSubscriptions: { count: 1, deleted: 0 },
    preferences: { count: 3, deleted: 0 },
    userGroupMemberships: { count: 2, deleted: 0 },
    downloads: { count: 1, deleted: 0 },
  });
  assert.deepEqual(
    rows(
      out,
      'SELECT id, name, domain, url, emailDomain, plan, createdAt, iconUrl, userId FROM workspaces',
    ),
    [
      {
        id: 'T1',
        name: 'January',
        domain: 'january',
        url: 'https://january.slack.com/',
        emailDomain: null,
        plan: null,
        createdAt: '2026-01-09T12:52:22.000Z',
        iconUrl: 'https://avatars.slack-edge.com/T1_230.png',
        userId: 'U1',
      },
    ],
  );
  assert.deepEqual(
    rows(
      out,
      'SELECT id, kind, imUserId, name, purpose, purposeSetAt, lastReadTs, latestTs FROM channels ORDER BY id',
    ),
    [
      {
        id: 'C1',
        kind: 'public',
        imUserId: null,
        name: 'general',
        purpose: 'About general',
        purposeSetAt: '2026-01-09T12:52:22.000Z',
        lastReadTs: '1790000000.000100',
        latestTs: null,
      },
      {
        id: 'C2',
        kind: 'public',
        imUserId: null,
        name: 'random',
        purpose: 'About random',
        purposeSetAt: '2026-01-09T12:52:22.000Z',
        lastReadTs: '1790000000.000100',
        latestTs: null,
      },
      {
        id: 'D1',
        kind: 'im',
        imUserId: 'U2',
        name: 'U2',
        purpose: 'About U2',
        purposeSetAt: '2026-01-09T12:52:22.000Z',
        lastReadTs: '1790000000.000100',
        latestTs: null,
      },
      {
        id: 'G1',
        kind: 'mpim',
        imUserId: null,
        name: 'mpdm-ezz--sara--omar-1',
        purpose: 'About mpdm-ezz--sara--omar-1',
        purposeSetAt: '2026-01-09T12:52:22.000Z',
        lastReadTs: '1790000000.000100',
        latestTs: null,
      },
    ],
  );
  assert.deepEqual(
    rows(
      out,
      'SELECT channelId, position, memberId FROM channelMembers ORDER BY position',
    ),
    [
      { channelId: 'G1', position: 0, memberId: 'U1' },
      { channelId: 'G1', position: 1, memberId: 'U2' },
      { channelId: 'G1', position: 2, memberId: 'U3' },
    ],
  );
  assert.deepEqual(
    rows(out, 'SELECT id, realName, email, isSelf FROM members ORDER BY id'),
    [
      {
        id: 'U1',
        realName: 'Ezz Abuzaid',
        email: 'ezz@example.com',
        isSelf: 1,
      },
      {
        id: 'U2',
        realName: 'Sara Haddad',
        email: 'sara@example.com',
        isSelf: 0,
      },
      { id: 'U3', realName: 'Omar Said', email: 'omar@example.com', isSelf: 0 },
    ],
  );
  assert.deepEqual(
    rows(
      out,
      'SELECT ts, sentAt, userId, text, subtype, threadTs, replyCount, replyUserIds, latestReplyTs, editedBy, editedTs, blocks FROM messages ORDER BY ts',
    ),
    [
      {
        ts: '1790000000.000100',
        sentAt: '2026-09-21T14:13:20.000100Z',
        userId: 'U1',
        text: 'see <https://example.com|the plan>',
        subtype: null,
        threadTs: '1790000000.000100',
        replyCount: 2,
        replyUserIds: '["U2"]',
        latestReplyTs: '1790000009.000001',
        editedBy: 'U1',
        editedTs: '1790000005.000000',
        blocks:
          '[{"type":"rich_text","block_id":"1790000000.000100","elements":[]}]',
      },
      {
        ts: '1790000000.000200',
        sentAt: '2026-09-21T14:13:20.000200Z',
        userId: 'U2',
        text: 'hi',
        subtype: 'thread_broadcast',
        threadTs: null,
        replyCount: null,
        replyUserIds: '[]',
        latestReplyTs: null,
        editedBy: null,
        editedTs: null,
        blocks:
          '[{"type":"rich_text","block_id":"1790000000.000200","elements":[]}]',
      },
    ],
  );
  assert.deepEqual(
    rows(
      out,
      'SELECT ts, savedState, savedTodoState, isSavedArchived FROM messages ORDER BY ts',
    ),
    [
      {
        ts: '1790000000.000100',
        savedState: 'in_progress',
        savedTodoState: 'saved',
        isSavedArchived: 0,
      },
      {
        ts: '1790000000.000200',
        savedState: null,
        savedTodoState: null,
        isSavedArchived: null,
      },
    ],
  );
  assert.deepEqual(
    rows(
      out,
      'SELECT channelId, ts, type, pinnedBy, pinnedAt FROM pins ORDER BY channelId, ts',
    ),
    [
      {
        channelId: 'C1',
        ts: '1789000000.000100',
        type: 'message',
        pinnedBy: 'U2',
        pinnedAt: '2026-09-10T00:35:00.000Z',
      },
      {
        channelId: 'C1',
        ts: '1790000000.000200',
        type: 'message',
        pinnedBy: 'U3',
        pinnedAt: '2026-09-21T14:15:00.000Z',
      },
      {
        channelId: 'C2',
        ts: '1790000000.000700',
        type: 'message',
        pinnedBy: null,
        pinnedAt: null,
      },
    ],
  );
  assert.deepEqual(
    rows(out, 'SELECT channelId, ts, threadTs, text FROM threadReplies'),
    [
      {
        channelId: 'C1',
        ts: '1790000001.000001',
        threadTs: '1790000000.000100',
        text: 'a reply',
      },
    ],
  );
  assert.deepEqual(
    rows(
      out,
      'SELECT messageTs, position, attachmentId, fallback, fromUrl, isMessageUnfurl FROM messageAttachments',
    ),
    [
      {
        messageTs: '1790000000.000100',
        position: 0,
        attachmentId: '1',
        fallback: 'the plan',
        fromUrl: 'https://example.com',
        isMessageUnfurl: 0,
      },
    ],
  );
  assert.deepEqual(
    rows(
      out,
      'SELECT messageTs, name, baseName, count, userIds FROM messageReactions',
    ),
    [
      {
        messageTs: '1790000000.000100',
        name: 'thumbsup',
        baseName: 'thumbsup',
        count: 2,
        userIds: '["U2","U3"]',
      },
    ],
  );
  assert.deepEqual(
    rows(
      out,
      'SELECT id, name, mode, filetype, size, userId, createdAt, preview, content, lines, urlPrivate, listMetadata FROM files ORDER BY id',
    ),
    [
      {
        id: 'F1',
        name: 'notes.md',
        mode: 'snippet',
        filetype: 'markdown',
        size: 37,
        userId: 'U1',
        createdAt: '2026-01-09T12:52:22.000Z',
        preview: 'line one',
        content: 'line one\nline two',
        lines: 2,
        urlPrivate: 'https://files.slack.com/files-pri/T1-F1/notes.md',
        listMetadata: null,
      },
      {
        id: 'L1',
        name: 'Launch',
        mode: 'list',
        filetype: 'list',
        size: 37,
        userId: 'U1',
        createdAt: '2026-01-09T12:52:22.000Z',
        preview: null,
        content: null,
        lines: null,
        urlPrivate: 'https://files.slack.com/files-pri/T1-L1/Launch',
        listMetadata: '{"schema":[{"id":"Col1","name":"Task","type":"text"}]}',
      },
    ],
  );
  assert.deepEqual(
    rows(
      out,
      'SELECT fileId, channelId, ts, isPrivate, sharedBy FROM fileShares',
    ),
    [
      {
        fileId: 'F1',
        channelId: 'C1',
        ts: '1790000000.000100',
        isPrivate: 0,
        sharedBy: 'U1',
      },
    ],
  );
  assert.deepEqual(
    rows(
      out,
      'SELECT channelId, messageTs, position, fileId FROM messageFiles',
    ),
    [
      {
        channelId: 'C1',
        messageTs: '1790000000.000100',
        position: 0,
        fileId: 'F1',
      },
    ],
  );
  assert.deepEqual(
    rows(
      out,
      'SELECT listId, id, position, createdAt, updatedAt, isArchived, fields FROM listRecords',
    ),
    [
      {
        listId: 'L1',
        id: 'Rec1',
        position: '1790000050',
        createdAt: '2026-01-09T12:52:22.000Z',
        updatedAt: '2026-09-21T14:15:00.000Z',
        isArchived: 0,
        fields: '{"id":"Rec1","name":"Ship it","Col1":"Ship it"}',
      },
    ],
  );
  assert.deepEqual(
    rows(
      out,
      'SELECT sectionId, channelId, position FROM channelSectionChannels ORDER BY position',
    ),
    [
      { sectionId: 'S1', channelId: 'C2', position: 0 },
      { sectionId: 'S1', channelId: 'C1', position: 1 },
    ],
  );
  assert.deepEqual(
    rows(
      out,
      'SELECT channelId, threadTs, isSubscribed, lastReadTs FROM threadSubscriptions',
    ),
    [
      {
        channelId: 'C2',
        threadTs: '1790000000.000200',
        isSubscribed: 1,
        lastReadTs: '1790000000.000300',
      },
    ],
  );
  assert.deepEqual(
    rows(
      out,
      'SELECT scope, name, value FROM preferences ORDER BY scope, name',
    ),
    [
      { scope: 'team', name: 'display_real_names', value: 'false' },
      { scope: 'user', name: 'time24', value: 'true' },
      { scope: 'user', name: 'tz', value: '"Europe/London"' },
    ],
  );
  assert.deepEqual(
    rows(
      out,
      'SELECT workspaceId, userGroupId, isMember FROM userGroupMemberships ORDER BY userGroupId',
    ),
    [
      { workspaceId: 'T1', userGroupId: 'S0G1', isMember: 1 },
      { workspaceId: 'T1', userGroupId: 'S0G2', isMember: 0 },
    ],
  );
  assert.deepEqual(
    rows(
      out,
      'SELECT workspaceId, fileId, url, userId, appVersion, state, progress, startedAt, endedAt, path FROM downloads',
    ),
    [
      {
        workspaceId: 'T1',
        fileId: 'F1',
        url: 'https://files.slack.com/files-pri/T1-F1/download/report.pdf',
        userId: 'U1',
        appVersion: '4.52.171',
        state: 'completed',
        progress: 1,
        startedAt: '2026-09-21T14:13:20.123Z',
        endedAt: '2026-09-21T14:13:24.567Z',
        path: join(dir.path, 'notes.md'),
      },
    ],
  );
});

test('an attachment’s ts is the shared message’s ts for a message unfurl, and otherwise the time of what it shows', async (t) => {
  // Arrange: the two shapes this Mac's Slack keeps. A link preview's ts is
  // an integer Unix time (Slack's legacy attachments reference); an unfurl's
  // is the ts of the message it shares.
  const { dir, store, out } = await scratch();
  await using _ = dir;
  await store.save([
    januaryClient({
      messages: {
        C1: [
          {
            ts: '1790000000.000100',
            text: 'two links',
            attachments: [
              {
                id: '1',
                from_url: 'https://example.com/post',
                original_url: 'https://example.com/post',
                service_name: 'Example',
                ts: 1789976400,
              },
              {
                id: '2',
                from_url:
                  'https://acme.slack.com/archives/C2/p1789990000000100',
                is_msg_unfurl: true,
                channel_id: 'C2',
                ts: '1789990000.000100',
              },
            ],
          },
        ],
      },
    }),
  ]);

  // Act
  await (
    await pipeline(
      new SlackDesktopSource({ directory: store.directory }),
      dir.path,
      globalThis,
      t.signal,
    )
  ).run();

  // Assert
  assert.deepEqual(
    rows(
      out,
      'SELECT position, sharedChannelId, sharedMessageTs, contentAt FROM messageAttachments ORDER BY position',
    ),
    [
      {
        position: 0,
        sharedChannelId: null,
        sharedMessageTs: null,
        contentAt: '2026-09-21T07:40:00.000Z',
      },
      {
        position: 1,
        sharedChannelId: 'C2',
        sharedMessageTs: '1789990000.000100',
        contentAt: null,
      },
    ],
  );
});

test('a member that a conversation’s member list repeats loads once for each place in the list', async (t) => {
  const { dir, store, out } = await scratch();
  await using _ = dir;
  await store.save([
    januaryClient({
      channels: [
        general,
        random,
        {
          id: 'G1',
          name: 'mpdm-ezz--sara-1',
          kind: 'mpim',
          members: ['U1', 'U2', 'U2'],
        },
      ],
    }),
  ]);

  await (
    await pipeline(
      new SlackDesktopSource({ directory: store.directory }),
      dir.path,
      globalThis,
      t.signal,
    )
  ).run();

  assert.deepEqual(
    rows(
      out,
      'SELECT memberId, count(*) AS n FROM channelMembers GROUP BY memberId ORDER BY memberId',
    ),
    [
      { memberId: 'U1', n: 1 },
      { memberId: 'U2', n: 2 },
    ],
  );
  assert.deepEqual(
    rows(
      out,
      'SELECT channelId, position, memberId FROM channelMembers ORDER BY position',
    ),
    [
      { channelId: 'G1', position: 0, memberId: 'U1' },
      { channelId: 'G1', position: 1, memberId: 'U2' },
      { channelId: 'G1', position: 2, memberId: 'U2' },
    ],
  );
});

test('a conversation that a sidebar section repeats loads once for each place in the section', async (t) => {
  const { dir, store, out } = await scratch();
  await using _ = dir;
  await store.save([
    januaryClient({
      sections: [{ id: 'S1', name: 'Projects', channels: ['C2', 'C1', 'C2'] }],
    }),
  ]);

  await (
    await pipeline(
      new SlackDesktopSource({ directory: store.directory }),
      dir.path,
      globalThis,
      t.signal,
    )
  ).run();

  assert.deepEqual(
    rows(
      out,
      'SELECT sectionId, position, channelId FROM channelSectionChannels ORDER BY position',
    ),
    [
      { sectionId: 'S1', position: 0, channelId: 'C2' },
      { sectionId: 'S1', position: 1, channelId: 'C1' },
      { sectionId: 'S1', position: 2, channelId: 'C2' },
    ],
  );
});

test('an emoji that a message’s reaction list repeats loads once for each place in the list', async (t) => {
  const { dir, store, out } = await scratch();
  await using _ = dir;
  await store.save([
    januaryClient({
      messages: {
        C1: [
          {
            ts: '1790000000.000100',
            reactions: [
              { name: 'eyes', users: ['U1'], count: 1 },
              { name: 'eyes', users: ['U2'], count: 1 },
            ],
          },
        ],
      },
    }),
  ]);

  await (
    await pipeline(
      new SlackDesktopSource({ directory: store.directory }),
      dir.path,
      globalThis,
      t.signal,
    )
  ).run();

  assert.deepEqual(
    rows(
      out,
      'SELECT messageTs, position, name, userIds FROM messageReactions ORDER BY position',
    ),
    [
      {
        messageTs: '1790000000.000100',
        position: 0,
        name: 'eyes',
        userIds: '["U1"]',
      },
      {
        messageTs: '1790000000.000100',
        position: 1,
        name: 'eyes',
        userIds: '["U2"]',
      },
    ],
  );
});

test('a message that a conversation’s pin list repeats loads once for each place in the list', async (t) => {
  const { dir, store, out } = await scratch();
  await using _ = dir;
  await store.save([
    januaryClient({
      pins: { C1: ['1790000000.000100', '1790000000.000100'] },
      pinsLoading: { C1: 'loaded' },
    }),
  ]);

  await (
    await pipeline(
      new SlackDesktopSource({ directory: store.directory }),
      dir.path,
      globalThis,
      t.signal,
    )
  ).run();

  assert.deepEqual(
    rows(out, 'SELECT channelId, position, ts FROM pins ORDER BY position'),
    [
      { channelId: 'C1', position: 0, ts: '1790000000.000100' },
      { channelId: 'C1', position: 1, ts: '1790000000.000100' },
    ],
  );
});

test('a share that a file’s share list repeats, or that both its private and public lists hold, loads once for each place', async (t) => {
  const { dir, store, out } = await scratch();
  await using _ = dir;
  const state = clientState({
    team: january,
    user: self.id,
    channels: [general],
    members: [self],
    files: [{ id: 'F1', name: 'notes.md', mode: 'hosted' }],
  });
  const share = { ts: '1790000000.000100', share_user_id: 'U1' };
  await store.save([
    {
      team: january.id,
      user: self.id,
      state: {
        ...state,
        files: {
          F1: {
            ...state.files.F1,
            shares: {
              private: { C1: [share] },
              public: { C1: [share, share] },
            },
          },
        },
      },
    },
  ]);

  await (
    await pipeline(
      new SlackDesktopSource({ directory: store.directory }),
      dir.path,
      globalThis,
      t.signal,
    )
  ).run();

  assert.deepEqual(
    rows(
      out,
      'SELECT fileId, isPrivate, channelId, position, ts FROM fileShares ORDER BY isPrivate DESC, position',
    ),
    [
      {
        fileId: 'F1',
        isPrivate: 1,
        channelId: 'C1',
        position: 0,
        ts: '1790000000.000100',
      },
      {
        fileId: 'F1',
        isPrivate: 0,
        channelId: 'C1',
        position: 0,
        ts: '1790000000.000100',
      },
      {
        fileId: 'F1',
        isPrivate: 0,
        channelId: 'C1',
        position: 1,
        ts: '1790000000.000100',
      },
    ],
  );
});

test('a section that the sidebar’s list repeats loads once for each place, and its conversations once, as the app keeps one list for its ID', async (t) => {
  const { dir, store, out } = await scratch();
  await using _ = dir;
  await store.save([
    januaryClient({
      sections: [
        { id: 'S1', name: 'Projects', channels: ['C1'] },
        { id: 'S1', name: 'Projects', channels: ['C1'] },
      ],
    }),
  ]);

  await (
    await pipeline(
      new SlackDesktopSource({ directory: store.directory }),
      dir.path,
      globalThis,
      t.signal,
    )
  ).run();

  assert.deepEqual(
    rows(out, 'SELECT position, id FROM channelSections ORDER BY position'),
    [
      { position: 0, id: 'S1' },
      { position: 1, id: 'S1' },
    ],
  );
  assert.deepEqual(
    rows(
      out,
      'SELECT sectionId, position, channelId FROM channelSectionChannels',
    ),
    [{ sectionId: 'S1', position: 0, channelId: 'C1' }],
  );
});

test('a message’s ts is the key the app keeps it under in its channel', async (t) => {
  const { dir, store, out } = await scratch();
  await using _ = dir;
  const state = clientState({
    team: january,
    user: self.id,
    channels: [general],
    members: [self],
    messages: { C1: [{ ts: '1790000000.000300', text: 'agenda' }] },
  });
  await store.save([
    {
      team: january.id,
      user: self.id,
      state: {
        ...state,
        messages: {
          C1: {
            ...state.messages.C1,
            '1790000000.000400': state.messages.C1?.['1790000000.000300'],
          },
        },
      },
    },
  ]);

  await (
    await pipeline(
      new SlackDesktopSource({ directory: store.directory }),
      dir.path,
      globalThis,
      t.signal,
    )
  ).run();

  assert.deepEqual(
    rows(
      out,
      "SELECT ts, sentAt FROM messages WHERE text = 'agenda' ORDER BY ts",
    ),
    [
      { ts: '1790000000.000300', sentAt: '2026-09-21T14:13:20.000300Z' },
      { ts: '1790000000.000400', sentAt: '2026-09-21T14:13:20.000400Z' },
    ],
  );
});

test('a message deleted inside history the app holds is deleted; one the app dropped from its cache stays', async (t) => {
  const { dir, store, out } = await scratch();
  await using _ = dir;
  const message = (ts: string) => ({ ts, text: `at ${ts}` });
  // .000100 (to be dropped) and .000500 (to be deleted) share F9.
  const sharing = (ts: string) => ({ ...message(ts), files: ['F9'] });
  // Two held ranges of C1 with a gap between them, and C2 and D1 held whole.
  await store.save([
    januaryClient({
      messages: {
        C1: [
          sharing('1790000000.000100'),
          ...[
            '1790000000.000200',
            '1790000000.000300',
            '1790000000.000400',
          ].map(message),
          sharing('1790000000.000500'),
          message('1790000000.000600'),
        ],
        C2: [message('1790000000.000700'), message('1790000000.000800')],
        D1: [message('1790000001.000100')],
        // A reply whose ts falls inside a held range of its channel.
        C3: [{ ts: '1790000000.000150', reply: '1790000000.000100' }],
      },
      files: [
        {
          id: 'F9',
          name: 'old.md',
          mode: 'hosted',
          shared: [['C2', '1790000000.000700']],
        },
      ],
      lists: [
        { id: 'L9', records: [{ id: 'Rec9', position: '1', name: 'Old row' }] },
      ],
      held: {
        C1: [
          ['1790000000.000100', '1790000000.000300'],
          ['1790000000.000500', '1790000000.000600'],
        ],
        C2: [['1790000000.000700', '1790000000.000800']],
        D1: [['1790000001.000100', '1790000001.000100']],
        C3: [['1790000000.000100', '1790000000.000200']],
      },
    }),
  ]);
  const run = await pipeline(
    new SlackDesktopSource({ directory: store.directory }),
    dir.path,
    globalThis,
    t.signal,
  );
  await run.run();

  // The app now holds C1 from .000200 to .000300 and from .000500 on: .000100
  // fell out of the held history (dropped), .000300 vanished at the edge of a
  // range it still holds and .000500 inside one (deleted), and .000400, in
  // the gap, and .000600 are the client's notes that the message no longer
  // exists (deleted). Of C2 the client holds an empty slice, which covers
  // none of its messages, so they stay, as does D1's message, whose
  // conversation has no history entry at all.
  await store.save([
    januaryClient({
      messages: {
        C1: [
          message('1790000000.000200'),
          { ts: '1790000000.000400', gone: true },
          { ts: '1790000000.000600', gone: true },
          message('1790000000.000900'),
        ],
      },
      held: {
        C1: [
          ['1790000000.000200', '1790000000.000300'],
          ['1790000000.000500', '1790000000.000900'],
        ],
        C2: [],
        C3: [['1790000000.000100', '1790000000.000200']],
      },
    }),
  ]);
  const second = counts(await run.run());

  assert.deepEqual(second.messages, { count: 1, deleted: 4 });
  // The app dropped F9 from its cache: the file and where it was shared stay.
  assert.deepEqual(
    [second.files, second.fileShares],
    [
      { count: 0, deleted: 0 },
      { count: 0, deleted: 0 },
    ],
  );
  assert.deepEqual(rows(out, 'SELECT id FROM files'), [{ id: 'F9' }]);
  // A message's files follow it: the dropped message keeps its share, the
  // deleted one loses it. A List row the app dropped stays.
  assert.deepEqual(second.messageFiles, { count: 0, deleted: 1 });
  assert.deepEqual(rows(out, 'SELECT messageTs, fileId FROM messageFiles'), [
    { messageTs: '1790000000.000100', fileId: 'F9' },
  ]);
  assert.deepEqual(second.listRecords, { count: 0, deleted: 0 });
  assert.deepEqual(rows(out, 'SELECT listId, id FROM listRecords'), [
    { listId: 'L9', id: 'Rec9' },
  ]);
  // A thread reply carries no range, so one the app drops stays.
  assert.deepEqual(second.threadReplies, { count: 0, deleted: 0 });
  assert.deepEqual(rows(out, 'SELECT channelId, ts FROM threadReplies'), [
    { channelId: 'C3', ts: '1790000000.000150' },
  ]);
  assert.deepEqual(
    rows(out, 'SELECT channelId, ts FROM messages ORDER BY channelId, ts'),
    [
      { channelId: 'C1', ts: '1790000000.000100' },
      { channelId: 'C1', ts: '1790000000.000200' },
      { channelId: 'C1', ts: '1790000000.000900' },
      { channelId: 'C2', ts: '1790000000.000700' },
      { channelId: 'C2', ts: '1790000000.000800' },
      { channelId: 'D1', ts: '1790000001.000100' },
    ],
  );
});

test('downloads stay after Slack clears its list, with the file’s bytes while it is where the app saved it', async () => {
  const { dir, store, out } = await scratch();
  await using _ = dir;
  const downloaded = join(dir.path, 'Downloads');
  await mkdir(downloaded);
  await writeFile(join(downloaded, 'report.pdf'), 'report bytes');
  await store.save([januaryClient()]);
  await store.download({
    T1: [
      { id: 'F1', path: join(downloaded, 'report.pdf') },
      // Moved or deleted since the app saved it.
      { id: 'F2', path: join(downloaded, 'moved.pdf') },
    ],
  });
  const source = new SlackDesktopSource({ directory: store.directory });
  const destination = withWarehouse(new SQLiteDestination({ path: out }));
  const files = new LocalFiles({ directory: join(dir.path, 'files') });
  const run = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name: 'test',
        source,
        destination,
        steps: [
          new Copy(
            source.downloads,
            destination.table('downloads', (c) => [
              ...SQLiteColumns.fromSchema(source.downloads.jsonSchema),
              c.text('ref').from(source.downloads.file.store(files)),
            ]),
            {
              id: 'downloads',
              syncMode: 'incremental',
              destinationSyncMode: 'append_dedup',
            },
          ),
        ],
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
  await run.run();

  await store.download({});
  const cleared = counts(await run.run());

  assert.deepEqual(cleared.downloads, nothing);
  assert.deepEqual(
    rows(out, 'SELECT fileId, ref FROM downloads ORDER BY fileId').map(
      ({ fileId, ref }) => ({
        fileId,
        bytes:
          ref === null
            ? null
            : readFileSync(join(files.directory, String(ref)), 'utf8'),
      }),
    ),
    [
      { fileId: 'F1', bytes: 'report bytes' },
      { fileId: 'F2', bytes: null },
    ],
  );
});

test('a pin removed where the app loaded the conversation’s pins is deleted; pins where it did not, or of a workspace it no longer keeps, stay', async (t) => {
  const { dir, store, out } = await scratch();
  await using _ = dir;
  await store.save([
    januaryClient({
      pins: {
        C1: ['1790000000.000100', '1790000000.000200'],
        C2: ['1790000000.000700'],
        D1: ['1790000001.000100'],
        G1: ['1790000002.000100'],
      },
      pinsLoading: { C1: 'loaded', C2: 'loaded', D1: 'loading' },
    }),
  ]);
  const run = await pipeline(
    new SlackDesktopSource({ directory: store.directory }),
    dir.path,
    globalThis,
    t.signal,
  );
  await run.run();

  // Both of C1's pins removed, leaving its list empty, as the app saved it on
  // 2026-10-09; D1's list, still loading, and G1's, never loaded, no longer
  // name theirs.
  await store.save([
    januaryClient({
      pins: { C1: [], C2: ['1790000000.000700'], D1: [] },
      pinsLoading: { C1: 'loaded', C2: 'loaded', D1: 'loading' },
    }),
  ]);
  const unpinned = counts(await run.run());
  await store.save([], [januaryClient()]);
  const signedOut = counts(await run.run());

  assert.deepEqual(unpinned.pins, { count: 0, deleted: 2 });
  assert.deepEqual(signedOut.pins, nothing);
  assert.deepEqual(
    rows(out, 'SELECT channelId, ts FROM pins ORDER BY channelId'),
    [
      { channelId: 'C2', ts: '1790000000.000700' },
      { channelId: 'D1', ts: '1790000001.000100' },
      { channelId: 'G1', ts: '1790000002.000100' },
    ],
  );
});

test('reactions follow their message: one removed from a held message is deleted, those of a dropped message stay', async (t) => {
  const { dir, store, out } = await scratch();
  await using _ = dir;
  const thumbs = { name: 'thumbsup', users: ['U2'], count: 1 };
  const eyes = { name: 'eyes', users: ['U3'], count: 1 };
  await store.save([
    januaryClient({
      messages: {
        C1: [
          { ts: '1790000000.000100', reactions: [thumbs, eyes] },
          { ts: '1790000000.000200', reactions: [thumbs] },
        ],
      },
      held: { C1: [['1790000000.000100', '1790000000.000200']] },
    }),
  ]);
  const run = await pipeline(
    new SlackDesktopSource({ directory: store.directory }),
    dir.path,
    globalThis,
    t.signal,
  );
  await run.run();

  await store.save([
    januaryClient({
      messages: {
        C1: [
          {
            ts: '1790000000.000200',
            reactions: [{ ...thumbs, users: ['U2', 'U1'], count: 2 }],
          },
        ],
      },
      held: { C1: [['1790000000.000200', '1790000000.000200']] },
    }),
  ]);
  const second = counts(await run.run());

  assert.deepEqual(second.messageReactions, { count: 1, deleted: 0 });
  assert.deepEqual(
    rows(
      out,
      'SELECT messageTs, name, count, userIds FROM messageReactions ORDER BY messageTs, name',
    ),
    [
      {
        messageTs: '1790000000.000100',
        name: 'eyes',
        count: 1,
        userIds: '["U3"]',
      },
      {
        messageTs: '1790000000.000100',
        name: 'thumbsup',
        count: 1,
        userIds: '["U2"]',
      },
      {
        messageTs: '1790000000.000200',
        name: 'thumbsup',
        count: 2,
        userIds: '["U2","U1"]',
      },
    ],
  );

  await store.save([
    januaryClient({
      messages: { C1: [{ ts: '1790000000.000200' }] },
      held: { C1: [['1790000000.000200', '1790000000.000200']] },
    }),
  ]);
  assert.deepEqual(counts(await run.run()).messageReactions, {
    count: 0,
    deleted: 1,
  });
});

test('a user group the app no longer records a check of stays, and a changed membership updates', async (t) => {
  const { dir, store, out } = await scratch();
  await using _ = dir;
  await store.save([
    januaryClient({ userGroups: { S0G1: true, S0G2: false } }),
  ]);
  const run = await pipeline(
    new SlackDesktopSource({ directory: store.directory }),
    dir.path,
    globalThis,
    t.signal,
  );
  await run.run();

  await store.save([januaryClient({ userGroups: { S0G2: true } })]);
  const second = counts(await run.run());

  assert.deepEqual(second.userGroupMemberships, { count: 1, deleted: 0 });
  assert.deepEqual(
    rows(
      out,
      'SELECT userGroupId, isMember FROM userGroupMemberships ORDER BY userGroupId',
    ),
    [
      { userGroupId: 'S0G1', isMember: 1 },
      { userGroupId: 'S0G2', isMember: 1 },
    ],
  );
});

test('an edited message updates its row in place', async (t) => {
  const { dir, store, out } = await scratch();
  await using _ = dir;
  await store.save([januaryClient()]);
  const run = await pipeline(
    new SlackDesktopSource({ directory: store.directory }),
    dir.path,
    globalThis,
    t.signal,
  );
  await run.run();

  await store.save([
    januaryClient({
      messages: {
        C1: [
          { ts: '1790000000.000100', text: 'welcome' },
          {
            ts: '1790000000.000200',
            user: 'U2',
            text: 'hi all',
            edited: { user: 'U2', ts: '1790000100.000000' },
          },
          { ts: '1790000000.000300', text: 'agenda' },
        ],
      },
    }),
  ]);
  const second = counts(await run.run());

  assert.deepEqual(second.messages, { count: 1, deleted: 0 });
  assert.deepEqual(
    rows(
      out,
      "SELECT text, editedBy, editedTs FROM messages WHERE ts = '1790000000.000200'",
    ),
    [{ text: 'hi all', editedBy: 'U2', editedTs: '1790000100.000000' }],
  );
});

test('a workspace the app no longer keeps keeps its rows while another syncs, and a new workspace loads', async (t) => {
  const { dir, store, out } = await scratch();
  await using _ = dir;
  const delivery = (messages: readonly MessageFixture[]): ClientRecord => ({
    team: 'T2',
    user: 'U7',
    state: clientState({
      team: { id: 'T2', name: 'Delivery', plan: 'plus' },
      user: 'U7',
      channels: [general],
      members: [{ id: 'U7', name: 'ezz', realName: 'Ezz Abuzaid' }],
      messages: { C1: messages },
      held: { C1: [['1790000000.000100', '1790000000.000900']] },
    }),
  });
  await store.save([januaryClient()]);
  const run = await pipeline(
    new SlackDesktopSource({ directory: store.directory }),
    dir.path,
    globalThis,
    t.signal,
  );
  await run.run();

  await store.save([januaryClient(), delivery([{ ts: '1790000000.000400' }])]);
  const joined = counts(await run.run());
  await store.save(
    [delivery([{ ts: '1790000000.000400' }, { ts: '1790000000.000500' }])],
    [januaryClient()],
  );
  const left = counts(await run.run());

  assert.deepEqual(
    [joined.workspaces, joined.messages],
    [
      { count: 1, deleted: 0 },
      { count: 1, deleted: 0 },
    ],
  );
  assert.equal(
    Object.values(left).reduce((sum, { deleted }) => sum + deleted, 0),
    0,
  );
  assert.deepEqual(left.messages, { count: 1, deleted: 0 });
  assert.deepEqual(
    rows(
      out,
      'SELECT workspaceId, count(*) AS messages FROM messages GROUP BY workspaceId',
    ),
    [
      { workspaceId: 'T1', messages: 3 },
      { workspaceId: 'T2', messages: 2 },
    ],
  );
  assert.deepEqual(rows(out, 'SELECT id, plan FROM workspaces ORDER BY id'), [
    { id: 'T1', plan: null },
    { id: 'T2', plan: 'plus' },
  ]);
});

test('a conversation the app stops listing is deleted and a renamed member updates', async (t) => {
  const { dir, store, out } = await scratch();
  await using _ = dir;
  await store.save([januaryClient()]);
  const run = await pipeline(
    new SlackDesktopSource({ directory: store.directory }),
    dir.path,
    globalThis,
    t.signal,
  );
  await run.run();

  await store.save([
    januaryClient({
      channels: [general, random],
      members: [self, { ...sara, realName: 'Sara Haddad-Khoury' }, omar],
    }),
  ]);
  const second = counts(await run.run());

  assert.deepEqual(
    [second.channels, second.channelMembers, second.members],
    [
      { count: 0, deleted: 2 },
      { count: 0, deleted: 3 },
      { count: 1, deleted: 0 },
    ],
  );
  assert.deepEqual(rows(out, 'SELECT id FROM channels ORDER BY id'), [
    { id: 'C1' },
    { id: 'C2' },
  ]);
  assert.deepEqual(rows(out, "SELECT realName FROM members WHERE id = 'U2'"), [
    { realName: 'Sara Haddad-Khoury' },
  ]);
});

test('a second run over a store the app saved again unchanged, under a new blob, writes nothing', async (t) => {
  const { dir, store } = await scratch();
  await using _ = dir;
  await store.save([januaryClient()]);
  const run = await pipeline(
    new SlackDesktopSource({ directory: store.directory }),
    dir.path,
    globalThis,
    t.signal,
  );
  await run.run();

  await store.save([januaryClient()]);

  assert.deepEqual(counts(await run.run()), unchanged);
});

test('a Blink object this reader does not read, in a database Slack does not import, takes no stream down', async (t) => {
  const { dir, store, out } = await scratch();
  await using _ = dir;
  // An ImageData's own bytes stand after its tag; no read reaches them.
  await store.write([
    saved(januaryClient()),
    {
      database: 'localforage',
      objectStore: 'keyvaluepairs',
      key: 'thumbnail',
      value: {
        thumbnail: new BlinkHostObject('#', Buffer.of(0x00, 0x01, 0x01, 0x04)),
      },
    },
  ]);
  const run = await pipeline(
    new SlackDesktopSource({ directory: store.directory }),
    dir.path,
    globalThis,
    t.signal,
  );

  await run.run();

  assert.deepEqual(rows(out, 'SELECT count(*) AS n FROM messages'), [{ n: 3 }]);
});

test('a Blink object this reader does not read, in the store Slack imports, fails every stream of the store as a shape it does not read', async (t) => {
  const { dir, store } = await scratch();
  await using _ = dir;
  // An ImageData's own bytes stand after its tag; no read reaches them.
  await store.write([
    saved(januaryClient()),
    {
      database: 'reduxPersistence',
      objectStore: 'reduxPersistenceStore',
      key: 'persist:thumbnail',
      value: {
        thumbnail: new BlinkHostObject('#', Buffer.of(0x00, 0x01, 0x01, 0x04)),
      },
    },
  ]);
  const source = new SlackDesktopSource({ directory: store.directory });
  const { streams } = await source.discover({ signal: t.signal });
  const run = await pipeline(source, dir.path, globalThis, t.signal);

  await assert.rejects(run.run(), (error) => {
    assert.ok(error instanceof PipelineError);
    // Downloads come from the app's own state, a file of their own.
    assert.deepEqual(
      error.results
        .filter(({ failures }) => failures.length > 0)
        .map(({ copy }) => copy.from.name),
      streams.map(({ name }) => name).filter((name) => name !== 'downloads'),
    );
    assert.deepEqual(
      error.errors.filter(
        (cause: unknown) =>
          !(cause instanceof SlackDesktopFormatError) ||
          !cause.message.includes("Blink host object tag '#'"),
      ),
      [],
    );
    return true;
  });
});

test('a store compacted into a table reads as the app left it: later saves win and a dropped record does not come back', async (t) => {
  const { dir, store, out } = await scratch();
  await using _ = dir;
  const delivery = (channelName: string): ClientRecord => ({
    team: 'T2',
    user: 'U7',
    state: clientState({
      team: { id: 'T2', name: 'Delivery' },
      user: 'U7',
      channels: [{ ...general, name: channelName }],
      members: [{ id: 'U7', name: 'ezz', realName: 'Ezz Abuzaid' }],
    }),
  });
  const third = (channelName: string): ClientRecord => ({
    team: 'T3',
    user: 'U8',
    state: clientState({
      team: { id: 'T3', name: 'Third' },
      user: 'U8',
      channels: [{ ...general, name: channelName }],
      members: [{ id: 'U8', name: 'ezz', realName: 'Ezz Abuzaid' }],
    }),
  });
  await store.compact(
    [januaryClient(), delivery('general'), third('general')],
    [],
  );
  const run = await pipeline(
    new SlackDesktopSource({ directory: store.directory }),
    dir.path,
    globalThis,
    t.signal,
  );
  const first = counts(await run.run());

  // The table holds every record, Delivery's and Third's with their channel
  // renamed, and a newer deletion of Third's; the log saves January again
  // with a channel renamed and then drops Delivery's. Neither rename the
  // table holds may load.
  await store.compact(
    [januaryClient(), delivery('general-renamed'), third('general-renamed')],
    [
      januaryClient({
        channels: [general, { ...random, name: 'random-talk' }],
      }),
    ],
    [delivery('general-renamed')],
    [third('general-renamed')],
  );
  const second = counts(await run.run());

  assert.deepEqual(first.workspaces, { count: 3, deleted: 0 });
  assert.deepEqual(second.channels, { count: 1, deleted: 2 });
  assert.deepEqual(
    rows(
      out,
      'SELECT workspaceId, id, name FROM channels ORDER BY workspaceId, id',
    ),
    [
      { workspaceId: 'T1', id: 'C1', name: 'general' },
      { workspaceId: 'T1', id: 'C2', name: 'random-talk' },
      { workspaceId: 'T2', id: 'C1', name: 'general' },
      { workspaceId: 'T3', id: 'C1', name: 'general' },
    ],
  );
});

test('a state kept compressed in LevelDB or plain decodes as one moved to a blob file', async (t) => {
  const forms = ['blob', 'compressed', 'plain'] as const;
  const loaded = [];
  for (const form of forms) {
    const { dir, store, out } = await scratch();
    await using _ = dir;
    await store.save([{ ...januaryClient(), form }]);
    await (
      await pipeline(
        new SlackDesktopSource({ directory: store.directory }),
        dir.path,
        globalThis,
        t.signal,
      )
    ).run();
    loaded.push(
      rows(out, 'SELECT channelId, ts, text FROM messages ORDER BY ts'),
    );
  }

  assert.equal(loaded[0]?.length, 3);
  assert.deepEqual(loaded[1], loaded[0]);
  assert.deepEqual(loaded[2], loaded[0]);
});

test('text keeps accents, Arabic and emoji exactly, and a value the state shares loads wherever it is used', async (t) => {
  const { dir, store, out } = await scratch();
  await using _ = dir;
  // V8 writes a Latin-1 string one byte a character, and any other as UTF-16.
  const topic = { value: 'Café ☕ مرحبا 👋', creator: 'U1', last_set: created };
  await store.save([
    januaryClient({
      channels: [
        { ...general, topic },
        { ...random, topic },
      ],
      messages: {
        C1: [
          { ts: '1790000000.000100', text: 'naïve résumé' },
          { ts: '1790000000.000200', text: 'شكرا 🙏🏽' },
        ],
      },
    }),
  ]);
  await (
    await pipeline(
      new SlackDesktopSource({ directory: store.directory }),
      dir.path,
      globalThis,
      t.signal,
    )
  ).run();

  assert.deepEqual(rows(out, 'SELECT id, topic FROM channels ORDER BY id'), [
    { id: 'C1', topic: 'Café ☕ مرحبا 👋' },
    { id: 'C2', topic: 'Café ☕ مرحبا 👋' },
  ]);
  assert.deepEqual(rows(out, 'SELECT text FROM messages ORDER BY ts'), [
    { text: 'naïve résumé' },
    { text: 'شكرا 🙏🏽' },
  ]);
});

test('a store that stops being readable fails every stream, naming Full Disk Access, and keeps what loaded', async (t) => {
  const { dir, store, out } = await scratch();
  await using _ = dir;
  await store.save([januaryClient()]);
  const run = await pipeline(
    new SlackDesktopSource({ directory: store.directory }),
    dir.path,
    globalThis,
    t.signal,
  );
  await run.run();
  const { streams } = await new SlackDesktopSource({
    directory: store.directory,
  }).discover({ signal: t.signal });
  // chmod stands in for macOS withholding the app's container from a process
  // without Full Disk Access: both fail the read with EACCES or EPERM.
  await chmod(store.directory, 0o000);

  try {
    await assert.rejects(run.run(), (error) => {
      assert.ok(error instanceof PipelineError);
      assert.equal(error.errors.length, streams.length);
      const denial = new RegExp(
        `store at .+ cannot be read\\. ${RegExp.escape(fullDiskAccess)}$`,
      );
      assert.deepEqual(
        error.errors.filter(
          (cause: unknown) =>
            !(cause instanceof StoreUnavailableError) ||
            !denial.test(cause.message),
        ),
        [],
      );
      assert.deepEqual(failureTypes(error), ['config']);
      return true;
    });
  } finally {
    await chmod(store.directory, 0o755);
  }

  assert.deepEqual(rows(out, 'SELECT count(*) AS n FROM messages'), [{ n: 3 }]);
  assert.deepEqual(counts(await run.run()), unchanged);
});

test('a store in a format this reader does not know fails every stream that reads it by name and keeps what loaded', async (t) => {
  const { dir, store, out } = await scratch();
  await using _ = dir;
  await store.save([januaryClient()]);
  const run = await pipeline(
    new SlackDesktopSource({ directory: store.directory }),
    dir.path,
    globalThis,
    t.signal,
  );
  await run.run();
  const { streams } = await new SlackDesktopSource({
    directory: store.directory,
  }).discover({ signal: t.signal });
  const damaged = async (writes: () => Promise<void>, problem: RegExp) => {
    await writes();
    await assert.rejects(run.run(), (error) => {
      assert.ok(error instanceof PipelineError);
      // Downloads come from the app's own state, a file of their own.
      assert.deepEqual(
        error.results
          .filter(({ failures }) => failures.length > 0)
          .map(({ copy }) => copy.from.name),
        streams.map(({ name }) => name).filter((name) => name !== 'downloads'),
      );
      assert.deepEqual(
        error.errors.filter(
          (cause: unknown) =>
            !(cause instanceof SlackDesktopFormatError) ||
            !problem.test(cause.message),
        ),
        [],
      );
      return true;
    });
  };

  // A newer V8 than this reader knows, a log record whose checksum fails, and
  // a state with a slice in a shape this reader has not verified.
  await damaged(
    () => store.save([{ ...januaryClient(), version: 17 }]),
    /format version 17/,
  );
  await damaged(async () => {
    const log = join(store.directory, indexedDBPath, '000003.log');
    const bytes = await readFile(log);
    bytes.writeUInt8(
      bytes.readUInt8(bytes.length - 1) ^ 0xff,
      bytes.length - 1,
    );
    await writeFile(log, bytes);
  }, /fails its checksum/);
  await damaged(
    () =>
      store.save([
        {
          ...januaryClient(),
          state: {
            ...clientState({
              team: january,
              user: 'U1',
              channels: [],
              members: [],
            }),
            channels: { C1: { id: 'C1', name: 7 } },
          },
        },
      ]),
    /state\.channels\.C1\.name is not a string/,
  );
  const reshaped = (slice: string, value: unknown) =>
    store.save([
      {
        ...januaryClient(),
        state: {
          ...clientState({
            team: january,
            user: 'U1',
            channels: [],
            members: [],
          }),
          [slice]: value,
        },
      },
    ]);
  await damaged(
    () =>
      reshaped('reactions', {
        'message-1790000000.000100-C1': [{ name: 'eyes', users: ['U2'] }],
      }),
    /count is not a number/,
  );
  await damaged(
    () =>
      reshaped('channelHistory', {
        C1: { slices: [{ start: '1790000000.000100', timestamps: [] }] },
      }),
    /a slice of C1's history has only one end/,
  );
  await damaged(
    () =>
      reshaped('lists', {
        listsById: {
          L1: {
            records: { 'L1-Rec1': { id: 'Rec1', updatedTimestamp: 'soon' } },
          },
        },
      }),
    /soon is not a count of seconds/,
  );

  assert.deepEqual(rows(out, 'SELECT count(*) AS n FROM messages'), [{ n: 3 }]);
  assert.deepEqual(rows(out, 'SELECT count(*) AS n FROM channels'), [{ n: 4 }]);
});

test('a root-state.json in a shape this reader does not know fails downloads by name, and every other stream loads', async (t) => {
  const { dir, store, out } = await scratch();
  await using _ = dir;
  await store.save([januaryClient()]);
  const run = await pipeline(
    new SlackDesktopSource({ directory: store.directory }),
    dir.path,
    globalThis,
    t.signal,
  );
  const damaged = async (writes: () => Promise<void>, problem: RegExp) => {
    await writes();
    await assert.rejects(run.run(), (error) => {
      assert.ok(error instanceof PipelineError);
      assert.deepEqual(
        error.results
          .filter(({ failures }) => failures.length > 0)
          .map(({ copy }) => copy.from.name),
        ['downloads'],
      );
      assert.deepEqual(
        error.errors.filter(
          (cause: unknown) =>
            !(cause instanceof SlackDesktopFormatError) ||
            !cause.message.includes('root-state.json') ||
            !problem.test(cause.message),
        ),
        [],
      );
      return true;
    });
  };

  // A file cut off mid-write, and a download whose progress is not a number.
  await damaged(() => store.rootState('{"downloads":{"T1":'), /not JSON/);
  await damaged(
    () =>
      store.rootState(
        JSON.stringify({
          downloads: { T1: { F1: { id: 'F1', progress: 'done' } } },
        }),
      ),
    /state\.downloads\.T1\.F1\.progress is not a number/,
  );

  assert.deepEqual(rows(out, 'SELECT count(*) AS n FROM messages'), [{ n: 3 }]);
});

test('a store that fails to read for another reason fails every stream as that error, not as missing access, and keeps what loaded', async (t) => {
  const { dir, store, out } = await scratch();
  await using _ = dir;
  await store.save([januaryClient()]);
  const run = await pipeline(
    new SlackDesktopSource({ directory: store.directory }),
    dir.path,
    globalThis,
    t.signal,
  );
  await run.run();
  // A directory where the log should be: readable, but not a file.
  const log = join(store.directory, indexedDBPath, '000003.log');
  await rm(log);
  await mkdir(log);

  await assert.rejects(run.run(), (error) => {
    assert.ok(error instanceof PipelineError);
    assert.deepEqual(
      error.errors.filter(
        (cause: unknown) =>
          cause instanceof StoreUnavailableError ||
          Reflect.get(Object(cause), 'code') !== 'EISDIR',
      ),
      [],
    );
    return true;
  });

  assert.deepEqual(rows(out, 'SELECT count(*) AS n FROM messages'), [{ n: 3 }]);
});

test('an import scope keeps the selected workspaces, channels and dates', async (t) => {
  const { dir, store, out } = await scratch();
  await using _ = dir;
  const other: ClientRecord = {
    team: 'T2',
    user: 'U7',
    state: clientState({
      team: { id: 'T2', name: 'Delivery' },
      user: 'U7',
      channels: [general],
      members: [],
    }),
  };
  await store.save([
    januaryClient({
      messages: {
        C1: [
          { ts: '1789900000.000100' },
          { ts: '1790000000.000100' },
          { ts: '1790100000.000100' },
        ],
        C2: [{ ts: '1790000000.000200' }],
      },
      held: {
        C1: [['1789900000.000100', '1790100000.000100']],
        C2: [['1790000000.000200', '1790000000.000200']],
      },
      sections: [{ id: 'S1', name: 'Projects', channels: ['C2', 'C1'] }],
      pins: { C1: ['1790000000.000100'], C2: ['1790000000.000200'] },
    }),
    other,
  ]);
  await store.download({
    T1: [{ id: 'F1', path: join(dir.path, 'one.pdf') }],
    T2: [{ id: 'F2', path: join(dir.path, 'two.pdf') }],
  });
  const source = new SlackDesktopSource({
    directory: store.directory,
    scope: {
      accountIds: ['T1'],
      collectionIds: ['C1'],
      startAt: '2026-09-21T00:00:00.000Z',
      endAt: '2026-09-22T00:00:00.000Z',
    },
  });

  await (await pipeline(source, dir.path, globalThis, t.signal)).run();

  assert.deepEqual(rows(out, 'SELECT id FROM workspaces'), [{ id: 'T1' }]);
  assert.deepEqual(rows(out, 'SELECT id FROM channels'), [{ id: 'C1' }]);
  assert.deepEqual(rows(out, 'SELECT channelId, ts FROM messages'), [
    { channelId: 'C1', ts: '1790000000.000100' },
  ]);
  assert.deepEqual(rows(out, 'SELECT count(*) AS n FROM members'), [{ n: 3 }]);
  // A narrowed import keeps a conversation's place in its sidebar section.
  assert.deepEqual(
    rows(
      out,
      'SELECT sectionId, channelId, position FROM channelSectionChannels',
    ),
    [{ sectionId: 'S1', channelId: 'C1', position: 1 }],
  );
  // A pin belongs to its conversation; a download to its workspace, whatever
  // the conversations or dates selected.
  assert.deepEqual(rows(out, 'SELECT channelId, ts FROM pins'), [
    { channelId: 'C1', ts: '1790000000.000100' },
  ]);
  assert.deepEqual(rows(out, 'SELECT workspaceId, fileId FROM downloads'), [
    { workspaceId: 'T1', fileId: 'F1' },
  ]);
});

test('a Slack watch wakes every stream once, again when the app saves, and stops when aborted', async (t) => {
  const clock = createClock();
  const { dir, store } = await scratch();
  await using _ = dir;
  await store.save([januaryClient()]);
  const run = await pipeline(
    new SlackDesktopSource({ directory: store.directory }),
    dir.path,
    clock,
    t.signal,
  );
  const controller = new AbortController();
  // A poll is due once the watch waits for it.
  const pollDue = () =>
    waitFor(() => assert.ok(clock.countTimers() > 0), {
      signal: t.signal,
      interval: 1,
    });

  const passes = run.watch({
    // A batch that never comes ends the watch, so the assertion fails.
    signal: AbortSignal.any([controller.signal, t.signal]),
  });
  const first = await passes.next();
  // Pull each next pass before the clock moves, so a spurious pass shows.
  const saved = passes.next();
  await pollDue();
  await store.save([
    januaryClient({
      messages: {
        C1: [
          { ts: '1790000000.000100', text: 'welcome' },
          { ts: '1790000000.000400', text: 'new' },
        ],
      },
      held: { C1: [['1790000000.000100', '1790000000.000400']] },
    }),
  ]);
  // The next one-second poll sees it.
  await clock.tickAsync(1000);
  const second = await saved;
  const after = passes.next();
  await pollDue();
  // Past the next one-second poll, so a spurious batch would show.
  await clock.tickAsync(1500);
  // The window's poll was read: the watch waits for the next one.
  await pollDue();
  controller.abort();

  assert.equal(first.done !== true && first.value.kind, 'pass');
  assert.deepEqual(
    second.done !== true &&
      second.value.kind === 'pass' &&
      counts(second.value.outcomes).messages,
    { count: 1, deleted: 2 },
  );
  assert.deepEqual(await after, { done: true, value: undefined });
});

test('a Slack watch wakes when the app records a download', async (t) => {
  const { dir, store } = await scratch();
  await using _ = dir;
  await store.save([januaryClient()]);
  const run = await pipeline(
    new SlackDesktopSource({ directory: store.directory }),
    dir.path,
    globalThis,
    t.signal,
  );
  const controller = new AbortController();
  const batches: Record<string, { count: number; deleted: number }>[] = [];

  for await (const event of run.watch({
    // A batch that never comes ends the watch, so the assertion fails.
    signal: AbortSignal.any([controller.signal, t.signal]),
  })) {
    if (event.kind !== 'pass') continue;
    const { outcomes } = event;
    batches.push(counts(outcomes));
    if (batches.length === 1)
      await store.download({
        T1: [{ id: 'F1', path: join(dir.path, 'report.pdf') }],
      });
    else controller.abort();
  }

  assert.equal(batches.length, 2);
  assert.deepEqual(batches[1]?.downloads, { count: 1, deleted: 0 });
});

test('this Mac’s Slack app loads every workspace it keeps, and a second read with no save writes nothing', async (t) => {
  if (process.platform !== 'darwin') {
    t.skip('the Slack app’s store is on macOS');
    return;
  }
  await using dir = await new TemporaryFiles().directory('slack-desktop-live-');
  const out = join(dir.path, 'out.sqlite');
  const directory = slackDesktopDirectory(homedir());
  const run = await pipeline(
    new SlackDesktopSource({ directory }),
    dir.path,
    globalThis,
    t.signal,
  );

  try {
    await run.run();
  } catch (error) {
    if (
      error instanceof PipelineError &&
      error.errors.every((cause) => cause instanceof StoreUnavailableError)
    ) {
      t.skip(
        'the Slack app is not installed, or this process lacks Full Disk Access',
      );
      return;
    }
    throw error;
  }

  // Counted, never printed.
  const [workspaces, channels, members] = [
    'workspaces',
    'channels',
    'members',
  ].map((table) => rows(out, `SELECT count(*) AS n FROM ${table}`)[0]?.n);
  if (workspaces === 0) {
    t.skip('the Slack app has saved no workspace');
    return;
  }
  assert.ok(Number(channels) > 0);
  assert.ok(Number(members) > 0);
  assert.deepEqual(
    rows(
      out,
      "SELECT count(*) AS n FROM messages WHERE sentAt NOT LIKE '____-__-__T__:__:__.______Z'",
    ),
    [{ n: 0 }],
  );
  // A read that finds unchanged state writes nothing, so no field the app
  // keeps changes between two reads without a save. The app saves every few
  // minutes; a save between the reads may carry real changes.
  const store = new SlackDesktopStore(directory);
  const before = store.lastWrite().getTime();
  const second = counts(await run.run());
  if (store.lastWrite().getTime() !== before) {
    t.skip('the Slack app saved between the two reads');
    return;
  }
  assert.deepEqual(second, unchanged);
});

test('a Slack watch makes no pass while the app saves nothing, and keeps every stream current only as of the app’s last save', async (t) => {
  const { dir, store, out } = await scratch();
  await using _ = dir;
  await store.save([januaryClient()]);
  await store.download({});
  // Slack quit after this save; a reader read its files later.
  const saved = new Date('2026-10-11T08:36:23.000Z');
  const database = join(store.directory, indexedDBPath);
  for (const path of [
    ...(await readdir(database)).map((name) => join(database, name)),
    join(store.directory, 'storage/root-state.json'),
  ])
    await utimes(path, new Date(+saved + 100_000_000), saved);
  const source = new SlackDesktopSource({ directory: store.directory });
  // The pipeline's clock reads after Slack's last save.
  const clock = createClock(Date.parse('2026-10-22T00:00:00.000Z'));
  const controller = new AbortController();
  const watching = (await pipeline(source, dir.path, clock, t.signal)).watch({
    // A check that never comes ends the watch, so the assertion fails.
    signal: AbortSignal.any([controller.signal, t.signal]),
  });
  try {
    await watching.next();
    // The pass recorded what the source answers too, so from here a row is of
    // a check.
    {
      using database = open(out);
      database.exec('DELETE FROM _elt_stream_upstreams');
    }
    using data = open(out, { readOnly: true });
    // A pass that a check starts would come here.
    const after = watching.next();
    // The check is due once the watch waits for its next poll.
    await waitFor(() => assert.ok(clock.countTimers() > 0), {
      signal: t.signal,
      interval: 1,
    });
    await clock.tickAsync(1000);
    // Waits for a check the watch recorded, as its sync history keeps it.
    await waitFor(
      () => {
        assert.notEqual(
          data.prepare('SELECT count(*) AS n FROM _elt_stream_upstreams').get()
            ?.n,
          0,
          'the watch recorded no check',
        );
      },
      { signal: t.signal, interval: 100 },
    );

    const [pass] = data
      .prepare('SELECT started_at, completed_at FROM sync_attempts')
      .all();
    assert.equal(
      data.prepare('SELECT count(*) AS n FROM sync_attempts').get()?.n,
      1,
    );
    const status = data
      .prepare(
        'SELECT stream, status, last_successful_sync_at, current_as_of FROM stream_status',
      )
      .all();
    assert.ok(status.length > 0);
    assert.deepEqual(
      status.filter(
        (row) =>
          row.status !== 'succeeded' ||
          row.last_successful_sync_at !== pass?.completed_at ||
          row.current_as_of !== saved.toISOString(),
      ),
      [],
    );
    controller.abort();
    assert.deepEqual(await after, { done: true, value: undefined });
  } finally {
    controller.abort();
    await watching.return(undefined);
  }
});

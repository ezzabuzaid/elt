import assert from 'node:assert/strict';
import { execFile as execFileCallback } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { existsSync, mkdirSync } from 'node:fs';
import { symlink, writeFile } from 'node:fs/promises';
import { homedir } from 'node:os';
import { dirname, join } from 'node:path';
import type { DatabaseSync } from 'node:sqlite';
import { setTimeout as sleep } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';

import { Lock, SemaphoreSlim } from '@zukhruf/async';
import {
  ConsumerGroup,
  type Format,
  MemoryCheckpointStore,
} from '@zukhruf/checkpoint';
import { TemporaryFiles } from '@zukhruf/fs';
import { test } from '@zukhruf/parameterized-test';
import { UnchangedJournal, open } from '@zukhruf/sqlite-open';
import { waitFor } from '@zukhruf/testing/async';

import {
  Connection,
  Copy,
  type CopyConfiguration,
  LocalFiles,
  Pipeline,
  PipelineError,
  type ReadMessage,
  type ResumedPartition,
  type Source,
  type SourceReadOptions,
  Stream,
  StreamStatus,
  readerCatalog,
  syncHistoryRelations,
} from '@eltjs/elt';
import {
  SQLiteColumns,
  SQLiteDestination,
  SQLiteSyncHistory,
  openDestination,
  warehouse,
} from '@eltjs/elt-sqlite';
import {
  type AccountDocument,
  type DateComponentsDocument,
  EventKitChangingError,
  type ParticipantDocument,
  type ReminderDocument,
  RemindersStore,
} from '@eltjs/sdk-apple-eventkit';
import {
  type HelperCalendarDocument,
  type HelperRead,
  type HelperRequest,
  StubEventKitHelper,
} from '@eltjs/sdk-apple-eventkit/test';

import { AppleRemindersSource } from './apple-reminders-source.ts';

// The destination, with the warehouse declaration applied to its file, as a
// host applies it before the first load.
function withWarehouse(destination: SQLiteDestination): SQLiteDestination {
  using database = openDestination(destination.path);
  warehouse.apply(database, { rows: 'keep' });
  return destination;
}

// Reads catalog from no checkpoint: each extract of each stream starts from
// no state, with the map states of a claim that no run commits.
async function* readFromStart(
  source: Source,
  catalog: readonly CopyConfiguration[],
  options: SourceReadOptions,
): AsyncGenerator<ReadMessage> {
  const group = new ConsumerGroup('test', new MemoryCheckpointStore());
  const none: Format<null> = {
    version: 1,
    encode: () => null,
    decode: () => null,
  };
  const resumed = new Map(
    await Promise.all(
      catalog.map(
        async (configuration): Promise<[string, ResumedPartition[]]> => [
          configuration.stream.name,
          await Promise.all(
            (configuration.stream.partitionKey === undefined
              ? [{ scope: '0', partition: null }]
              : source.partitionsOf(configuration)
            ).map(async ({ scope, partition }) => ({
              scope,
              partition,
              state: null,
              states: await group.claim(
                { stream: configuration.stream.name, partition: scope },
                none,
              ),
            })),
          ),
        ],
      ),
    ),
  );
  yield* source.read(catalog, resumed, options);
}

const execFile = promisify(execFileCallback);

// The helper @eltjs/sdk-apple-eventkit compiles, which the live tests read
// this Mac's reminders through.
const helper = fileURLToPath(
  import.meta.resolve('@eltjs/sdk-apple-eventkit/eventkit-helper'),
);

// Whether this process may read the entity, tried with the helper itself. The
// helper only reads and never asks, while a store's read asks macOS while the
// access is not decided and waits for the answer, which no one at CI's runner
// gives.
async function readable(entity: 'events' | 'reminders'): Promise<boolean> {
  try {
    await execFile(helper, [
      'read',
      JSON.stringify({ entity, collectionsOnly: true }),
    ]);
    return true;
  } catch (error) {
    const stderr = String(Reflect.get(Object(error), 'stderr'));
    // A read that the store changed under was past the access check.
    if (stderr.includes('EVENTKIT_CHANGED')) return true;
    if (stderr.includes('_UNAVAILABLE: ')) return false;
    throw error;
  }
}

const snake = (name: string) =>
  name.replaceAll(/[A-Z]/g, (letter) => `_${letter.toLowerCase()}`);

// One Apple source loaded as the hosts load it: every stream incrementally
// into the documented reader view <snake_stream> of one SQLite file, with
// files kept beside it.
async function appleImport(source: Source, directory: string) {
  mkdirSync(directory, { recursive: true });
  const path = join(directory, 'data.sqlite');
  const destination = withWarehouse(new SQLiteDestination({ path }));
  const files = new LocalFiles({ directory: join(directory, 'files') });
  const { streams } = await source.discover();
  const connection = new Connection({
    name: 'apple',
    source,
    destination,
    steps: streams.map(
      (stream) =>
        new Copy(
          stream,
          destination.table(
            snake(stream.name),
            stream.supportsFileTransfer
              ? (columns) => [
                  ...SQLiteColumns.fromSchema(stream.jsonSchema),
                  columns.text('attachmentRef').from(stream.file.store(files)),
                ]
              : undefined,
          ),
          {
            id: stream.name,
            syncMode: 'incremental',
            destinationSyncMode: 'append_dedup',
          },
        ),
    ),
  });
  const history = new SQLiteSyncHistory();
  const read = (sql: string) => {
    using database = open(path, { readOnly: true });
    return database.prepare(sql).all();
  };
  return {
    load: (options?: { readonly signal: AbortSignal }) =>
      new Pipeline({
        clock: globalThis,
        history,
        connections: [connection],
        admission: new SemaphoreSlim(1),
      }).run(options),
    read,
    // The documented views the streams publish, beside the catalog and the
    // sync history every SQLite load has.
    views: () =>
      read(`SELECT name FROM catalog WHERE kind = 'view' ORDER BY name`)
        .map(({ name }) => name)
        .filter(
          (name) =>
            name !== readerCatalog.name &&
            !Object.values(syncHistoryRelations).some(
              (relation) => relation.name === name,
            ),
        ),
  };
}

// Each stream's records from one full-refresh read of streams.
async function readRows(source: Source, streams: readonly Stream[]) {
  const rows = new Map<string, Record<string, unknown>[]>();
  for await (const message of readFromStart(
    source,
    streams.map((stream) => configured(stream)),
    { clock: globalThis },
  )) {
    if (message instanceof StreamStatus && message.status === 'FAILED')
      throw message.error;
    if ('data' in message)
      rows.set(message.stream, [
        ...(rows.get(message.stream) ?? []),
        Object(message.data),
      ]);
  }
  return (stream: Stream) => rows.get(stream.name) ?? [];
}

// The configured stream a full-refresh copy of stream reads.
const configured = (stream: Stream) =>
  new Copy(
    stream,
    new SQLiteDestination({ path: ':memory:' }).table(stream.name),
  ).configuration;

// Documents the eventkit helper wrote on a Mac, read with TZ=UTC from a
// synthetic reminders list made for the recording; ids are renamed and every
// value is synthetic. The stub tests start from them for what EventKit cannot
// produce; an override of undefined leaves the field out of the JSON line, as
// the helper leaves out a nil.
const recordedTimedDue: DateComponentsDocument = {
  year: 2025,
  repeatedDay: false,
  calendarIdentifier: 'gregorian',
  era: 1,
  timeZone: 'Asia/Amman',
  day: 2,
  second: 0,
  minute: 45,
  leapMonth: false,
  month: 1,
  hour: 8,
};

const recordedDateOnlyDue: DateComponentsDocument = {
  repeatedDay: false,
  calendarIdentifier: 'gregorian',
  leapMonth: false,
  month: 1,
  year: 2025,
  day: 3,
  era: 1,
};

const recordedReminders: {
  readonly account: AccountDocument;
  readonly list: HelperCalendarDocument;
  // Open, due at a time in a time zone, with an absolute alarm and notes.
  readonly buyMilk: ReminderDocument;
} = {
  account: {
    type: 'account',
    id: 'account-1',
    sourceType: 2,
    isDelegate: false,
    name: 'iCloud',
  },
  list: {
    selected: true,
    accountId: 'account-1',
    writable: true,
    calendarType: 1,
    immutable: false,
    subscribed: false,
    name: 'Synthetic list',
    id: 'calendar-1',
    color: [0, 0.47843137383461, 1, 1],
    supportedAvailabilities: 0,
    type: 'calendar',
    allowedEntityTypes: 2,
  },
  buyMilk: {
    alarms: [
      {
        relativeOffset: 0,
        absoluteMs: 1735796700000,
        proximity: 0,
        alarmType: 0,
      },
    ],
    id: 'reminder-1',
    timeZone: 'Asia/Amman',
    modifiedMs: 1790851301723.245,
    body: 'Synthetic notes',
    recurrenceRules: [],
    attendees: [],
    completed: false,
    listId: 'calendar-1',
    type: 'reminder',
    priority: 1,
    name: 'Synthetic buy milk',
    createdMs: 1790851301628.685,
    externalId: 'reminder-1',
    due: recordedTimedDue,
  },
};

// No recorded reminder had a participant, so this one is written from the
// helper's ParticipantDocument fields.
const participant = (
  overrides: Partial<ParticipantDocument> = {},
): ParticipantDocument => ({
  name: 'Ann',
  url: 'mailto:ann@example.com',
  status: 2,
  role: 1,
  participantType: 1,
  isCurrentUser: false,
  ...overrides,
});

const reminder = (
  overrides: Partial<ReminderDocument> = {},
): ReminderDocument => ({ ...recordedReminders.buyMilk, ...overrides });

const remindersRead: HelperRequest = { entity: 'reminders' };
// What the helper writes when the store changed while it read.
const changed = 'EVENTKIT_CHANGED: the store changed during the read\n';

// A date component set a live test writes; EventKit fills in the Gregorian
// calendar and era.
type ScratchComponents = {
  readonly year: number;
  readonly month: number;
  readonly day: number;
  readonly hour?: number;
  readonly minute?: number;
  readonly second?: number;
  readonly timeZone?: string;
};

// One reminder a live test creates.
type ScratchReminder = {
  readonly title: string;
  readonly notes?: string;
  readonly url?: string;
  readonly priority?: number;
  readonly completed?: boolean;
  readonly start?: ScratchComponents;
  readonly due?: ScratchComponents;
  // A UTC instant.
  readonly absoluteAlarm?: string;
  readonly locationAlarm?: {
    readonly title: string;
    readonly latitude: number;
    readonly longitude: number;
    readonly radius: number;
    // EKAlarmProximity: 1 entering, 2 leaving.
    readonly proximity: number;
  };
  readonly rule?: {
    // EKRecurrenceFrequency: 3 yearly.
    readonly frequency: number;
    readonly interval: number;
    readonly count: number;
    readonly daysOfTheWeek?: readonly {
      readonly day: number;
      readonly weekNumber: number;
    }[];
    readonly daysOfTheMonth?: readonly number[];
    readonly monthsOfTheYear?: readonly number[];
    readonly weeksOfTheYear?: readonly number[];
    readonly daysOfTheYear?: readonly number[];
    readonly setPositions?: readonly number[];
  };
};

// The reminders list this Mac's live tests share, in the first account that
// accepts one (CalDAV before Exchange), made once and never deleted: iCloud
// brings a deleted list back, empty, hours later. A test holds it alone,
// across processes, and empties it before and after, so it starts with no
// reminders and leaves none, whatever a killed run left.
class ScratchList implements AsyncDisposable {
  readonly id: string;
  readonly #lock: DisposableStack;

  private constructor(id: string, lock: DisposableStack) {
    this.id = id;
    this.#lock = lock;
  }

  // The tests of this file run at the same time. A test that waits for the
  // exclusive transaction blocks its whole process in SQLite, so the test that
  // holds the list could never finish: the tests of one process take turns
  // here first, and only the turn's holder waits for other processes.
  static readonly #turn = new Lock();

  // Null when no account on this Mac accepts a new reminders list.
  static async create(): Promise<ScratchList | null> {
    const lock = new DisposableStack();
    try {
      lock.use(await ScratchList.#turn.acquire({ signal: undefined }));
      const transaction = ScratchList.#hold();
      lock.defer(() => transaction.close());
      const list = new ScratchList(await ScratchList.#run('open', {}), lock);
      await list.#empty();
      return list;
    } catch (error) {
      lock.dispose();
      if (
        String(Reflect.get(Object(error), 'stderr')).includes(
          ScratchList.#noAccount,
        )
      )
        return null;
      throw error;
    }
  }

  // One test at a time uses the shared calendars and list, in any process: a
  // test holds this exclusive transaction until it is done, and a process
  // that dies releases it.
  static #hold(): DatabaseSync {
    const path = join(homedir(), 'Library/Caches/elt/eventkit-tests.sqlite');
    mkdirSync(dirname(path), { recursive: true });
    const lock = open(path, {
      journal: new UnchangedJournal(),
      timeout: 600_000,
    });
    lock.exec('BEGIN EXCLUSIVE');
    return lock;
  }

  // Deletes every reminder the list holds, completed ones included, as the
  // helper reads them.
  async #empty(): Promise<void> {
    const { reminders } = await new RemindersStore(helper, {
      env: process.env,
    }).read({ calendarIds: [this.id] }, undefined);
    if (reminders.length > 0)
      await ScratchList.#run('empty', {
        items: reminders.map((reminder) => reminder.id),
      });
  }

  // The calendar item identifier of each reminder, in order.
  async add(...reminders: readonly ScratchReminder[]): Promise<string[]> {
    return JSON.parse(
      await ScratchList.#run('add', { listId: this.id, reminders }),
    );
  }

  async rename(itemId: string, title: string): Promise<void> {
    await ScratchList.#run('rename', { itemId, title });
  }

  async remove(itemId: string): Promise<void> {
    await ScratchList.#run('remove', { itemId });
  }

  async [Symbol.asyncDispose](): Promise<void> {
    try {
      await this.#empty();
    } finally {
      this.#lock.dispose();
    }
  }

  static async #run(mode: string, payload: object): Promise<string> {
    const { stdout } = await execFile('/usr/bin/osascript', [
      '-l',
      'JavaScript',
      '-e',
      ScratchList.#script,
      mode,
      JSON.stringify(payload),
    ]);
    return stdout.trim();
  }

  static readonly #noAccount = 'No EventKit account accepts a new list';

  static readonly #script = `
ObjC.import('EventKit');
function run([mode, payload]) {
  const spec = JSON.parse(payload);
  const store = $.EKEventStore.alloc.init;
  const list = () => store.calendarWithIdentifier(spec.listId);
  const gregorian = $.NSCalendar.calendarWithIdentifier($.NSCalendarIdentifierGregorian);
  const components = (values) => {
    const set = $.NSDateComponents.alloc.init;
    set.calendar = gregorian;
    if (values.timeZone !== undefined)
      set.timeZone = $.NSTimeZone.timeZoneWithName(values.timeZone);
    for (const key of ['year', 'month', 'day', 'hour', 'minute', 'second'])
      if (values[key] !== undefined) set[key] = values[key];
    return set;
  };
  const array = (values) => (values === undefined ? $() : $(values));
  const save = (reminder) => {
    if (!store.saveReminderCommitError(reminder, true, null)) throw new Error('Reminder not saved');
  };
  if (mode === 'open') {
    const title = 'context-compiler tests';
    let shared = ObjC.unwrap(store.calendarsForEntityType(1))
      .filter((each) => ObjC.unwrap(each.title) === title)
      .toSorted((a, b) => (ObjC.unwrap(a.calendarIdentifier) < ObjC.unwrap(b.calendarIdentifier) ? -1 : 1))[0];
    if (shared === undefined) {
      shared = $.EKCalendar.calendarForEntityTypeEventStore(1, store);
      shared.title = title;
      const sources = ObjC.unwrap(store.sources).toSorted(
        (a, b) => (Number(a.sourceType) === 2 ? 0 : 1) - (Number(b.sourceType) === 2 ? 0 : 1),
      );
      if (!sources.some((source) => {
        shared.source = source;
        return store.saveCalendarCommitError(shared, true, null);
      })) throw new Error('${ScratchList.#noAccount}');
    }
    return ObjC.unwrap(shared.calendarIdentifier);
  }
  if (mode === 'empty') {
    for (const id of spec.items) {
      const item = store.calendarItemWithIdentifier(id);
      if (!item.isNil() && !store.removeReminderCommitError(item, true, null))
        throw new Error('Could not delete a test reminder');
    }
    return '';
  }
  if (mode === 'add')
    return JSON.stringify(spec.reminders.map((item) => {
      const reminder = $.EKReminder.reminderWithEventStore(store);
      reminder.calendar = list();
      reminder.title = item.title;
      if (item.notes !== undefined) reminder.notes = item.notes;
      if (item.url !== undefined) reminder.URL = $.NSURL.URLWithString(item.url);
      if (item.priority !== undefined) reminder.priority = item.priority;
      if (item.start !== undefined) reminder.startDateComponents = components(item.start);
      if (item.due !== undefined) reminder.dueDateComponents = components(item.due);
      if (item.completed === true) reminder.completed = true;
      if (item.absoluteAlarm !== undefined)
        reminder.addAlarm($.EKAlarm.alarmWithAbsoluteDate(
          $.NSDate.dateWithTimeIntervalSince1970(Date.parse(item.absoluteAlarm) / 1000)));
      if (item.locationAlarm !== undefined) {
        const alarm = $.EKAlarm.alarmWithRelativeOffset(0);
        const place = $.EKStructuredLocation.locationWithTitle(item.locationAlarm.title);
        // ObjC.import does not expose CoreLocation's classes to JXA.
        place.geoLocation = $.NSClassFromString('CLLocation').alloc.initWithLatitudeLongitude(
          item.locationAlarm.latitude, item.locationAlarm.longitude);
        place.radius = item.locationAlarm.radius;
        alarm.structuredLocation = place;
        alarm.proximity = item.locationAlarm.proximity;
        reminder.addAlarm(alarm);
      }
      if (item.rule !== undefined)
        reminder.addRecurrenceRule(
          $.EKRecurrenceRule.alloc.initRecurrenceWithFrequencyIntervalDaysOfTheWeekDaysOfTheMonthMonthsOfTheYearWeeksOfTheYearDaysOfTheYearSetPositionsEnd(
            item.rule.frequency, item.rule.interval,
            item.rule.daysOfTheWeek === undefined ? $() : $(item.rule.daysOfTheWeek.map(
              (day) => $.EKRecurrenceDayOfWeek.dayOfWeekWeekNumber(day.day, day.weekNumber))),
            array(item.rule.daysOfTheMonth), array(item.rule.monthsOfTheYear),
            array(item.rule.weeksOfTheYear), array(item.rule.daysOfTheYear),
            array(item.rule.setPositions),
            $.EKRecurrenceEnd.recurrenceEndWithOccurrenceCount(item.rule.count),
          ),
        );
      save(reminder);
      return ObjC.unwrap(reminder.calendarItemIdentifier);
    }));
  if (mode === 'rename') {
    const reminder = store.calendarItemWithIdentifier(spec.itemId);
    reminder.title = spec.title;
    save(reminder);
    return '';
  }
  if (mode === 'remove') {
    if (!store.removeReminderCommitError(store.calendarItemWithIdentifier(spec.itemId), true, null))
      throw new Error('Reminder not removed');
    return '';
  }
  throw new Error('Unknown mode ' + mode);
}`;
}

// A Reminders source over one scratch list, read by the compiled helper.
const liveSource = (list: ScratchList) =>
  new AppleRemindersSource({
    store: new RemindersStore(helper, { env: process.env }),
    scope: { collectionIds: [list.id] },
  });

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

test(
  'Reminders extracts every stream of a list on this Mac into SQLite',
  { timeout: 120_000 },
  async (t) => {
    if (process.platform !== 'darwin') return t.skip('EventKit requires macOS');
    await using list = await ScratchList.create();
    if (list === null) return t.skip('no account accepts a new list');
    await list.add(
      { title: 'undated' },
      { title: 'date-only', due: { year: 2025, month: 1, day: 3 } },
      {
        title: 'timed',
        notes: 'Live notes',
        url: 'https://example.com/reminder',
        priority: 1,
        due: {
          year: 2025,
          month: 1,
          day: 2,
          hour: 8,
          minute: 45,
          second: 0,
          timeZone: 'Asia/Amman',
        },
        absoluteAlarm: '2025-01-02T05:45:00.000Z',
        locationAlarm: {
          title: 'Live place',
          latitude: 31.95,
          longitude: 35.93,
          radius: 100,
          proximity: 1,
        },
        rule: {
          frequency: 3,
          interval: 2,
          count: 5,
          daysOfTheWeek: [{ day: 2, weekNumber: -1 }],
          daysOfTheMonth: [-1],
          monthsOfTheYear: [9],
          weeksOfTheYear: [1],
          daysOfTheYear: [42],
          setPositions: [-1],
        },
      },
      {
        title: 'floating',
        start: { year: 2025, month: 1, day: 3, hour: 9, minute: 15 },
      },
      {
        title: 'completed',
        priority: 5,
        completed: true,
        due: { year: 2025, month: 1, day: 3 },
      },
    );
    const source = liveSource(list);
    const streams = (await source.discover()).streams;

    const records = await readRows(source, streams);

    const reminders = records(source.reminders);
    const dateComponents = records(source.dateComponents);
    const alarms = records(source.alarms);
    const recurrenceRuleValues = records(source.recurrenceRuleValues);
    const [listRow] = records(source.lists);
    assert.equal(listRow?.id, list.id);
    assert.deepEqual(
      records(source.accounts).map(({ id }) => id),
      [listRow?.accountId],
    );
    const reminderRow = (name: string) => {
      const row = reminders.find((found) => found.name === name);
      assert.ok(row, name);
      return row;
    };
    assert.equal(reminders.length, 5);
    const timed = reminderRow('timed');
    assert.ok(typeof timed.externalId === 'string');
    assert.match(String(timed.createdAt), /^\d{4}-\d\d-\d\dT.*Z$/);
    assert.match(String(timed.modifiedAt), /^\d{4}-\d\d-\d\dT.*Z$/);
    assert.deepEqual(
      {
        listId: timed.listId,
        body: timed.body,
        location: timed.location,
        url: timed.url,
        timeZone: timed.timeZone,
        completed: timed.completed,
        completedAt: timed.completedAt,
        priority: timed.priority,
      },
      {
        listId: list.id,
        body: 'Live notes',
        // EventKit keeps no location on a reminder; places live on alarms.
        location: null,
        url: 'https://example.com/reminder',
        timeZone: 'Asia/Amman',
        completed: false,
        completedAt: null,
        priority: 1,
      },
    );
    const completed = reminderRow('completed');
    assert.equal(completed.completed, true);
    assert.match(String(completed.completedAt), /^\d{4}-\d\d-\d\dT.*Z$/);
    assert.equal(completed.priority, 5);
    assert.ok(
      reminders.every((row) => !('flagged' in row) && !('containerId' in row)),
    );
    const components = (name: string, kind: 'start' | 'due') =>
      dateComponents.find(
        (row) => row.reminderId === reminderRow(name).id && row.kind === kind,
      );
    assert.deepEqual(
      [
        components('date-only', 'due')?.day,
        components('date-only', 'due')?.hour,
        components('date-only', 'due')?.timeZone,
      ],
      [3, null, null],
    );
    assert.deepEqual(components('timed', 'due'), {
      id: JSON.stringify([timed.id, 'due']),
      reminderId: timed.id,
      kind: 'due',
      calendarIdentifier: 'gregorian',
      timeZone: 'Asia/Amman',
      era: 1,
      year: 2025,
      month: 1,
      day: 2,
      hour: 8,
      minute: 45,
      second: 0,
      nanosecond: null,
      weekday: null,
      weekdayOrdinal: null,
      quarter: null,
      weekOfMonth: null,
      weekOfYear: null,
      yearForWeekOfYear: null,
      dayOfYear: null,
      leapMonth: false,
      repeatedDay: false,
    });
    assert.deepEqual(
      [
        components('floating', 'start')?.hour,
        components('floating', 'start')?.minute,
        components('floating', 'start')?.timeZone,
        components('floating', 'due'),
      ],
      [9, 15, null, undefined],
    );
    assert.equal(
      dateComponents.some(
        (row) => row.reminderId === reminderRow('undated').id,
      ),
      false,
    );
    const located = alarms.find((row) => row.proximity === 1);
    assert.deepEqual(
      [
        located?.reminderId,
        located?.locationTitle,
        located?.latitude,
        located?.longitude,
        located?.radius,
      ],
      [timed.id, 'Live place', 31.95, 35.93, 100],
    );
    assert.equal(
      alarms.find((row) => row.absoluteAt !== null)?.absoluteAt,
      '2025-01-02T05:45:00.000Z',
    );
    const [rule] = records(source.recurrenceRules);
    assert.deepEqual(
      [
        rule?.reminderId,
        rule?.frequency,
        rule?.interval,
        rule?.occurrenceCount,
      ],
      [timed.id, 3, 2, 5],
    );
    assert.equal(
      recurrenceRuleValues.find((row) => row.component === 'daysOfTheWeek')
        ?.weekNumber,
      -1,
    );
    assert.deepEqual(
      new Set(recurrenceRuleValues.map((row) => row.component)),
      new Set([
        'daysOfTheWeek',
        'daysOfTheMonth',
        'daysOfTheYear',
        'weeksOfTheYear',
        'monthsOfTheYear',
        'setPositions',
      ]),
    );

    await using scratch = await new TemporaryFiles().directory(
      'elt-reminders-',
    );
    const sqlite = withWarehouse(
      new SQLiteDestination({
        path: join(scratch.path, 'reminders.sqlite'),
      }),
    );
    await new Pipeline({
      clock: globalThis,
      history: new SQLiteSyncHistory(),
      connections: [
        new Connection({
          name: 'test',
          source,
          destination: sqlite,
          steps: streams.map(
            (stream) => new Copy(stream, sqlite.table(stream.name)),
          ),
        }),
      ],
      admission: new SemaphoreSlim(1),
    }).run();
    using database = open(sqlite.path, { readOnly: true });
    for (const stream of streams) {
      const rows = records(stream);
      // Attendees need participants, which only the stub test can give.
      if (stream !== source.attendees) assert.ok(rows.length > 0, stream.name);
      assert.equal(
        database.prepare(`SELECT count(*) AS count FROM "${stream.name}"`).get()
          ?.count,
        rows.length,
      );
    }
    assert.equal(
      database
        .prepare(
          'SELECT count(*) AS count FROM reminders r JOIN lists l ON l.id = r.listId JOIN accounts a ON a.id = l.accountId',
        )
        .get()?.count,
      5,
    );
  },
);

test('Reminders lists its accounts and lists without reading reminders, while every reminder read changes', async () => {
  await using stub = await StubEventKitHelper.create();
  stub
    .answer(remindersRead, {
      documents: [
        recordedReminders.account,
        recordedReminders.list,
        recordedReminders.buyMilk,
      ],
      stderr: changed,
    })
    .answer(
      { entity: 'reminders', collectionsOnly: true },
      { documents: [recordedReminders.account, recordedReminders.list] },
    );
  const source = new AppleRemindersSource({
    store: new RemindersStore(stub.path, { env: process.env }),
  });

  const rows = await readRows(source, [source.accounts, source.lists]);

  assert.deepEqual(
    rows(source.accounts).map(({ id }) => id),
    [recordedReminders.account.id],
  );
  assert.deepEqual(
    rows(source.lists).map(({ id }) => id),
    [recordedReminders.list.id],
  );
  assert.equal(stub.reads(remindersRead), 0);
});

test('a Reminders run that reads reminders with its lists still needs one reminder read the store holds still for', async () => {
  await using stub = await StubEventKitHelper.create();
  stub
    .answer(remindersRead, {
      documents: [
        recordedReminders.account,
        recordedReminders.list,
        recordedReminders.buyMilk,
      ],
      stderr: changed,
    })
    .answer(
      { entity: 'reminders', collectionsOnly: true },
      { documents: [recordedReminders.account, recordedReminders.list] },
    );
  const source = new AppleRemindersSource({
    store: new RemindersStore(stub.path, { env: process.env }),
  });

  await assert.rejects(
    readRows(source, [source.lists, source.reminders]),
    EventKitChangingError,
  );
  assert.equal(stub.reads(remindersRead), 5);
});

// An EventKit helper that begins a read and never ends it, as a long read of
// a large store does until the store stops it: EventKit cannot be made to
// keep a read waiting, so this executable stands in for the compiled helper.
// It marks that its read began.
async function waitingHelper(directory: string) {
  const path = join(directory, 'eventkit-helper');
  const began = join(directory, 'began');
  await writeFile(path, `#!/bin/sh\n: > '${began}'\nexec sleep 10\n`, {
    mode: 0o755,
  });
  return { path, began: () => existsSync(began) };
}

test('a Reminders pass the host stops while EventKit reads ends at once and is recorded cancelled', async (t) => {
  await using scratch = await new TemporaryFiles().directory('reminders-stop-');
  const helper = await waitingHelper(scratch.path);
  const source = new AppleRemindersSource({
    store: new RemindersStore(helper.path, { env: process.env }),
  });
  const reminders = await appleImport(source, join(scratch.path, 'import'));
  const removal = new AbortController();
  const removed = new Error('the user removed this connector');

  const loading = reminders.load({ signal: removal.signal });
  await waitFor(
    () => {
      assert.ok(helper.began(), 'the EventKit helper never began its read');
    },
    { signal: t.signal, interval: 10 },
  );
  removal.abort(removed);
  const outcome = await loading.then(
    () => 'loaded',
    (error: unknown) => error,
  );

  assert.equal(outcome, removed);
  assert.deepEqual(
    reminders
      .read('SELECT status FROM sync_attempts')
      .map(({ status }) => status),
    ['cancelled'],
  );
});

test('Reminders extracts the attendees EventKit returns, which a test cannot create', async () => {
  await using stub = await StubEventKitHelper.create();
  stub.answer(remindersRead, {
    documents: [
      recordedReminders.account,
      recordedReminders.list,
      reminder({
        attendees: [
          participant({
            name: 'Synthetic attendee',
            url: 'mailto:test@example.com',
            isCurrentUser: true,
          }),
        ],
      }),
    ],
  });
  const source = new AppleRemindersSource({
    store: new RemindersStore(stub.path, { env: process.env }),
  });

  const attendees = (await readRows(source, [source.attendees]))(
    source.attendees,
  );

  assert.deepEqual(attendees, [
    {
      id: JSON.stringify(['reminder-1', 'attendee', 0]),
      reminderId: 'reminder-1',
      position: 0,
      kind: 'attendee',
      name: 'Synthetic attendee',
      url: 'mailto:test@example.com',
      status: 2,
      role: 1,
      type: 1,
      isCurrentUser: true,
    },
  ]);
});

test(
  'Reminders keeps the start and due component sets of a reminder on this Mac apart',
  { timeout: 120_000 },
  async (t) => {
    if (process.platform !== 'darwin') return t.skip('EventKit requires macOS');
    await using list = await ScratchList.create();
    if (list === null) return t.skip('no account accepts a new list');
    const [id] = await list.add({
      title: 'both',
      start: { year: 2025, month: 1, day: 1 },
      due: { year: 2025, month: 1, day: 2, hour: 8, minute: 45, second: 0 },
    });
    const source = liveSource(list);

    const components = (await readRows(source, [source.dateComponents]))(
      source.dateComponents,
    );

    assert.deepEqual(
      components.map(
        ({ id, reminderId, kind, year, month, day, hour, minute }) => ({
          id,
          reminderId,
          kind,
          year,
          month,
          day,
          hour,
          minute,
        }),
      ),
      [
        {
          id: JSON.stringify([id, 'start']),
          reminderId: id,
          kind: 'start',
          year: 2025,
          month: 1,
          day: 1,
          // EventKit stores a start without a time at midnight.
          hour: 0,
          minute: 0,
        },
        {
          id: JSON.stringify([id, 'due']),
          reminderId: id,
          kind: 'due',
          year: 2025,
          month: 1,
          day: 2,
          hour: 8,
          minute: 45,
        },
      ],
    );
  },
);

test('Reminders keeps a leap-month start and a due without a calendar, which EventKit does not write', async () => {
  await using stub = await StubEventKitHelper.create();
  // A leap-month start and a due without a calendar: EventKit drops the first
  // and fills in the second on a Gregorian list, so only the stub returns them.
  stub.answer(remindersRead, {
    documents: [
      reminder({
        id: 'both',
        start: { ...recordedDateOnlyDue, leapMonth: true },
      }),
      reminder({
        id: 'calendarless',
        due: { ...recordedDateOnlyDue, calendarIdentifier: undefined },
      }),
    ],
  });
  const source = new AppleRemindersSource({
    store: new RemindersStore(stub.path, { env: process.env }),
  });
  const pick = (row: Record<string, unknown>) => ({
    kind: row.kind,
    calendarIdentifier: row.calendarIdentifier,
    timeZone: row.timeZone,
    era: row.era,
    year: row.year,
    month: row.month,
    day: row.day,
    hour: row.hour,
    minute: row.minute,
    second: row.second,
    dayOfYear: row.dayOfYear,
    leapMonth: row.leapMonth,
    repeatedDay: row.repeatedDay,
  });

  const components = (await readRows(source, [source.dateComponents]))(
    source.dateComponents,
  );

  assert.deepEqual(
    components.filter(({ reminderId }) => reminderId === 'both').map(pick),
    [
      {
        kind: 'start',
        calendarIdentifier: 'gregorian',
        timeZone: null,
        era: 1,
        year: 2025,
        month: 1,
        day: 3,
        hour: null,
        minute: null,
        second: null,
        dayOfYear: null,
        leapMonth: true,
        repeatedDay: false,
      },
      {
        kind: 'due',
        calendarIdentifier: 'gregorian',
        timeZone: 'Asia/Amman',
        era: 1,
        year: 2025,
        month: 1,
        day: 2,
        hour: 8,
        minute: 45,
        second: 0,
        dayOfYear: null,
        leapMonth: false,
        repeatedDay: false,
      },
    ],
  );
  const calendarless = components.find(
    ({ reminderId }) => reminderId === 'calendarless',
  );
  assert.deepEqual(
    {
      calendarIdentifier: calendarless?.calendarIdentifier,
      dayOfYear: calendarless?.dayOfYear,
    },
    { calendarIdentifier: null, dayOfYear: null },
  );
});

void test.each(
  [
    { name: 'an empty id', unidentified: reminder({ id: '' }) },
    { name: 'an empty list id', unidentified: reminder({ listId: '' }) },
  ],
  ({ name, unidentified }) =>
    test(`Reminders rejects a reminder with ${name}, which EventKit does not write`, async () => {
      await using stub = await StubEventKitHelper.create();
      stub.answer(remindersRead, { documents: [unidentified] });
      const source = new AppleRemindersSource({
        store: new RemindersStore(stub.path, { env: process.env }),
      });

      await assert.rejects(
        readRows(source, [source.reminders]),
        /invalid reminders/,
      );
    }),
);

test('Reminders rejects unsupported selections without the EventKit helper', async () => {
  // No helper exists here: starting one would fail, so each rejection below
  // must come from validation before the helper is reached.
  await using missing = await new TemporaryFiles().directory('no-helper-');
  const source = new AppleRemindersSource({
    store: new RemindersStore(join(missing.path, 'eventkit-helper'), {
      env: process.env,
    }),
  });
  const streams = (await source.discover()).streams;
  const destination = new SQLiteDestination({
    path: join(missing.path, 'reminders.sqlite'),
  });
  const target = destination.table('reminders');

  assert.equal(source.identity, 'apple-reminders:eventkit');
  assert.ok(
    streams.every(
      (stream) =>
        stream.sourceDefinedCursor === true && stream.emitsDeletes === true,
    ),
  );
  assert.throws(
    () =>
      new Copy(source.reminders, target, {
        syncMode: 'incremental',
        destinationSyncMode: 'append',
      }).validate(source, destination),
    /emits deletions; incremental copies require append_dedup/,
  );
  const forged = new Stream({
    name: 'reminders',
    jsonSchema: { type: 'object', properties: {} },
    supportedSyncModes: ['full_refresh'],
  });
  assert.throws(
    () => new Copy(forged, target).validate(source, destination),
    /discovered catalog/,
  );
  assert.throws(
    () => source.reminders.file,
    /does not support file extraction/,
  );
});

test('Reminders rejects malformed records and preserves its target on access or helper failures', async () => {
  await using stub = await StubEventKitHelper.create();
  const answer = (read: HelperRead) => stub.answer(remindersRead, read);
  const source = new AppleRemindersSource({
    store: new RemindersStore(stub.path, { env: process.env }),
  });
  await using scratch = await new TemporaryFiles().directory(
    'elt-reminders-errors-',
  );
  const destination = withWarehouse(
    new SQLiteDestination({
      path: join(scratch.path, 'reminders.sqlite'),
    }),
  );
  const history = new SQLiteSyncHistory();
  const run = () =>
    new Pipeline({
      clock: globalThis,
      history,
      connections: [
        new Connection({
          name: 'test',
          source,
          destination,
          steps: [new Copy(source.reminders, destination.table('reminders'))],
        }),
      ],
      admission: new SemaphoreSlim(1),
    }).run();
  const loaded = () => {
    using database = open(destination.path, { readOnly: true });
    return database
      .prepare('SELECT * FROM reminders')
      .all()
      .map((row) => ({ ...row }));
  };
  answer({ documents: [reminder()] });
  await run();
  const previous = loaded();
  assert.equal(previous.length, 1);

  // Malformed documents on purpose: each must fail the read.
  const { name: _name, ...unnamed } = reminder();
  for (const invalid of [
    unnamed,
    reminder({ id: '' }),
    reminder({ priority: 10 }),
    { ...reminder(), completed: 'yes' },
  ]) {
    // @ts-expect-error -- each document is malformed on purpose
    answer({ documents: [invalid] });
    await assert.rejects(run(), /invalid reminders/);
    assert.deepEqual(loaded(), previous);
  }
  // Access failures as the helper reports them on stderr; revoked access fails
  // the helper after it wrote documents.
  for (const message of ['denied', 'restricted', 'pending', 'revoked']) {
    const stderr = `REMINDERS_UNAVAILABLE: ${message}\n`;
    answer({
      documents: message === 'revoked' ? [reminder()] : [],
      stderr,
    });
    await assert.rejects(
      run(),
      // Opening the read fails, so every copy reports it, as the run's cause.
      (error: unknown) =>
        error instanceof PipelineError &&
        Error.isError(error.cause) &&
        error.cause.name === 'RemindersUnavailableError' &&
        /full Reminders access/.test(error.cause.message) &&
        Reflect.get(Object(error.cause.cause), 'stderr') === stderr &&
        failureTypes(error).join() === 'config',
    );
    assert.deepEqual(loaded(), previous);
  }
  // A helper failure without a marker keeps its own error.
  answer({ stderr: 'EventKit reminder query failed\n' });
  await assert.rejects(
    run(),
    (error: unknown) =>
      error instanceof PipelineError &&
      Error.isError(error.cause) &&
      error.cause.name !== 'RemindersUnavailableError' &&
      /EventKit reminder query failed/.test(error.cause.message) &&
      failureTypes(error).join() === 'system',
  );
  assert.deepEqual(loaded(), previous);

  answer({ documents: [] });
  await run();
  assert.deepEqual(loaded(), []);
});

test(
  'Reminders snapshot incremental writes only changed reminders of a list on this Mac and deletes removed ones',
  { timeout: 180_000 },
  async (t) => {
    if (process.platform !== 'darwin') return t.skip('EventKit requires macOS');
    await using list = await ScratchList.create();
    if (list === null) return t.skip('no account accepts a new list');
    const [milk, ann] = await list.add(
      { title: 'Buy milk' },
      { title: 'Call Ann' },
    );
    assert.ok(milk && ann);
    const source = liveSource(list);
    await using scratch = await new TemporaryFiles().directory('elt-rem-');
    const sqlite = withWarehouse(
      new SQLiteDestination({
        path: join(scratch.path, 'r.sqlite'),
      }),
    );
    const copy = new Copy(source.reminders, sqlite.table('reminders'), {
      id: 'reminders',
      syncMode: 'incremental',
      destinationSyncMode: 'append_dedup',
    });
    const pipeline = new Pipeline({
      clock: globalThis,
      history: new SQLiteSyncHistory(),
      connections: [
        new Connection({
          name: 'test',
          source,
          destination: sqlite,
          steps: [copy],
        }),
      ],
      admission: new SemaphoreSlim(1),
    });

    assert.deepEqual(await pipeline.run(), [{ copy, count: 2, deleted: 0 }]);
    await list.rename(milk, 'Buy oat milk');
    await list.remove(ann);
    await list.add({ title: 'Book flight' });
    assert.deepEqual(await pipeline.run(), [{ copy, count: 2, deleted: 1 }]);
    assert.deepEqual(await pipeline.run(), [{ copy, count: 0, deleted: 0 }]);

    using database = open(sqlite.path, { readOnly: true });
    assert.deepEqual(
      database
        .prepare('SELECT name FROM reminders ORDER BY name')
        .all()
        .map(({ name }) => name),
      ['Book flight', 'Buy oat milk'],
    );
  },
);

test(
  'Reminders reads a list on this Mac as documented views that keep date components as components',
  { timeout: 120_000 },
  async (t) => {
    if (process.platform !== 'darwin') return t.skip('EventKit requires macOS');
    await using list = await ScratchList.create();
    if (list === null) return t.skip('no account accepts a new list');
    await list.add(
      { title: 'due-date-only', due: { year: 2025, month: 1, day: 3 } },
      { title: 'undated', completed: true },
    );
    await using scratch = await new TemporaryFiles().directory('rem-marts-');
    const reminders = await appleImport(
      liveSource(list),
      join(scratch.path, 'import'),
    );

    await reminders.load();

    assert.equal(reminders.views().length, 8);
    // EventKit also writes a start at midnight for a due date without a time;
    // the due set is the one asserted here.
    assert.deepEqual(
      reminders
        .read(
          `
        SELECT r.name, r.completed, d.kind, d.year, d.month, d.day, d.hour
        FROM reminders r
        LEFT JOIN date_components d ON d."reminderId" = r.id AND d.kind = 'due'
        JOIN lists l ON l.id = r."listId"
        ORDER BY r.name`,
        )
        .map((found) => ({ ...found })),
      [
        {
          name: 'due-date-only',
          completed: 0,
          kind: 'due',
          year: 2025,
          month: 1,
          day: 3,
          hour: null,
        },
        {
          name: 'undated',
          completed: 1,
          kind: null,
          year: null,
          month: null,
          day: null,
          hour: null,
        },
      ],
    );
  },
);

test(
  'Reminders scope keeps only the chosen list of this Mac and its account',
  { timeout: 120_000 },
  async (t) => {
    if (process.platform !== 'darwin') return t.skip('EventKit requires macOS');
    await using list = await ScratchList.create();
    if (list === null) return t.skip('no account accepts a new list');
    const scoped = liveSource(list);
    const missing = new AppleRemindersSource({
      store: new RemindersStore(helper, { env: process.env }),
      scope: { collectionIds: [`missing-${randomUUID()}`] },
    });

    const rows = await readRows(scoped, [scoped.accounts, scoped.lists]);
    const none = await readRows(missing, [missing.accounts, missing.lists]);

    const [listRow] = rows(scoped.lists);
    assert.deepEqual(
      rows(scoped.lists).map(({ id }) => id),
      [list.id],
    );
    assert.deepEqual(
      rows(scoped.accounts).map(({ id }) => id),
      [listRow?.accountId],
    );
    assert.deepEqual([none(missing.accounts), none(missing.lists)], [[], []]);
  },
);

test(
  'Reminders watch confirms its subscription through the native helper and stops it on abort or return',
  { timeout: 120_000 },
  async (t) => {
    if (process.platform !== 'darwin') return t.skip('EventKit requires macOS');
    // Asked before the watch: without access the watch only records its
    // failed change signal in the sync history, so it has no failure to show.
    if (!(await readable('reminders'))) return t.skip('no Reminders access');
    // The watch reads every list, so no other test may write the shared one
    // meanwhile. Null leaves nothing to hold: no test can write then.
    await using _list = await ScratchList.create();
    await using dir = await new TemporaryFiles().directory('reminders-watch-');
    // The helper under a path of this test's own, so pgrep finds this
    // watch's helper and not one that another test of this process runs.
    const own = join(dir.path, 'eventkit-helper');
    await symlink(helper, own);
    const store = new RemindersStore(own, { env: process.env });
    const source = new AppleRemindersSource({ store });
    const destination = withWarehouse(
      new SQLiteDestination({
        path: join(dir.path, 'out.sqlite'),
      }),
    );
    const copy = new Copy(source.reminders, destination.table('reminders'));
    const watch = (signal: AbortSignal) =>
      new Pipeline({
        clock: globalThis,
        history: new SQLiteSyncHistory(),
        connections: [
          new Connection({
            name: 'test',
            source,
            destination,
            steps: [copy],
          }),
        ],
        admission: new SemaphoreSlim(1),
      }).watch({ signal });
    const helperRunning = () =>
      execFile('pgrep', [
        '-P',
        String(process.pid),
        '-f',
        `${own} watch reminders`,
      ]);
    const controller = new AbortController();
    const watching = watch(controller.signal);
    // A consumer that stops iterating also stops the helper.
    const stopped = watch(new AbortController().signal);
    try {
      const subscribed = await watching.next();
      assert.ok(!subscribed.done);
      assert.equal(subscribed.value.kind, 'pass');
      assert.deepEqual(
        subscribed.value.outcomes.map(({ copy }) => copy.from.name),
        ['reminders'],
      );
      await helperRunning();
      const pending = watching.next();
      controller.abort();
      // A change that came just before the abort can still end in one pass,
      // and the step after it must be the end of the watch.
      const afterAbort = await pending;
      assert.deepEqual(afterAbort.done ? afterAbort : await watching.next(), {
        value: undefined,
        done: true,
      });
      await assert.rejects(helperRunning(), { code: 1 });

      const started = await stopped.next();
      assert.ok(!started.done);
      assert.equal(started.value.kind, 'pass');
      assert.deepEqual(
        started.value.outcomes.map(({ copy }) => copy.from.name),
        ['reminders'],
      );
      await helperRunning();
      assert.deepEqual(await stopped.return(undefined), {
        value: undefined,
        done: true,
      });
      await assert.rejects(helperRunning(), { code: 1 });
    } finally {
      controller.abort();
      await watching.return(undefined);
      await stopped.return(undefined);
    }
  },
);

test(
  'a Reminders watch whose helper is slow to start records no failed pass, through the native helper',
  { timeout: 120_000 },
  async (t) => {
    if (process.platform !== 'darwin') return t.skip('EventKit requires macOS');
    if (!(await readable('reminders'))) return t.skip('no Reminders access');
    const store = new RemindersStore(helper, { env: process.env });
    await using dir = await new TemporaryFiles().directory('reminders-slow-');
    // The real helper, started 2 s late: a test cannot make the Mac slow on
    // demand, and 8 helpers that started at one time under load took up to
    // 1.3 s to subscribe (measured on 2026-11-07).
    const slow = join(dir.path, 'eventkit-helper');
    await writeFile(
      slow,
      `#!/bin/sh\n[ "$1" = watch ] && sleep 2\nexec '${helper}' "$@"\n`,
      { mode: 0o755 },
    );
    const source = new AppleRemindersSource({
      store: new RemindersStore(slow, { env: process.env }),
    });
    const data = join(dir.path, 'out.sqlite');
    const destination = withWarehouse(new SQLiteDestination({ path: data }));
    const watching = new Pipeline({
      clock: globalThis,
      history: new SQLiteSyncHistory(),
      connections: [
        new Connection({
          name: 'test',
          source,
          destination,
          steps: [new Copy(source.lists, destination.table('lists'))],
        }),
      ],
      admission: new SemaphoreSlim(1),
    }).watch({ signal: t.signal });
    try {
      await watching.next();

      using out = open(data, { readOnly: true });
      assert.deepEqual(
        out
          .prepare('SELECT status FROM sync_attempts ORDER BY attempt_id')
          .all()
          .map(({ status }) => status),
        ['succeeded'],
      );
    } finally {
      await watching.return(undefined);
    }
  },
);

test(
  'Reminders reads this Mac’s reminders store into SQLite through the native helper',
  { timeout: 300_000 },
  async (t) => {
    if (process.platform !== 'darwin') return t.skip('EventKit requires macOS');
    if (!(await readable('reminders'))) return t.skip('no Reminders access');
    // The read must see a reminders store that holds still, so no other test
    // may write the shared list meanwhile. Null leaves nothing to hold: no
    // test can write then.
    await using _list = await ScratchList.create();
    await using scratch = await new TemporaryFiles().directory(
      'elt-eventkit-live-',
    );
    const source = new AppleRemindersSource({
      store: new RemindersStore(helper, { env: process.env }),
    });
    const sqlite = withWarehouse(
      new SQLiteDestination({
        path: join(scratch.path, 'reminders.sqlite'),
      }),
    );
    const streams = (await source.discover()).streams;

    const outcomes = await new Pipeline({
      clock: globalThis,
      history: new SQLiteSyncHistory(),
      connections: [
        new Connection({
          name: 'live',
          source,
          destination: sqlite,
          steps: streams.map(
            (stream) => new Copy(stream, sqlite.table(stream.name)),
          ),
        }),
      ],
      admission: new SemaphoreSlim(1),
    }).run();

    assert.equal(outcomes.length, streams.length);
    using database = open(sqlite.path, { readOnly: true });
    for (const { copy, count } of outcomes)
      assert.equal(
        database
          .prepare(`SELECT count(*) AS count FROM "${copy.from.name}"`)
          .get()?.count,
        count,
        copy.from.name,
      );
  },
);

test(
  'a Reminders watch keeps every stream current while EventKit reports no change',
  { timeout: 120_000 },
  async (t) => {
    if (process.platform !== 'darwin') return t.skip('EventKit requires macOS');
    await using list = await ScratchList.create();
    if (list === null) return t.skip('no account accepts a new list');
    await using dir = await new TemporaryFiles().directory(
      'reminders-current-',
    );
    const source = liveSource(list);
    const data = join(dir.path, 'out.sqlite');
    const destination = withWarehouse(new SQLiteDestination({ path: data }));
    const history = new SQLiteSyncHistory();
    const { streams } = await source.discover();
    const watching = new Pipeline({
      clock: globalThis,
      history,
      connections: [
        new Connection({
          name: 'test',
          source,
          destination,
          steps: streams.map(
            (stream) => new Copy(stream, destination.table(stream.name)),
          ),
        }),
      ],
      admission: new SemaphoreSlim(1),
    }).watch({ signal: t.signal });
    try {
      await watching.next();
      using out = open(data, { readOnly: true });
      const status = out.prepare(
        'SELECT stream, status, current_as_of FROM stream_status',
      );
      const [pass] = out
        .prepare('SELECT started_at FROM sync_attempts ORDER BY attempt_id')
        .all();
      // EventKit notifies of a change anywhere in the store, so a pass for
      // another calendar may run meanwhile; this asserts only that the
      // streams become current with no change of their own.
      await waitFor(
        () => {
          const rows = status.all();
          assert.ok(
            !rows.some(
              ({ current_as_of }) =>
                String(current_as_of) <= String(pass?.started_at),
            ),
            `not current: ${JSON.stringify(rows)}`,
          );
        },
        { signal: t.signal, interval: 100 },
      );

      for (const row of status.all())
        assert.equal(row.status, 'succeeded', String(row.stream));
    } finally {
      await watching.return(undefined);
    }
  },
);

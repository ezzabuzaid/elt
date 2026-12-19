import { rm } from 'node:fs/promises';

import { TemporaryFiles } from '@zukhruf/fs';
import { ClosedWorld } from '@zukhruf/snapshot-differential';

import type {
  CopyConfiguration,
  ExtractionCoverage,
  FailureType,
  PartitionStates,
  SourceMessage,
  Stream,
} from '@eltjs/elt';
import { Catalog, Source, diffSnapshot, isTimestamp } from '@eltjs/elt';
import { googleFailureType } from '@eltjs/google-auth';
import {
  type CalendarStore,
  CalendarUnavailableError,
  IcsExportUnavailableError,
} from '@eltjs/sdk-apple-eventkit';
import type { ImportScope } from '@eltjs/source-apple-macos/import-scope';

import { CalendarScan } from './calendar-scan.ts';
import type { CalendarReader } from './calendar-stream.ts';
import { AccountsStream } from './streams/accounts-stream.ts';
import { AlarmsStream } from './streams/alarms-stream.ts';
import { AttendeesStream } from './streams/attendees-stream.ts';
import { CalendarsStream } from './streams/calendars-stream.ts';
import { EventsStream } from './streams/events-stream.ts';
import { IcsAttachmentsStream } from './streams/ics-attachments-stream.ts';
import { IcsComponentsStream } from './streams/ics-components-stream.ts';
import { IcsParametersStream } from './streams/ics-parameters-stream.ts';
import { IcsPropertiesStream } from './streams/ics-properties-stream.ts';
import { RecurrenceRuleValuesStream } from './streams/recurrence-rule-values-stream.ts';
import { RecurrenceRulesStream } from './streams/recurrence-rules-stream.ts';

export type CalendarAttachment = {
  readonly uri: string;
  readonly filename: string | null;
  readonly formatType: string | null;
  readonly calendarId: string;
  readonly calendarItemId: string;
};

// Writes the attachment's bytes to path and resolves true, or resolves false
// when the file is definitively not retrievable (no access, unsupported host).
// Any other failure must reject: it fails the copy instead of loading no file.
// signal is the read's: once it aborts, the fetch rejects with its reason.
export type CalendarAttachmentFetcher = (
  attachment: CalendarAttachment,
  path: string,
  signal: AbortSignal | undefined,
) => Promise<boolean>;

export class CalendarIcsUnavailableError extends Error {
  override name = 'CalendarIcsUnavailableError';

  constructor(cause: unknown) {
    super(
      'This macOS version does not provide the private EventKit ICS export that the Calendar ICS streams read. Select the other Calendar streams, which use public EventKit.',
      { cause },
    );
  }
}

const readers = {
  accounts: new AccountsStream(),
  calendars: new CalendarsStream(),
  events: new EventsStream(),
  icsComponents: new IcsComponentsStream(),
  icsProperties: new IcsPropertiesStream(),
  icsAttachments: new IcsAttachmentsStream(),
  icsParameters: new IcsParametersStream(),
  attendees: new AttendeesStream(),
  alarms: new AlarmsStream(),
  recurrenceRules: new RecurrenceRulesStream(),
  recurrenceRuleValues: new RecurrenceRuleValuesStream(),
} satisfies Record<string, CalendarReader>;
const catalog = new Catalog(
  Object.values(readers).map((reader) => reader.describe()),
);
const readersByName = new Map<string, CalendarReader>(
  Object.values(readers).map((reader) => [reader.name, reader]),
);
const readerOf = (stream: Stream): CalendarReader => {
  const reader = readersByName.get(stream.name);
  if (reader === undefined)
    throw new Error(`Apple Calendar has no stream ${stream.name}`);
  return reader;
};

// How often a watch checks the helper's count of changes.
const checkIntervalMs = 1000;

export class AppleCalendarSource extends Source<CalendarScan> {
  readonly #store: CalendarStore;
  // The window is not part of the identity: moving it keeps one checkpoint, and
  // incremental copies delete the occurrences that left it.
  readonly identity = 'apple-calendar:eventkit';
  protected readonly catalog = catalog;
  readonly startAt: string;
  readonly endAt: string;
  readonly scope: ImportScope;
  readonly accounts = catalog.get(readers.accounts.name);
  readonly calendars = catalog.get(readers.calendars.name);
  readonly events = catalog.get(readers.events.name);
  readonly attendees = catalog.get(readers.attendees.name);
  readonly alarms = catalog.get(readers.alarms.name);
  readonly recurrenceRules = catalog.get(readers.recurrenceRules.name);
  readonly recurrenceRuleValues = catalog.get(
    readers.recurrenceRuleValues.name,
  );
  readonly icsComponents = catalog.get(readers.icsComponents.name);
  readonly icsProperties = catalog.get(readers.icsProperties.name);
  readonly icsParameters = catalog.get(readers.icsParameters.name);
  readonly icsAttachments = catalog.get(readers.icsAttachments.name);

  readonly #attachments?: CalendarAttachmentFetcher;

  constructor({
    store,
    startAt,
    endAt,
    attachments,
    scope = {},
  }: {
    store: CalendarStore;
    startAt: string;
    endAt: string;
    // Retrieves remote ATTACH files; only needed when a copy reads their bytes.
    attachments?: CalendarAttachmentFetcher;
    scope?: ImportScope;
  }) {
    super();
    this.#store = store;
    this.#attachments = attachments;
    if (!isTimestamp(startAt) || !isTimestamp(endAt) || startAt >= endAt)
      throw new TypeError(
        'Calendar requires canonical UTC startAt < endAt timestamps',
      );
    this.startAt = startAt;
    this.endAt = endAt;
    this.scope = scope;
    Object.freeze(this);
  }

  protected override readonly configErrors = [CalendarUnavailableError];

  // An attachment fetcher reads Google, where only the user can enable an
  // API or grant a scope.
  override failureType(error: unknown): FailureType {
    return super.failureType(error) === 'config'
      ? 'config'
      : googleFailureType(error);
  }

  override coverage(stream: Stream): ExtractionCoverage {
    if (!readerOf(stream).dated)
      return {
        description:
          'All Calendar accounts or calendars visible through EventKit on this Mac. No date filter; the event window does not restrict these listings.',
        selection: this.scope,
      };
    return {
      description:
        'EventKit event occurrences overlapping the configured UTC interval [startAt, endAt); zero-duration events must start within it. Related rows and ICS exports belong to those selected events; ICS may describe a recurring series beyond the interval. Only calendars visible on this Mac are included. This is a requested window, not observed event dates. Attachment metadata may exist without retrievable file bytes.',
      selection: { ...this.scope, startAt: this.startAt, endAt: this.endAt },
    };
  }

  override async currentAsOf() {
    return null;
  }

  // EventKit posts each change of the whole store, so each change reads
  // every selected stream again.
  override changeSignals(streams: readonly Stream[]) {
    const changes = this.#store.changes();
    return [
      {
        gauge: changes,
        streams,
        interval: checkIntervalMs,
        timeout: changes.timeout,
      },
    ];
  }

  // Every selected stream reads from one change-free EventKit read, so
  // occurrences match their calendars and ICS rows their items. The private
  // ICS export is asked for only when an ICS stream is selected. A run of
  // only the account and calendar listings reads no events: the export of
  // every event in the window is the read a busy store never holds still for.
  protected override async open(
    streams: readonly Stream[],
    signal: AbortSignal | undefined,
  ): Promise<CalendarScan> {
    const scope = {
      accountIds: this.scope.accountIds,
      calendarIds: this.scope.collectionIds,
    };
    if (!streams.some((stream) => readerOf(stream).dated))
      return new CalendarScan(
        {
          ...(await this.#store.collections(scope, signal)),
          occurrences: [],
          icsExports: [],
        },
        this.#attachments,
      );
    try {
      const contents = await this.#store.read(
        {
          startAt: this.startAt,
          endAt: this.endAt,
          ics: streams.some((stream) => readerOf(stream).requiresIcs),
          ...scope,
        },
        signal,
      );
      return new CalendarScan(contents, this.#attachments);
    } catch (error) {
      if (error instanceof IcsExportUnavailableError)
        throw new CalendarIcsUnavailableError(error);
      throw error;
    }
  }

  protected override async *extract(
    configuration: CopyConfiguration,
    _state: unknown,
    _partition: null,
    scan: CalendarScan,
    signal: AbortSignal | undefined,
    states: PartitionStates,
  ): AsyncGenerator<SourceMessage> {
    const { stream } = configuration;
    const reader = readerOf(stream);
    const records = reader.read(scan);
    const messages = diffSnapshot(configuration, records, states, {
      policy: new ClosedWorld(),
      signal,
    });
    if (configuration.fileReads.length === 0) {
      yield* messages;
      return;
    }
    // Only records the diff emits are staged, one at a time.
    await using staging = await new TemporaryFiles().directory(
      'elt-calendar-attachment-',
    );
    for await (const message of messages) {
      if ('type' in message) {
        yield message;
        continue;
      }
      const file = await reader.file(message.data, scan, staging.path, signal);
      yield { ...message, file };
      if (file !== null) await rm(file, { force: true });
    }
  }
}

import { Command, ExitError, type Process } from '@zukhruf/process';
import type { Calendars, Reminders } from '@zukhruf/tcc';

import {
  type AccountDocument,
  type CalendarDocument,
  type EventKitDocument,
  type HelperCalendarDocument,
  type HelperRequest,
  eventKitDocument,
} from './documents.ts';
import { EventKitChangingError } from './errors.ts';
import { EventKitChanges } from './eventkit-changes.ts';

const attempts = 5;

// The accounts and calendars a read covers; leaving both out reads all of them.
export type EventKitQuery = {
  readonly accountIds?: readonly string[];
  readonly calendarIds?: readonly string[];
};

export type Collections = {
  readonly accounts: readonly AccountDocument[];
  readonly calendars: readonly CalendarDocument[];
};

// One EventKit entity type, read through the helper process. Reading, retrying
// until the store holds still, scoping and watching are the same for events
// and reminders; a store supplies its entity, its own request fields, how its
// items group, and its access failure.
export abstract class EventKitStore<Query extends EventKitQuery, Contents> {
  protected abstract readonly entity: 'events' | 'reminders';
  // What the helper writes to stderr when access to the entity is missing.
  protected abstract readonly accessMarker: string;
  // The privacy service of macOS that grants the entity.
  protected abstract readonly service: Calendars | Reminders;
  // The compiled helper (helper/*.swift). Its host decides where it lives:
  // beside this package's dist, or beside a bundled server.
  readonly #helper: string;
  // The helper's whole environment, which its host gives. TZ names the time
  // zone whose days give an all-day item its dates.
  readonly #environment: NodeJS.ProcessEnv;

  constructor(helper: string, { env }: { env: NodeJS.ProcessEnv }) {
    this.#helper = helper;
    this.#environment = env;
  }

  // signal stops the helper, and the read rejects with its reason.
  async read(query: Query, signal: AbortSignal | undefined): Promise<Contents> {
    return this.#consistent(async () => {
      const documents = await this.#documents(
        query,
        this.request(query),
        signal,
      );
      return this.contents(scoped(query, documents), documents);
    });
  }

  // The accounts and calendars read(query) returns, without their items or a
  // window: a short read, which a store too busy for the whole read holds
  // still for.
  async collections(
    query: EventKitQuery,
    signal: AbortSignal | undefined,
  ): Promise<Collections> {
    return this.#consistent(async () =>
      scoped(
        query,
        await this.#documents(query, { collectionsOnly: true }, signal),
      ),
    );
  }

  // The changes of the store, as a gauge whose first read starts a helper
  // that watches it.
  changes(): EventKitChanges {
    return new EventKitChanges((signal) => this.watch(signal));
  }

  // Yields once the subscription is confirmed, then once per store change.
  async *watch(signal: AbortSignal): AsyncGenerator<void> {
    try {
      for await (const message of this.#lines(['watch', this.entity], signal)) {
        if (message !== 'changed')
          throw new TypeError(
            'EventKit watcher returned an invalid notification',
          );
        yield;
      }
      if (!signal.aborted)
        throw new Error('EventKit watcher stopped unexpectedly');
    } catch (error) {
      throw this.failure(error);
    }
  }

  protected abstract request(
    query: Query,
  ): Omit<HelperRequest, 'entity' | 'accountIds' | 'collectionIds'>;

  protected abstract contents(
    collections: Collections,
    documents: readonly EventKitDocument[],
  ): Contents;

  protected abstract accessDenied(cause: unknown): Error;

  protected failure(error: unknown): unknown {
    return helperStderr(error).includes(this.accessMarker)
      ? this.accessDenied(error)
      : error;
  }

  // EventKit has no read transaction. The helper fails a read with
  // EVENTKIT_CHANGED when the store changed while it read, and the read runs
  // again.
  async #consistent<T>(readOnce: () => Promise<T>): Promise<T> {
    for (let attempt = 1; attempt <= attempts; attempt++)
      try {
        return await readOnce();
      } catch (error) {
        if (!helperStderr(error).includes('EVENTKIT_CHANGED')) throw error;
      }
    throw new EventKitChangingError(this.entity, attempts);
  }

  async #documents(
    query: EventKitQuery,
    request: Omit<HelperRequest, 'entity' | 'accountIds' | 'collectionIds'>,
    signal: AbortSignal | undefined,
  ): Promise<EventKitDocument[]> {
    const documents = await Array.fromAsync(
      this.#lines(
        [
          'read',
          JSON.stringify({
            entity: this.entity,
            ...request,
            accountIds: query.accountIds,
            collectionIds: query.calendarIds,
          } satisfies HelperRequest),
        ],
        signal,
      ),
      (line) => inContentOrder(parseDocument(line)),
    ).catch((error: unknown) => {
      throw this.failure(error);
    });
    // The stopped helper ends its lines quietly; what it wrote is not a
    // whole read.
    signal?.throwIfAborted();
    return documents;
  }

  // The helper's lines. A helper that finds the entity not decided, or granted
  // for writing only, fails without asking, since macOS shows its prompt only
  // to a program that may prompt: the store asks through tcc, and the helper
  // runs again with whatever the user answered.
  async *#lines(
    args: readonly string[],
    signal: AbortSignal | undefined,
  ): AsyncGenerator<string> {
    try {
      yield* this.#helperLines(args, signal);
    } catch (error) {
      const stderr = helperStderr(error);
      if (!stderr.includes(this.accessMarker) || !askable.test(stderr))
        throw error;
      // A read with no signal waits for the user's answer.
      await this.service.request({
        signal: signal ?? new AbortController().signal,
      });
      yield* this.#helperLines(args, signal);
    }
  }

  // Each stdout line of the helper as it arrives. A helper that ends other
  // than with exit code 0 rejects with its ExitError, unless the signal
  // stopped it.
  async *#helperLines(
    args: readonly string[],
    signal: AbortSignal | undefined,
  ): AsyncGenerator<string> {
    const command = new Command(this.#helper, args, {
      env: this.#environment,
      clock: globalThis,
    });
    let started: Process<'ignore', 'pipe', 'pipe'>;
    try {
      started = await command.start({ stdin: 'ignore', signal });
    } catch (error) {
      // A stopped helper ends its lines quietly.
      if (signal?.aborted === true && error === signal.reason) return;
      throw error;
    }
    await using helper = started;
    yield* helper.lines();
    const end = await helper.ended;
    if (signal?.aborted !== true && end.exitCode !== 0)
      throw new ExitError(helper.name, {
        ...end,
        stderr: helper.stderrTail(),
      });
  }
}

// The statuses macOS still shows its prompt for: EKAuthorizationStatus
// notDetermined (0) and writeOnly (4), as the helper writes them.
const askable = /status=[04]$/m;

export function helperStderr(error: unknown): string {
  return Error.isError(error) &&
    'stderr' in error &&
    typeof error.stderr === 'string'
    ? error.stderr
    : '';
}

// The helper writes every account and calendar of the entity. A scoped read
// keeps the calendars it selected and the accounts the query names; a calendar
// scope also drops the accounts that own no selected calendar.
function scoped(
  query: EventKitQuery,
  documents: readonly EventKitDocument[],
): Collections {
  const accounts = documents.filter((document) => document.type === 'account');
  const calendars = documents.filter(
    (document) => document.type === 'calendar',
  );
  if (query.accountIds === undefined && query.calendarIds === undefined)
    return { accounts, calendars: calendars.map(withoutSelection) };
  const selected = calendars
    .filter((calendar) => calendar.selected)
    .map(withoutSelection);
  return {
    accounts: accounts.filter(
      (account) =>
        (query.accountIds?.includes(account.id) ?? true) &&
        (query.calendarIds === undefined ||
          selected.some((calendar) => calendar.accountId === account.id)),
    ),
    calendars: selected,
  };
}

function withoutSelection({
  selected,
  ...calendar
}: HelperCalendarDocument): CalendarDocument {
  return calendar;
}

// EventKit returns an item's attendees and alarms in a different order in
// each process (verified live), so they are sorted by their content. A reply
// changes an attendee's status, so status does not order attendees. Alarms
// sort in firing order: relative alarms by offset, then absolute alarms by
// date.
function inContentOrder(document: EventKitDocument): EventKitDocument {
  if (!('attendees' in document)) return document;
  return {
    ...document,
    attendees: sorted(document.attendees, (attendee) => [
      attendee.url,
      attendee.name ?? null,
      attendee.role,
      attendee.participantType,
    ]),
    alarms: sorted(document.alarms, (alarm) => [
      alarm.absoluteMs ?? null,
      alarm.relativeOffset,
      alarm.alarmType,
      alarm.emailAddress ?? null,
      alarm.soundName ?? null,
      alarm.proximity,
      alarm.location?.title ?? null,
      alarm.location?.latitude ?? null,
      alarm.location?.longitude ?? null,
      alarm.location?.radius ?? null,
    ]),
  };
}

type SortKey = readonly (string | number | null)[];

function sorted<T>(values: readonly T[], key: (value: T) => SortKey): T[] {
  return values.toSorted((a, b) => compareKeys(key(a), key(b)));
}

// Compares part by part: null first, numbers by value, strings by code point.
function compareKeys(a: SortKey, b: SortKey): number {
  for (const [index, left] of a.entries()) {
    const right = b[index];
    if (left === right) continue;
    if (left === null) return -1;
    if (right === null) return 1;
    if (typeof left === 'number' && typeof right === 'number')
      return left - right;
    return String(left) < String(right) ? -1 : 1;
  }
  return 0;
}

// The document of one line that the helper wrote. A line of another shape is
// an error that names the document and the field.
function parseDocument(line: string): EventKitDocument {
  const written: unknown = JSON.parse(line);
  const parsed = eventKitDocument.safeParse(written);
  if (parsed.success) return parsed.data;
  const type =
    typeof written === 'object' && written !== null && 'type' in written
      ? String(written.type)
      : 'document';
  const path = parsed.error.issues[0]?.path ?? [];
  throw new TypeError(
    `The EventKit helper wrote an invalid ${[type, ...path].join('.')}`,
    { cause: parsed.error },
  );
}

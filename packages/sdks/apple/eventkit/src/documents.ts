import { z } from 'zod';

// What the eventkit helper reads as its `read` argument.
export type HelperRequest = {
  readonly entity: 'events' | 'reminders';
  // Write only the accounts and calendars, without their items or a window.
  readonly collectionsOnly?: true;
  // Calendar's UTC interval, as canonical ISO timestamps.
  readonly startAt?: string;
  readonly endAt?: string;
  // Export each event item's iCalendar data through private EventKit API.
  readonly ics?: boolean;
  readonly accountIds?: readonly string[];
  readonly collectionIds?: readonly string[];
};

// What the eventkit helper writes, one document per line. Dates are epoch
// milliseconds; `…Day` fields are local yyyy-MM-dd dates. A field the helper
// leaves out is null.

const accountDocument = z
  .object({
    type: z.literal('account'),
    id: z.string(),
    name: z.string(),
    sourceType: z.number(),
    isDelegate: z.boolean(),
  })
  .readonly();
export type AccountDocument = z.infer<typeof accountDocument>;

const calendarDocument = z
  .object({
    type: z.literal('calendar'),
    id: z.string(),
    accountId: z.string().optional(),
    name: z.string(),
    calendarType: z.number(),
    writable: z.boolean(),
    subscribed: z.boolean(),
    immutable: z.boolean(),
    color: z
      .tuple([z.number(), z.number(), z.number(), z.number()])
      .readonly()
      .optional(),
    supportedAvailabilities: z.number(),
    allowedEntityTypes: z.number(),
    // Calendar.app's description of an event calendar.
    notes: z.string().optional(),
  })
  .readonly();
export type CalendarDocument = z.infer<typeof calendarDocument>;

// The helper writes every calendar of the entity and marks the ones inside the
// read's account and calendar scope; a store returns only those.
const helperCalendarDocument = z
  .object({
    ...calendarDocument.unwrap().shape,
    selected: z.boolean(),
  })
  .readonly();
export type HelperCalendarDocument = z.infer<typeof helperCalendarDocument>;

const locationDocument = z
  .object({
    title: z.string().optional(),
    latitude: z.number().optional(),
    longitude: z.number().optional(),
    radius: z.number(),
  })
  .readonly();
export type LocationDocument = z.infer<typeof locationDocument>;

const participantDocument = z
  .object({
    name: z.string().optional(),
    url: z.string(),
    status: z.number(),
    role: z.number(),
    participantType: z.number(),
    isCurrentUser: z.boolean(),
  })
  .readonly();
export type ParticipantDocument = z.infer<typeof participantDocument>;

const alarmDocument = z
  .object({
    alarmType: z.number(),
    relativeOffset: z.number(),
    absoluteMs: z.number().optional(),
    emailAddress: z.string().optional(),
    soundName: z.string().optional(),
    proximity: z.number(),
    location: locationDocument.optional(),
  })
  .readonly();
export type AlarmDocument = z.infer<typeof alarmDocument>;

const recurrenceRuleDocument = z
  .object({
    calendarIdentifier: z.string().optional(),
    frequency: z.number(),
    interval: z.number(),
    firstDayOfWeek: z.number(),
    end: z
      .object({
        endMs: z.number().optional(),
        occurrenceCount: z.number(),
      })
      .readonly()
      .optional(),
    daysOfTheWeek: z
      .array(
        z
          .object({
            day: z.number(),
            weekNumber: z.number(),
          })
          .readonly(),
      )
      .readonly(),
    daysOfTheMonth: z.array(z.number()).readonly(),
    daysOfTheYear: z.array(z.number()).readonly(),
    weeksOfTheYear: z.array(z.number()).readonly(),
    monthsOfTheYear: z.array(z.number()).readonly(),
    setPositions: z.array(z.number()).readonly(),
  })
  .readonly();
export type RecurrenceRuleDocument = z.infer<typeof recurrenceRuleDocument>;

// Parts every calendar item carries, event or reminder.
const calendarItem = {
  attendees: z.array(participantDocument).readonly(),
  alarms: z.array(alarmDocument).readonly(),
  recurrenceRules: z.array(recurrenceRuleDocument).readonly(),
};

const occurrenceDocument = z
  .object({
    ...calendarItem,
    type: z.literal('occurrence'),
    calendarId: z.string(),
    calendarItemId: z.string(),
    // The item of the series a moved (detached) occurrence belongs to, which
    // EventKit gives an item of its own; absent for any other occurrence, and
    // for a moved one whose series the helper cannot single out.
    seriesItemId: z.string().optional(),
    // The series' iCalendar UID, shared by every occurrence of the series.
    externalId: z.string().optional(),
    nativeEventId: z.string().optional(),
    name: z.string().optional(),
    body: z.string().optional(),
    location: z.string().optional(),
    url: z.string().optional(),
    startMs: z.number(),
    endMs: z.number(),
    startDay: z.string(),
    endDay: z.string(),
    allDay: z.boolean(),
    timeZone: z.string().optional(),
    createdMs: z.number().optional(),
    modifiedMs: z.number().optional(),
    occurrenceMs: z.number().optional(),
    occurrenceDay: z.string().optional(),
    detached: z.boolean(),
    status: z.number(),
    availability: z.number(),
    birthdayContactId: z.string().optional(),
    place: locationDocument.optional(),
    organizer: participantDocument.optional(),
  })
  .readonly();
export type OccurrenceDocument = z.infer<typeof occurrenceDocument>;

const icsDocument = z
  .object({
    type: z.literal('ics'),
    calendarId: z.string(),
    calendarItemId: z.string(),
    recurring: z.boolean(),
    // Base64 iCalendar export of the native item, series included.
    ics: z.string(),
  })
  .readonly();
export type IcsDocument = z.infer<typeof icsDocument>;

const dateComponentsDocument = z
  .object({
    calendarIdentifier: z.string().optional(),
    timeZone: z.string().optional(),
    era: z.number().optional(),
    year: z.number().optional(),
    month: z.number().optional(),
    day: z.number().optional(),
    hour: z.number().optional(),
    minute: z.number().optional(),
    second: z.number().optional(),
    nanosecond: z.number().optional(),
    weekday: z.number().optional(),
    weekdayOrdinal: z.number().optional(),
    quarter: z.number().optional(),
    weekOfMonth: z.number().optional(),
    weekOfYear: z.number().optional(),
    yearForWeekOfYear: z.number().optional(),
    dayOfYear: z.number().optional(),
    leapMonth: z.boolean(),
    repeatedDay: z.boolean(),
  })
  .readonly();
export type DateComponentsDocument = z.infer<typeof dateComponentsDocument>;

const reminderDocument = z
  .object({
    ...calendarItem,
    type: z.literal('reminder'),
    id: z.string(),
    listId: z.string(),
    externalId: z.string().optional(),
    name: z.string().optional(),
    body: z.string().optional(),
    location: z.string().optional(),
    url: z.string().optional(),
    timeZone: z.string().optional(),
    createdMs: z.number().optional(),
    modifiedMs: z.number().optional(),
    completed: z.boolean(),
    completedMs: z.number().optional(),
    priority: z.number(),
    start: dateComponentsDocument.optional(),
    due: dateComponentsDocument.optional(),
  })
  .readonly();
export type ReminderDocument = z.infer<typeof reminderDocument>;

// One line the helper writes.
export const eventKitDocument = z.discriminatedUnion('type', [
  accountDocument,
  helperCalendarDocument,
  occurrenceDocument,
  icsDocument,
  reminderDocument,
]);
export type EventKitDocument = z.infer<typeof eventKitDocument>;

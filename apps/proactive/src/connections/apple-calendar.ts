import { fileURLToPath } from 'node:url';

import { Connection, Copy } from '@eltjs/elt';
import { PostgresDestination } from '@eltjs/elt-postgresql';
import { CalendarStore } from '@eltjs/sdk-apple-eventkit';
import { AppleCalendarSource } from '@eltjs/source-apple-calendar/apple-calendar-source';

import { warehouseUrl } from '../warehouse.ts';

const endAt = new Date();
endAt.setUTCFullYear(endAt.getUTCFullYear() + 1);
const source = new AppleCalendarSource({
  store: new CalendarStore(
    fileURLToPath(
      import.meta.resolve('@eltjs/sdk-apple-eventkit/eventkit-helper'),
    ),
    { env: process.env },
  ),
  startAt: new Date().toISOString(),
  endAt: endAt.toISOString(),
});
const destination = new PostgresDestination({ url: warehouseUrl });

export default new Connection({
  name: 'apple-calendar',
  source,
  destination,
  steps: [
    new Copy(source.calendars, destination.table('calendar_calendars'), {
      id: 'calendar:calendars',
      syncMode: 'incremental',
      destinationSyncMode: 'append_dedup',
    }),
    new Copy(source.events, destination.table('calendar_events'), {
      id: 'calendar:events',
      syncMode: 'incremental',
      destinationSyncMode: 'append_dedup',
    }),
    new Copy(source.attendees, destination.table('calendar_attendees'), {
      id: 'calendar:attendees',
      syncMode: 'incremental',
      destinationSyncMode: 'append_dedup',
    }),
  ],
});

# Recipe: Load the history of two browsers

**Use case.** You want the visits and the bookmarks of Dia and of Chrome in one SQLite file. You also want to sync again later, and write only the rows that changed.

**What you need.** Dia and Chrome on this Mac. Dia can run. The program uses one `ChromiumSource` for each browser, each in a connection of its own, and one SQLite destination. The source needs no Full Disk Access.

## What the program does

1. **The first pass loads each visit and bookmark of each profile.** Each browser writes to its own tables.
2. **The second pass writes nothing.** The snapshot diff finds no new, changed or deleted row.
3. **The program counts the visits.** It shows how many visits of each browser are older than 90 days. Chrome removes those visits, and Dia keeps them. The program does not show titles or URLs.

## The program

```ts title="load-the-history-of-two-browsers.ts"
import { homedir } from 'node:os';
import { join } from 'node:path';

import { SemaphoreSlim } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { open } from '@zukhruf/sqlite-open';

import { Connection, Copy, Pipeline } from '@eltjs/elt';
import {
  SQLiteDestination,
  SQLiteSyncHistory,
  warehouse,
} from '@eltjs/elt-sqlite';
import { chrome, dia } from '@eltjs/sdk-chromium-browser';
import { ChromiumSource } from '@eltjs/source-chromium-browser/chromium-source';

await using folder = await new TemporaryFiles().directory('chromium-');
const path = join(folder.path, 'browsers.sqlite');
const destination = new SQLiteDestination({ path });
// The host applies the warehouse declaration before the first pass.
{
  using database = open(destination.path);
  warehouse.apply(database, { rows: 'keep' });
}
const connections = [dia, chrome].map((browser) => {
  const source = new ChromiumSource({ browser, home: homedir() });
  return new Connection({
    name: browser.id,
    source,
    destination,
    steps: [source.historyVisits, source.bookmarks].map(
      (stream) =>
        new Copy(stream, destination.table(`${browser.id}_${stream.name}`), {
          id: `${browser.id}:${stream.name}`,
          syncMode: 'incremental',
          destinationSyncMode: 'append_dedup',
        }),
    ),
  });
});
const pipeline = new Pipeline({
  history: new SQLiteSyncHistory(),
  connections,
  clock: globalThis,
  admission: new SemaphoreSlim(2),
});

for (const pass of ['first', 'second']) {
  const results = await pipeline.run();
  console.log(`${pass} pass:`);
  for (const { copy, count, deleted } of results)
    console.log(`  ${copy.id}: ${count} written, ${deleted} deleted`);
}

const database = open(path, { readOnly: true });
console.table(
  database
    .prepare(
      `SELECT 'dia' AS browser, count(*) AS visits,
         count(*) FILTER (WHERE visitedAt < strftime('%Y-%m-%dT%H:%M:%SZ', 'now', '-90 days')) AS olderThan90Days
       FROM dia_historyVisits
       UNION ALL
       SELECT 'chrome', count(*),
         count(*) FILTER (WHERE visitedAt < strftime('%Y-%m-%dT%H:%M:%SZ', 'now', '-90 days'))
       FROM chrome_historyVisits`,
    )
    .all(),
);
database.close();
```

## The output

Run it with `node load-the-history-of-two-browsers.ts` from a folder where the `@eltjs` packages resolve. On 2026-12-02, on macOS 27.2.1, with Dia running and Chrome closed, the output was:

```text
first pass:
  dia:historyVisits: 90767 written, 0 deleted
  dia:bookmarks: 955 written, 0 deleted
  chrome:historyVisits: 325 written, 0 deleted
  chrome:bookmarks: 574 written, 0 deleted
second pass:
  dia:historyVisits: 0 written, 0 deleted
  dia:bookmarks: 0 written, 0 deleted
  chrome:historyVisits: 0 written, 0 deleted
  chrome:bookmarks: 0 written, 0 deleted
┌─────────┬──────────┬────────┬─────────────────┐
│ (index) │ browser  │ visits │ olderThan90Days │
├─────────┼──────────┼────────┼─────────────────┤
│ 0       │ 'dia'    │ 90767  │ 80969           │
│ 1       │ 'chrome' │ 325    │ 0               │
└─────────┴──────────┴────────┴─────────────────┘
```

## What to know

- **The host applies the warehouse declaration before the first pass.** `warehouse.apply(database, { rows: 'keep' })` of elt-sqlite makes the fixed tables and views of the file: the commit numbering, the sync history and the catalog. The checkpoint store makes its own two tables at the first load. A load, the sync history and the refresh of a view or computed dataset only check them, and throw `SchemaDriftError` when one is missing or stale ([elt-sqlite](../../../../../destinations/sqlite/README.md#checkpoints)).
- Dia held its History in exclusive locking mode while the program ran. The source read a checked copy of it.
- Chrome removes old history, so its `historyVisits` has `expiresAt`. A visit that Chrome removes after 90 days stays in the table. Dia's `historyVisits` has no `expiresAt`, and a visit that the user removes is deleted.
- Each browser has its own checkpoints, because each source has its own identity (`chromium:dia`, `chromium:chrome`).

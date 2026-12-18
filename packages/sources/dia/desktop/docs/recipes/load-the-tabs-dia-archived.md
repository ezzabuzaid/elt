# Recipe: Load the tabs that Dia archived

**Use case.** You want to query the tabs that Dia archived on this Mac with SQL. You also want to sync again later, and write only the tabs that changed.

**What you need.** Dia on this Mac, and a `DiaDesktopSource` in a pipeline with a SQLite destination, which keeps its checkpoints. The source needs no Full Disk Access.

## What the program does

1. **The host applies the warehouse declaration.** `warehouse.apply(database, { rows: 'keep' })` of elt-sqlite makes the fixed tables and views of the new file: the commit numbering, the sync history and the catalog. The checkpoint store makes its own two tables at the first load. A load, the sync history and the refresh of a view or computed dataset only check them, and throw `SchemaDriftError` when one is missing or stale ([elt-sqlite](../../../../../destinations/sqlite/README.md#checkpoints)).
2. **The first pass loads each archived tab.** It writes one row for each tab of each profile.
3. **The second pass writes nothing.** The archive did not change, so the snapshot diff finds no new or changed tab.
4. **The program counts the tabs.** It shows the count of each profile and variant, and the oldest archive date. It does not show titles or URLs.

## The program

```ts title="load-the-tabs-dia-archived.ts"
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
import { DiaDesktopSource } from '@eltjs/source-dia-desktop/dia-desktop-source';

await using folder = await new TemporaryFiles().directory('dia-');
const path = join(folder.path, 'dia.sqlite');
const source = new DiaDesktopSource({ home: homedir() });
const destination = new SQLiteDestination({ path });
// The host applies the warehouse declaration before the first pass.
{
  using database = open(destination.path);
  warehouse.apply(database, { rows: 'keep' });
}
const pipeline = new Pipeline({
  history: new SQLiteSyncHistory(),
  connections: [
    new Connection({
      name: 'dia',
      source,
      destination,
      steps: [
        new Copy(source.archivedTabs, destination.table('archivedTabs'), {
          id: 'archivedTabs',
          syncMode: 'incremental',
          destinationSyncMode: 'append_dedup',
        }),
      ],
    }),
  ],
  clock: globalThis,
  admission: new SemaphoreSlim(1),
});

for (const pass of ['first', 'second']) {
  const [result] = await pipeline.run();
  console.log(
    `${pass} pass: ${result?.count} written, ${result?.deleted} deleted`,
  );
}

const database = open(path, { readOnly: true });
console.table(
  database
    .prepare(
      'SELECT profileId, kind, count(*) AS tabs, min(archivedAt) AS oldest FROM archivedTabs GROUP BY profileId, kind ORDER BY profileId, kind',
    )
    .all(),
);
database.close();
```

## The output

Run it with `node load-the-tabs-dia-archived.ts`. On 2026-12-02, with Dia 1.59.0, the output was:

```text
first pass: 2481 written, 0 deleted
second pass: 0 written, 0 deleted
┌─────────┬─────────────┬──────────────┬──────┬───────────────────────────────┐
│ (index) │ profileId   │ kind         │ tabs │ oldest                        │
├─────────┼─────────────┼──────────────┼──────┼───────────────────────────────┤
│ 0       │ 'Default'   │ 'supertab'   │ 5    │ '2026-10-03T11:09:39.630019Z' │
│ 1       │ 'Default'   │ 'webContent' │ 2244 │ '2026-10-03T12:47:15.105546Z' │
│ 2       │ 'Profile 1' │ 'webContent' │ 59   │ '2026-10-05T13:13:58.950682Z' │
│ 3       │ 'Profile 4' │ 'webContent' │ 14   │ '2026-10-05T13:13:58.809614Z' │
│ 4       │ 'Profile 5' │ 'supertab'   │ 1    │ '2026-10-28T19:26:16.598681Z' │
│ 5       │ 'Profile 5' │ 'webContent' │ 86   │ '2026-10-05T13:13:59.131460Z' │
│ 6       │ 'Profile 6' │ 'webContent' │ 72   │ '2026-10-05T13:13:59.269999Z' │
└─────────┴─────────────┴──────────────┴──────┴───────────────────────────────┘
```

The archive held tabs from about the last 60 days. Dia removes older tabs from its archive. A later pass keeps their rows ([ADR 0001](../adr/0001-an-archived-tab-stays-after-dia-removes-it.md)).

# Load the sidebar and count it by profile and section

A user wants to know what Arc's sidebar holds before an agent reads it: how many tabs, folders and notes each profile has, pinned, unpinned and in favorites. This program loads the sidebar file of this Mac into a SQLite file in a temporary folder, runs a second pass to show that a pass with no change writes nothing, and counts the items. It prints no URL and no title.

```ts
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
import { ArcDesktopSource } from '@eltjs/source-arc-desktop/arc-desktop-source';

await using folder = await new TemporaryFiles().directory('arc-');
const source = new ArcDesktopSource({ home: homedir() });
const destination = new SQLiteDestination({
  path: join(folder.path, 'arc.sqlite'),
});
// The host applies the warehouse declaration before the first pass.
{
  using database = open(destination.path);
  warehouse.apply(database, { rows: 'keep' });
}
const pipeline = new Pipeline({
  history: new SQLiteSyncHistory(),
  connections: [
    new Connection({
      name: 'arc',
      source,
      destination,
      steps: [source.spaces, source.sidebarItems].map(
        (stream) =>
          new Copy(stream, destination.table(stream.name), {
            id: stream.name,
            syncMode: 'incremental',
            destinationSyncMode: 'append_dedup',
          }),
      ),
    }),
  ],
  clock: globalThis,
  admission: new SemaphoreSlim(1),
});

for (const pass of ['first', 'second'])
  for (const { copy, count, deleted } of await pipeline.run())
    console.log(pass, copy.from.name, { count, deleted });

using database = open(join(folder.path, 'arc.sqlite'), {
  readOnly: true,
});
console.table(
  database
    .prepare(
      `SELECT profileId, section, kind, count(*) AS items
       FROM sidebarItems GROUP BY profileId, section, kind
       ORDER BY profileId, section, kind`,
    )
    .all(),
);
```

Output on 2026-11-29, on this Mac:

```text
first spaces { count: 9, deleted: 0 }
first sidebarItems { count: 875, deleted: 0 }
second spaces { count: 0, deleted: 0 }
second sidebarItems { count: 0, deleted: 0 }
┌─────────┬─────────────┬─────────────┬─────────────┬───────┐
│ (index) │ profileId   │ section     │ kind        │ items │
├─────────┼─────────────┼─────────────┼─────────────┼───────┤
│ 0       │ 'Default'   │ 'favorites' │ 'tab'       │ 4     │
│ 1       │ 'Default'   │ 'pinned'    │ 'folder'    │ 101   │
│ 2       │ 'Default'   │ 'pinned'    │ 'note'      │ 14    │
│ 3       │ 'Default'   │ 'pinned'    │ 'splitView' │ 1     │
│ 4       │ 'Default'   │ 'pinned'    │ 'tab'       │ 723   │
│ 5       │ 'Default'   │ 'unpinned'  │ 'tab'       │ 30    │
│ 6       │ 'Profile 2' │ 'favorites' │ 'tab'       │ 2     │
└─────────┴─────────────┴─────────────┴─────────────┴───────┘
```

- `Profile 2` has favorites and no space. Its favorites have `spaceId` null.
- The second pass writes nothing, because the sidebar file did not change.
- The program deletes the temporary folder, and the copy of the sidebar in it, when it ends.
- **The host applies the warehouse declaration before the first pass.** `warehouse.apply(database, { rows: 'keep' })` of elt-sqlite makes the fixed tables and views of the file: the commit numbering, the sync history and the catalog. The checkpoint store makes its own two tables at the first load. A load, the sync history and the refresh of a view or computed dataset only check them, and throw `SchemaDriftError` when one is missing or stale ([elt-sqlite](../../../../../destinations/sqlite/README.md#checkpoints)).

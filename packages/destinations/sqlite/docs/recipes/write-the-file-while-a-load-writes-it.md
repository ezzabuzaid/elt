# Recipe: Write the file while a load writes it

**Use case.** A host writes the SQLite file while a pipeline loads into it: it applies a changed warehouse declaration, refreshes a derived dataset of another package, or writes a table of its own. SQLite lets one connection write at a time, so the host waits for the commit of the load. `open` of `@zukhruf/sqlite-open` waits 5 seconds (its busy timeout), and then fails with "database is locked". A long commit of a load, such as an overwrite of a large table, takes longer.

**What you need.** A `SQLiteDestination`, `open` of `@zukhruf/sqlite-open`, and `sqlite3`, which stands in for a long commit.

## The steps

1. Open each host connection that writes the file with `open(path, { timeout: 30_000 })`, the 30 seconds that each connection of the destination waits.
2. Give no `timeout: undefined`: an option that is there but undefined sets no wait at all.

## The program

`sqlite3` holds the write lock of the file for 7 seconds. During that time the host writes a row, first with the default wait and then with 30 seconds.

```ts title="write-while-a-load-writes.ts"
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';

import { SemaphoreSlim } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { open } from '@zukhruf/sqlite-open';

import {
  Catalog,
  Connection,
  Copy,
  type CopyConfiguration,
  Pipeline,
  Source,
  Stream,
} from '@eltjs/elt';
import {
  SQLiteDestination,
  SQLiteSyncHistory,
  warehouse,
} from '@eltjs/elt-sqlite';

const prices = new Stream({
  name: 'prices',
  jsonSchema: {
    type: 'object',
    description: 'The price of each product in the shop.',
    properties: {
      sku: { type: 'string', description: 'Product code.' },
      price: { type: 'integer', description: 'Price in cents.' },
    },
    required: ['sku', 'price'],
  },
  primaryKey: ['sku'],
  supportedSyncModes: ['full_refresh'],
});

class Prices extends Source {
  readonly identity = 'prices';
  protected readonly catalog = new Catalog([prices]);

  override coverage() {
    return { description: 'Prices', selection: {} };
  }

  override async currentAsOf() {
    return null;
  }

  override changeSignals() {
    return [];
  }

  protected override async open() {
    return new AsyncDisposableStack();
  }

  protected override async *extract(_configuration: CopyConfiguration) {
    yield { stream: 'prices', data: { sku: 'tea', price: 300 } };
    yield { stream: 'prices', data: { sku: 'milk', price: 120 } };
  }
}

const pass = (destination: SQLiteDestination) =>
  new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name: 'shop',
        source: new Prices(),
        destination,
        steps: [
          new Copy(prices, destination.table('prices'), {
            id: 'prices',
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite',
          }),
        ],
      }),
    ],
    admission: new SemaphoreSlim(1),
  }).run();

await using scratch = await new TemporaryFiles().directory('elt-busy-');
const destination = new SQLiteDestination({
  path: join(scratch.path, 'shop.sqlite'),
});
{
  using database = open(destination.path, { timeout: 30_000 });
  warehouse.apply(database, { rows: 'keep' });
  database.exec('CREATE TABLE "notes" ("sku" TEXT, "note" TEXT)');
}
await pass(destination);

// Another writer holds the write lock of the file for 7 seconds, as a long
// commit of a load does.
async function whileLocked(write: () => void) {
  const writer = spawn('sqlite3', [
    destination.path,
    'BEGIN IMMEDIATE',
    '.shell sleep 7',
    'COMMIT',
  ]);
  await delay(500);
  const started = performance.now();
  try {
    write();
    return `wrote after ${Math.round((performance.now() - started) / 1000)} s`;
  } catch (error) {
    if (!Error.isError(error)) throw error;
    return `${error.message} after ${Math.round((performance.now() - started) / 1000)} s`;
  } finally {
    await once(writer, 'exit');
  }
}

console.log(
  'open(path):',
  await whileLocked(() => {
    using database = open(destination.path);
    database
      .prepare('INSERT INTO "notes" VALUES (?, ?)')
      .run('tea', 'Back in stock');
  }),
);
console.log(
  'open(path, { timeout: 30_000 }):',
  await whileLocked(() => {
    using database = open(destination.path, { timeout: 30_000 });
    database
      .prepare('INSERT INTO "notes" VALUES (?, ?)')
      .run('tea', 'Back in stock');
  }),
);
```

Run it from the workspace root with Node.js 26, with `sqlite3` on the `PATH`:

```sh
node write-while-a-load-writes.ts
```

Output (the seconds change a little from run to run):

```
open(path): database is locked after 5 s
open(path, { timeout: 30_000 }): wrote after 7 s
```

## What the output shows

With the default, the host fails after 5 seconds, while the other commit still runs. With 30 seconds, it waits for the commit, and writes after 7 seconds.

## Things to know

- **Readers do not wait.** The file has a write-ahead log, so a reader never waits for a commit, and a commit never waits for a reader: [Read the file while a load writes it or after it stopped](./read-the-file-while-a-load-writes-it-or-after-it-stopped.md).
- **The connections of the destination wait 30 seconds** ([README, Locks and commits](../../README.md#locks-and-commits)).

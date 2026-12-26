# Recipe: Read the file while a load writes it or after it stopped

**Use case.** An agent reads the SQLite file while a pass writes it, or right after a pass was killed in the middle of a commit. The destination opens the file with a write-ahead log (WAL): a commit goes to the `-wal` file, and readers read the last commit. With a rollback journal, SQLite copies each page to a `-journal` file before it changes the page: a large commit locks readers out, and a killed commit leaves a hot journal that only a connection that can write may roll back. A host that opens the file with `RollbackJournal` of `@zukhruf/sqlite-open` changes the journal of the file for every connection.

**What you need.** A `SQLiteDestination`, `open` of `@zukhruf/sqlite-open`, and a current `sqlite3`, such as Homebrew's 3.54.1. It stands in for a large commit.

## The steps

1. Open the file with `open(path)` to apply the warehouse. Its journal is `WriteAheadLog`, the default of `open`, the same as the destination's.
2. Do not open the file with `RollbackJournal`.
3. Read with `open(path, { readOnly: true })`, or with `sqlite3 -readonly` of a current SQLite. The reader needs no step after a killed pass.

## The program

For each journal, the program loads two prices, starts a commit of 2,000 rows in `sqlite3` with a cache of 5 pages, reads during it, kills `sqlite3`, and reads again.

```ts title="read-while-a-load-writes.ts"
import { execFileSync, spawn } from 'node:child_process';
import { once } from 'node:events';
import { existsSync, mkdirSync } from 'node:fs';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';

import { SemaphoreSlim } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { RollbackJournal, open } from '@zukhruf/sqlite-open';

import {
  Catalog,
  Connection,
  Copy,
  type CopyConfiguration,
  Pipeline,
  Source,
  Stream,
  type Upstream,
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

  override async upstream(): Promise<Upstream> {
    return { kind: 'live' };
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

function read(path: string): string {
  try {
    return execFileSync(
      'sqlite3',
      ['-readonly', path, "SELECT count(*) || ' prices' FROM prices"],
      { encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] },
    ).trim();
  } catch (error) {
    if (Error.isError(error) && 'stderr' in error)
      return String(error.stderr).trim();
    throw error;
  }
}

await using scratch = await new TemporaryFiles().directory('elt-stopped-');

for (const journal of ['write-ahead log', 'rollback journal']) {
  const folder = join(scratch.path, journal.replace(' ', '-'));
  mkdirSync(folder);
  const destination = new SQLiteDestination({
    path: join(folder, 'shop.sqlite'),
  });
  {
    using database = open(destination.path);
    warehouse.apply(database, { rows: 'keep' });
    database.exec('CREATE TABLE "notes" ("sku" TEXT, "note" BLOB)');
  }
  await pass(destination);
  // A host that opens the file with a rollback journal changes the journal
  // of the file for every connection.
  if (journal === 'rollback journal')
    open(destination.path, { journal: new RollbackJournal() }).close();

  // A writer in the middle of a large commit, which then is killed.
  const writer = spawn('sqlite3', [
    destination.path,
    'PRAGMA cache_size = 5',
    'BEGIN IMMEDIATE',
    `INSERT INTO "notes" WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 2000) SELECT 'tea', randomblob(1000) FROM n`,
    '.shell sleep 30',
    'COMMIT',
  ]);
  await delay(1000);
  console.log(`${journal}, while it writes:`, read(destination.path));
  writer.kill('SIGKILL');
  await once(writer, 'exit');
  const left = existsSync(`${destination.path}-journal`)
    ? ' (a -journal file is left)'
    : '';
  console.log(
    `${journal}, after it was killed:`,
    `${read(destination.path)}${left}`,
  );
}
```

Run it from the workspace root with Node.js 26, with a current `sqlite3` first on the `PATH`. On macOS, put Homebrew's first:

```sh
PATH="/opt/homebrew/opt/sqlite/bin:$PATH" node read-while-a-load-writes.ts
```

Output on Linux with `sqlite3` 3.53.3, and on macOS with Homebrew's `sqlite3` 3.54.1:

```
write-ahead log, while it writes: 2 prices
write-ahead log, after it was killed: 2 prices
rollback journal, while it writes: Parse error in 3rd command line argument: database is locked (5)
rollback journal, after it was killed: Parse error in 3rd command line argument: attempt to write a readonly database (8) (a -journal file is left)
```

## What the output shows

With the write-ahead log, the reader reads the two prices during the commit and right after the kill: the killed commit never reached them. With the rollback journal, the large commit spills pages into the file, so it locks readers out. After the kill, a hot `-journal` is left, and a read-only reader cannot roll it back.

## Things to know

- **The `sqlite3` that macOS ships (3.54.0) gives other output.** It reads the two prices in all four lines, so the rollback journal shows no lock. After the last writer closes, it cannot open a WAL file with `-readonly`: "unable to open database file (14)".
- **A reader that cannot write the folder has one more case.** After the last writer closes, it cannot open a WAL file: [Let a reader that cannot write the folder read the file](./let-a-reader-that-cannot-write-the-folder-read-the-file.md).

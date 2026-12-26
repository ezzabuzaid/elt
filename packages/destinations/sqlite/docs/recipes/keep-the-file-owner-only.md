# Recipe: Keep the file owner-only

**Use case.** The SQLite file holds the rows of each copy and the checkpoints of each copy. Other users of the computer must not read it. The destination sets no file mode: the connection that makes the file gives it the mode of the process's `umask`, such as `0644`, which every user can read. SQLite gives the `-wal` and `-shm` files the mode of the file.

**What you need.** A `SQLiteDestination` and `open` of `@zukhruf/sqlite-open`.

## The steps

1. Before the first open of the file, make it with `openSync(path, 'wx', 0o600)`, and close it. `wx` fails with `EEXIST` when the file is there, so a file keeps the mode that it has.
2. Open the file, and apply the warehouse.
3. Run the pipeline. SQLite makes `-wal` and `-shm` with mode `0600` too.

## The program

The program makes one file with the `umask` and one file owner-only, runs a pass into each, and prints the modes of the file, `-wal` and `-shm`. A connection of the host stays open during the pass, because SQLite deletes `-wal` and `-shm` at the last close.

```ts title="keep-the-file-owner-only.ts"
import { closeSync, mkdirSync, openSync, statSync } from 'node:fs';
import { join } from 'node:path';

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

await using scratch = await new TemporaryFiles().directory('elt-mode-');

for (const ownerOnly of [false, true]) {
  const folder = join(scratch.path, ownerOnly ? 'owner-only' : 'umask');
  mkdirSync(folder);
  const destination = new SQLiteDestination({
    path: join(folder, 'shop.sqlite'),
  });
  // The host makes the file before its first open, with the mode it wants.
  if (ownerOnly) closeSync(openSync(destination.path, 'wx', 0o600));
  {
    using database = open(destination.path);
    warehouse.apply(database, { rows: 'keep' });
  }
  // SQLite deletes -wal and -shm at the last close, so the host reads the
  // modes while a connection of its own is open.
  using reader = open(destination.path, { readOnly: true });
  reader.prepare('SELECT 1 FROM sqlite_schema').get();
  await pass(destination);
  const modes = ['', '-wal', '-shm'].map((suffix) =>
    (statSync(`${destination.path}${suffix}`).mode & 0o777).toString(8),
  );
  console.log(ownerOnly ? 'owner-only:' : 'umask:     ', modes.join(' '));
}
```

Run it from the workspace root with Node.js 26:

```sh
node keep-the-file-owner-only.ts
```

Output with `umask` 022:

```
umask:      644 644 644
owner-only: 600 600 600
```

## Why it works

SQLite makes `-wal` and `-shm` with the mode of the database file, so the mode of the file is the one decision. The host makes the file, so the host decides it, and the destination never changes it ([ADR 0014](../adr/0014-each-connection-opens-the-file-with-a-plain-write-ahead-log.md)).

## Things to know

- **Make the file before any open.** `open` and `warehouse.apply` make a missing file with the `umask`.
- **A later change of mode stays.** The destination never calls `chmod`, so a mode that you set on the file stays, and the next `-wal` and `-shm` take it.

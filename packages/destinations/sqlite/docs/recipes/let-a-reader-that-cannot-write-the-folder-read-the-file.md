# Recipe: Let a reader that cannot write the folder read the file

**Use case.** An agent reads the SQLite file with `sqlite3 -readonly` from a sandbox that cannot write the folder of the file, such as the read-only sandbox of Codex. The file has a write-ahead log (WAL): commits go to the `-wal` file, and the `-shm` file indexes them. Each connection of the destination opens the file with a plain WAL, so SQLite deletes `-wal` and `-shm` when the last connection closes. The next reader must make `-shm` again, and a reader that cannot write the folder fails. The error is "attempt to write a readonly database (8)".

**What you need.** A `SQLiteDestination`, `open` and `PersistentWriteAheadLog` of `@zukhruf/sqlite-open`, and a current `sqlite3`, such as Homebrew's 3.54.1.

## The steps

1. Open a connection to the file with `journal: new PersistentWriteAheadLog()`, and apply the warehouse on it. A persistent WAL keeps `-wal` and `-shm` when its connection closes.
2. Keep that connection open while the pipeline runs.
3. Close it after the pipeline. The connection that closes last decides whether `-wal` and `-shm` stay, so the host's connection decides.

## The program

The program runs one pass with plain connections and one pass inside a host connection with a persistent WAL. After each pass, `sqlite3 -readonly` reads the file in a folder of mode `0555` whose files are `0444`.

```ts title="read-from-a-sandbox.ts"
import { execFileSync } from 'node:child_process';
import { chmodSync, mkdirSync } from 'node:fs';
import { join } from 'node:path';

import { SemaphoreSlim } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { PersistentWriteAheadLog, open } from '@zukhruf/sqlite-open';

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

// The reader: sqlite3 in a sandbox that cannot write the folder or the files.
function readInSandbox(folder: string, path: string): string {
  const files = [path, `${path}-wal`, `${path}-shm`];
  const mode = (file: string, value: number) => {
    try {
      chmodSync(file, value);
    } catch (error) {
      if (!(Error.isError(error) && 'code' in error && error.code === 'ENOENT'))
        throw error;
    }
  };
  for (const file of files) mode(file, 0o444);
  chmodSync(folder, 0o555);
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
  } finally {
    chmodSync(folder, 0o755);
    for (const file of files) mode(file, 0o644);
  }
}

await using scratch = await new TemporaryFiles().directory('elt-sandbox-');

// The problem: every connection opens the file with a plain write-ahead log.
{
  const folder = join(scratch.path, 'plain');
  mkdirSync(folder);
  const destination = new SQLiteDestination({
    path: join(folder, 'shop.sqlite'),
  });
  {
    using database = open(destination.path);
    warehouse.apply(database, { rows: 'keep' });
  }
  await pass(destination);
  console.log('plain:', readInSandbox(folder, destination.path));
}

// The solution: the host holds a connection with a persistent write-ahead
// log through the pass, and closes it last.
{
  const folder = join(scratch.path, 'persistent');
  mkdirSync(folder);
  const destination = new SQLiteDestination({
    path: join(folder, 'shop.sqlite'),
  });
  {
    using database = open(destination.path, {
      journal: new PersistentWriteAheadLog(),
    });
    warehouse.apply(database, { rows: 'keep' });
    await pass(destination);
  }
  console.log('persistent:', readInSandbox(folder, destination.path));
}
```

Run it from the workspace root with Node.js 26, with a current `sqlite3` first on the `PATH`. On macOS, put Homebrew's first:

```sh
PATH="/opt/homebrew/opt/sqlite/bin:$PATH" node read-from-a-sandbox.ts
```

Output on Linux with `sqlite3` 3.53.3, and on macOS with Homebrew's `sqlite3` 3.54.1:

```
plain: Parse error in 3rd command line argument: attempt to write a readonly database (8)
persistent: 2 prices
```

## Why it works

Persistence is a setting of one connection (`SQLITE_FCNTL_PERSIST_WAL`), not of the file. When the last connection to close has it, SQLite keeps `-wal` and `-shm`, so a reader finds them and needs to make nothing. A connection of the destination that closes last without it deletes them again, so the host connection must close after the pipeline.

## Things to know

- **Keep the host connection open for the whole run.** When a pass of the destination closes last, the files go, and the next reader fails until a writer runs again.
- **The `sqlite3` that macOS ships (3.54.0) fails on a plain WAL in any folder.** After the last writer closes, `-readonly` gives "unable to open database file (14)", even in a folder that it can write. It reads the file of the persistent pass. `node:sqlite` with `readOnly: true` reads a plain WAL in a folder that it can write.
- **A reader during a pass needs nothing.** While any connection is open, `-wal` and `-shm` exist, and the reader reads.
- **A persistent `-wal` keeps its largest size.** SQLite empties it at a checkpoint, but it does not make the file smaller.
- **The destination keeps a plain WAL** ([ADR 0014](../adr/0014-each-connection-opens-the-file-with-a-plain-write-ahead-log.md)).

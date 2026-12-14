# Each connection opens the file with a plain write-ahead log

Status on 2026-12-14 (#8222): the decision stands. The first consequence is true on Linux and for a current `sqlite3`, such as Homebrew's 3.54.1 on macOS, which fails with (8). The `sqlite3` that macOS ships in `/usr/bin` (3.54.0) fails with "unable to open database file (14)" after the last writer closes, even in a folder that it can write. `node:sqlite` with `readOnly: true` and Homebrew's `sqlite3` read the file there. While a connection is open, the `-shm` file exists, and both `sqlite3` read.

Status: Accepted 2026-12-12.

Decision-makers: Ezz decided on 2026-12-11 to remove `openDestination` and the persistent write-ahead log, and on 2026-12-12 that the host decides the mode of the file.

Each connection that wrote the SQLite file opened it with `openDestination(path)`. It gave the journal `PersistentWriteAheadLog` of `@zukhruf/sqlite-open`, so the `-wal` and `-shm` files stayed after the last connection closed. Only one reader needed this: `sqlite3 -readonly` in the sandbox of Codex, which cannot write the folder of the file. Context Compiler's CLI now writes Postgres, and agents read it with `psql`. No reader of a SQLite file needs the persistent log now.

`openDestination` also set the mode of the file and of its `-wal` and `-shm` files to `0600` at each open. That changed a mode that the developer chose, and it changed stored state at each open: AGENTS.md calls that a migration.

## Decision

Each connection of the destination that writes the file opens it with `open(path, { timeout: busyTimeout })` of `@zukhruf/sqlite-open`. The journal is `WriteAheadLog`, the default of `open`. SQLite deletes the `-wal` and `-shm` files when the last connection closes.

- **The host decides the mode of the file.** The host makes the file, usually when it applies the warehouse before the first load. The destination never sets a mode. SQLite gives the `-wal` and `-shm` files the mode of the file: a file made `0600` gives `600 600 600`, and a file made `0640` gives `640 640 640`.
- **Hosts open the file with `open(path)` of `@zukhruf/sqlite-open`.** A host applies the warehouse before the first load, and an up-to-date `warehouse.apply` takes no write lock, so the 5 seconds that `open` waits by default are enough. A kind of derived dataset in another package writes while loads commit, so it calls `open(path, { timeout: 30_000 })`, as the keyword index of `@eltjs/vectorizer` does.
- **`busyTimeout` stays in the package.** `src/busy-timeout.ts` holds the 30 seconds that a connection waits for the commit of another. The writers and the readers of the package use it.

## Considered Options

- **Keep `openDestination` with a plain log.** One export that only calls `open` with a timeout gives a host nothing that `@zukhruf/sqlite-open` does not give.
- **Set the mode at each open, as before.** It changes the mode that a developer chose, at each open.
- **Make the file `0600` when the destination makes it.** Every host makes the file first, when it applies the warehouse, so the step never ran for a host. It ran only for the catalog's install and the package's tests, and it had to let six error codes of `openSync` pass through to `open`.

## Consequences

- A reader that cannot write the folder of the file cannot open it after the last writer closes. `node:sqlite` fails with `SQLITE_READONLY_DIRECTORY` (1544) and `sqlite3 -readonly` with "attempt to write a readonly database (8)" on Linux; on macOS the error is "unable to open database file" (14). The host that has such a reader keeps the log itself: [Let a reader that cannot write the folder read the file](../recipes/let-a-reader-that-cannot-write-the-folder-read-the-file.md).
- A host that wants the file owner-only makes it so: [Keep the file owner-only](../recipes/keep-the-file-owner-only.md).
- A host connection that writes the file and gives no timeout waits 5 seconds, the default of `open`, and then fails with "database is locked": [Write the file while a load writes it](../recipes/write-the-file-while-a-load-writes-it.md).

## Confirmation

- `checkpoints.test.ts`: "a data file that its host made owner-only gives its -wal and -shm files its mode, which the destination keeps as it writes" reads `0600` for the file and its `-wal` and `-shm` files while a connection is open; "a data file that its host made readable by others …" reads `0644` for all three.
- The recipes above ran on Linux with Node 26.14.0 and `sqlite3` 3.53.3, and their output blocks are the output of those runs.

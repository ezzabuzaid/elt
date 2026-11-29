import { chmodSync } from 'node:fs';
import type { DatabaseSync } from 'node:sqlite';

import { PersistentWriteAheadLog, open } from '@zukhruf/sqlite-open';

// How long a connection waits for the commit of another connection, in
// milliseconds.
export const busyTimeout = 30_000;

// Opens a connection that writes a SQLite file. Agents read the file with
// sqlite3 -readonly from a folder that they cannot write, so the -wal and
// -shm files must stay after the last close. The last connection that writes
// the file and closes decides this, so every such connection opens here.
// The file keeps the checkpoints of every copy beside its rows, so it and its
// -wal and -shm files are owner-only.
export function openDestination(path: string): DatabaseSync {
  using opened = new DisposableStack();
  const database = opened.use(
    open(path, {
      journal: new PersistentWriteAheadLog(),
      timeout: busyTimeout,
    }),
  );
  // SQLite gives a -wal or -shm file that it makes the mode of the file, but
  // the log persists, so one that an earlier open made keeps its own.
  for (const file of [path, `${path}-wal`, `${path}-shm`])
    try {
      chmodSync(file, 0o600);
    } catch (error) {
      if (!(Error.isError(error) && 'code' in error && error.code === 'ENOENT'))
        throw error;
    }
  opened.move();
  return database;
}

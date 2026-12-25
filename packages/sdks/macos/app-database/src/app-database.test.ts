import assert from 'node:assert/strict';
import { readFileSync, renameSync, writeFileSync } from 'node:fs';
import { chmod, mkdir } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';

import { ChangeWatcher, type Outcome } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import {
  DataVersion,
  UnavailableError as VersionUnavailableError,
} from '@zukhruf/sqlite-data-version';
import { RollbackJournal, open } from '@zukhruf/sqlite-open';
import {
  MissingColumnsError,
  UnavailableError as SnapshotUnavailableError,
} from '@zukhruf/sqlite-snapshot';
import { Client, FullDiskAccess } from '@zukhruf/tcc';

import {
  AppDatabase,
  AppDatabaseVersion,
  Store,
  StoreUnavailableError,
} from './index.ts';

// The remedy that a denied store gives: the Full Disk Access sentence of
// @zukhruf/tcc for the client that macOS charges this test process to.
const fullDiskAccess = new FullDiskAccess().remedy(
  Client.responsibleFor(process.pid),
);

// No test in this file installs a program, so a denial names the program
// generically, as it does for a plain script that uses an SDK.
const store = new Store('The store', {
  missing: 'Open the app once.',
  service: new FullDiskAccess(),
});

function database(): AppDatabase {
  return new AppDatabase(store);
}

function created(path: string): void {
  using db = open(path, { journal: new RollbackJournal() });
  db.exec('CREATE TABLE item (id INTEGER PRIMARY KEY, title TEXT)');
}

// The outcome of each check of version, after the step for that check: a
// Check cannot be built outside a watch, so the version is read through one.
async function checked(
  version: AppDatabaseVersion,
  steps: readonly (() => void)[],
): Promise<Outcome[]> {
  const stop = new AbortController();
  const checks = new ChangeWatcher([version], {
    interval: 5,
    timeout: 1000,
    clock: globalThis,
  }).watch(stop.signal);
  try {
    const outcomes: Outcome[] = [];
    for (const step of steps) {
      step();
      const { value } = await checks.next();
      const outcome = value?.get(version);
      assert.ok(outcome);
      outcomes.push(outcome);
    }
    return outcomes;
  } finally {
    stop.abort();
    await checks.return();
  }
}

test('a snapshot of a store that is not there is the SDK unavailable error, caused by the package one', async () => {
  await using dir = await new TemporaryFiles().directory('app-database-');
  const path = join(dir.path, 'store.sqlite');

  assert.throws(
    () => database().snapshot(path),
    (error: unknown) => {
      assert.ok(error instanceof StoreUnavailableError);
      assert.equal(error.store, store);
      assert.equal(error.path, path);
      assert.ok(error.cause instanceof SnapshotUnavailableError);
      return true;
    },
  );
});

test('a store that is not there says so and gives what makes its app create it, not the grant', async () => {
  await using dir = await new TemporaryFiles().directory('app-database-');
  const path = join(dir.path, 'store.sqlite');

  assert.throws(() => database().snapshot(path), {
    message: `The store at ${path} is not there. Open the app once.`,
  });
  assert.throws(() => database().lastWrite(path), {
    message: `The store at ${path} is not there. Open the app once.`,
  });
});

test(
  'a store that the system keeps from this process says that it cannot be read and gives the grant',
  {
    // chmod denies nothing on Windows, and nothing to root.
    skip: process.platform === 'win32' || process.getuid?.() === 0,
  },
  async () => {
    await using dir = await new TemporaryFiles().directory('app-database-');
    const path = join(dir.path, 'store.sqlite');
    created(path);
    // chmod stands in for a privacy denial of macOS: SQLite reports CANTOPEN
    // (14) for both, and the file is there in both.
    await chmod(path, 0o000);

    try {
      assert.throws(() => database().snapshot(path), {
        message: `The store at ${path} cannot be read. ${fullDiskAccess}`,
      });
    } finally {
      await chmod(path, 0o644);
    }
  },
);

test(
  'a store in a folder that the system keeps from this process says that it cannot be read and gives the grant',
  {
    // chmod denies nothing on Windows, and nothing to root.
    skip: process.platform === 'win32' || process.getuid?.() === 0,
  },
  async () => {
    await using dir = await new TemporaryFiles().directory('app-database-');
    const folder = join(dir.path, 'container');
    await mkdir(folder);
    const path = join(folder, 'store.sqlite');
    created(path);
    // macOS refuses even a look into a folder behind a privacy grant, as a
    // launchd job without the grant found for the folder of Notification
    // Center. The store can be there, so the message keeps the grant.
    await chmod(folder, 0o000);

    try {
      assert.throws(() => database().snapshot(path), {
        message: `The store at ${path} cannot be read. ${fullDiskAccess}`,
      });
    } finally {
      await chmod(folder, 0o755);
    }
  },
);

test('a store that is there says that it is not there when the file that failed inside it is not there', async () => {
  await using dir = await new TemporaryFiles().directory('app-database-');
  const file = join(dir.path, 'store.sqlite');
  // An SDK names the folder of its store while the file that failed is inside
  // it, as Mail names its root for its version file and its index.
  const failures = [
    () => open(file, { readOnly: true }).close(),
    () => readFileSync(file),
  ].map((read) => {
    try {
      read();
    } catch (error) {
      return error;
    }
    return undefined;
  });

  const missing = {
    failed: true,
    message: `The store at ${dir.path} is not there. Open the app once.`,
  };
  assert.deepEqual(
    failures.map((cause) => ({
      failed: Error.isError(cause),
      message: new StoreUnavailableError(store, dir.path, cause).message,
    })),
    [missing, missing],
  );
});

test('a store error says that the store is missing, so a caller need not read its cause', async () => {
  await using dir = await new TemporaryFiles().directory('app-database-');
  const path = join(dir.path, 'store.sqlite');
  // A path through a file, not a folder, is missing too (ENOTDIR).
  const file = join(dir.path, 'file');
  writeFileSync(file, '');
  let throughFile: unknown;
  try {
    readFileSync(join(file, 'store.sqlite'));
  } catch (error) {
    throughFile = error;
  }

  assert.throws(
    () => database().snapshot(path),
    (error: unknown) => {
      assert.ok(error instanceof StoreUnavailableError);
      assert.equal(error.missing, true);
      return true;
    },
  );
  assert.equal(
    new StoreUnavailableError(store, dir.path, throughFile).missing,
    true,
  );
});

test(
  'a store error of a denial says that the store is not missing',
  {
    // chmod denies nothing on Windows, and nothing to root.
    skip: process.platform === 'win32' || process.getuid?.() === 0,
  },
  async () => {
    await using dir = await new TemporaryFiles().directory('app-database-');
    const path = join(dir.path, 'store.sqlite');
    created(path);
    await chmod(path, 0o000);

    try {
      assert.throws(
        () => database().snapshot(path),
        (error: unknown) => {
          assert.ok(error instanceof StoreUnavailableError);
          assert.equal(error.missing, false);
          return true;
        },
      );
    } finally {
      await chmod(path, 0o644);
    }
  },
);

test('a store that lacks a column the reader reads is the package missing-columns error, naming the column', async () => {
  await using dir = await new TemporaryFiles().directory('app-database-');
  const path = join(dir.path, 'store.sqlite');
  created(path);

  assert.throws(
    () => database().snapshot(path, { item: ['id', 'author'] }),
    (error: unknown) => {
      assert.ok(error instanceof MissingColumnsError);
      assert.equal(error.path, path);
      assert.deepEqual(error.missing, ['item.author']);
      return true;
    },
  );
});

test('a store that is not there is a change that does not fail the watch, and the store its owner creates is a change again', async () => {
  await using dir = await new TemporaryFiles().directory('app-database-');
  const path = join(dir.path, 'store.sqlite');
  using version = database().version(path);

  const outcomes = await checked(version, [
    () => {},
    () => {},
    () => created(path),
    () => {},
  ]);

  assert.deepEqual(outcomes, [
    { state: 'changed' },
    { state: 'unchanged' },
    { state: 'changed' },
    { state: 'unchanged' },
  ]);
});

test(
  'a store the owner replaced with a file this process cannot open is a change that does not fail the watch, and a readable store is a change again',
  {
    // chmod denies nothing on Windows, and nothing to root.
    skip: process.platform === 'win32' || process.getuid?.() === 0,
  },
  async () => {
    await using dir = await new TemporaryFiles().directory('app-database-');
    const path = join(dir.path, 'store.sqlite');
    created(path);
    const denied = join(dir.path, 'denied.sqlite');
    created(denied);
    await chmod(denied, 0o000);
    const readable = join(dir.path, 'readable.sqlite');
    created(readable);
    using version = database().version(path);

    const outcomes = await checked(version, [
      () => {},
      () => renameSync(denied, path),
      () => {},
      () => renameSync(readable, path),
      () => {},
    ]);

    assert.deepEqual(outcomes, [
      { state: 'changed' },
      { state: 'changed' },
      { state: 'unchanged' },
      { state: 'changed' },
      { state: 'unchanged' },
    ]);
  },
);

test('a version closes a store whose first read fails, and an open store that becomes unavailable, and the next read opens it again', async () => {
  // SQLite gives no way to fail data_version just after an open, so each open
  // reads a database that DataVersion takes in place of a file. The first
  // fails its second observation, the read of the version. The second is read
  // twice, and then it is one that this process cannot open.
  const failure = new Error('disk I/O error');
  const unavailable = new VersionUnavailableError('store.sqlite', failure);
  let opened = 0;
  let closed = 0;
  const version = new AppDatabaseVersion(() => {
    opened += 1;
    let observations = 0;
    return new DataVersion('store.sqlite', {
      observe: () => {
        observations += 1;
        if (opened === 1 && observations === 2) throw failure;
        if (opened === 2 && observations === 4) throw unavailable;
        return 'observed';
      },
      [Symbol.dispose]: () => {
        closed += 1;
      },
    });
  });

  const closedBefore: number[] = [];
  const step = () => {
    closedBefore.push(closed);
  };
  const outcomes = await checked(version, [step, step, step, step, step]);
  version[Symbol.dispose]();

  assert.deepEqual(outcomes, [
    { state: 'failed', error: failure },
    { state: 'changed' },
    { state: 'unchanged' },
    { state: 'changed' },
    { state: 'changed' },
  ]);
  assert.deepEqual(closedBefore, [0, 1, 1, 1, 2]);
  assert.deepEqual({ opened, closed }, { opened: 3, closed: 3 });
});

test('the last write of a store that is not there is the SDK unavailable error', async () => {
  await using dir = await new TemporaryFiles().directory('app-database-');
  const path = join(dir.path, 'store.sqlite');

  assert.throws(
    () => database().lastWrite(path),
    (error: unknown) => {
      assert.ok(error instanceof StoreUnavailableError);
      assert.equal(error.store, store);
      assert.equal(error.path, path);
      assert.ok(error.cause instanceof VersionUnavailableError);
      return true;
    },
  );
});

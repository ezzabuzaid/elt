import assert from 'node:assert/strict';
import { AsyncLocalStorage, createHook } from 'node:async_hooks';
import { subscribe } from 'node:diagnostics_channel';
import { chmod, mkdir, utimes, writeFile } from 'node:fs/promises';
import { constants } from 'node:os';
import { join } from 'node:path';

import { ChangeWatcher } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { test } from '@zukhruf/parameterized-test';
import { Command } from '@zukhruf/process';
import { RollbackJournal, open } from '@zukhruf/sqlite-open';
import { MissingColumnsError } from '@zukhruf/sqlite-snapshot';
import { Client, FullDiskAccess } from '@zukhruf/tcc';

import { MailStore, StoreUnavailableError } from './index.ts';

// The remedy that a denied store gives: the Full Disk Access sentence of
// @zukhruf/tcc for the client that macOS charges this test process to.
const fullDiskAccess = new FullDiskAccess().remedy(
  Client.responsibleFor(process.pid),
);

// The handles of the fs.watch watches that a test's own code opens. The tests
// of a file run at the same time (@zukhruf/nx ADR 0026), so a handle belongs
// to the test in whose async context its watch opens.
const watchesOfTest = new AsyncLocalStorage<Set<object>>();
createHook({
  init(_asyncId, type, _triggerAsyncId, resource) {
    if (type === 'FSEVENTWRAP') watchesOfTest.getStore()?.add(resource);
  },
}).enable();

// The processes that a test's own code starts, counted through Node's
// child_process channel, which a spawn publishes in the async context of its
// caller. The tests of a file run at the same time, so a process belongs to
// the test in whose context it starts.
const processesOfTest = new AsyncLocalStorage<{ started: number }>();
subscribe('child_process', () => {
  const processes = processesOfTest.getStore();
  if (processes) processes.started += 1;
});

test('a store whose version file did not change reads its version folder without starting a process, check after check', async () => {
  await using dir = await new TemporaryFiles().directory('mail-store-');
  await writeFile(
    join(dir.path, 'PersistenceInfo.plist'),
    '<?xml version="1.0" encoding="UTF-8"?><plist version="1.0"><dict><key>LastUsedVersionDirectoryName</key><string>V10</string></dict></plist>',
  );
  await mkdir(join(dir.path, 'V10/MailData'), { recursive: true });
  open(join(dir.path, 'V10/MailData/Envelope Index'), {
    journal: new RollbackJournal(),
  }).close();
  const store = new MailStore(dir.path);
  await store.lastWrite();
  const processes = { started: 0 };

  await processesOfTest.run(processes, async () => {
    for (let check = 0; check < 5; check += 1) await store.lastWrite();
  });

  assert.equal(processes.started, 0);
});

test('a store whose version file names a new version folder is read there at the next check', async () => {
  await using dir = await new TemporaryFiles().directory('mail-store-');
  const versionFile = join(dir.path, 'PersistenceInfo.plist');
  for (const [version, written] of [
    ['V10', 1_800_000_300],
    ['V11', 1_800_000_900],
  ] as const) {
    await mkdir(join(dir.path, version, 'MailData'), { recursive: true });
    const index = join(dir.path, version, 'MailData/Envelope Index');
    open(index, { journal: new RollbackJournal() }).close();
    await utimes(index, written, written);
  }
  await writeFile(
    versionFile,
    '<?xml version="1.0" encoding="UTF-8"?><plist version="1.0"><dict><key>LastUsedVersionDirectoryName</key><string>V10</string></dict></plist>',
  );
  const store = new MailStore(dir.path);
  assert.equal((await store.lastWrite()).getTime(), 1_800_000_300_000);

  // Mail upgrades its store: it moves to V11 and keeps V10 on disk.
  await writeFile(
    versionFile,
    '<?xml version="1.0" encoding="UTF-8"?><plist version="1.0"><dict><key>LastUsedVersionDirectoryName</key><string>V11</string></dict></plist>',
  );
  const written = await store.lastWrite();

  assert.equal(written.getTime(), 1_800_000_900_000);
});

test('the store was last written when the index of its current version folder was, not an older folder', async () => {
  await using dir = await new TemporaryFiles().directory('mail-store-');
  await writeFile(
    join(dir.path, 'PersistenceInfo.plist'),
    '<?xml version="1.0" encoding="UTF-8"?><plist version="1.0"><dict><key>LastUsedVersionDirectoryName</key><string>V10</string></dict></plist>',
  );
  for (const [version, written] of [
    ['V9', 1_800_000_900],
    ['V10', 1_800_000_300],
  ] as const) {
    await mkdir(join(dir.path, version, 'MailData'), { recursive: true });
    const index = join(dir.path, version, 'MailData/Envelope Index');
    open(index, { journal: new RollbackJournal() }).close();
    // Mail and its daemon write the index; a reader only reads it later.
    await utimes(index, written + 100_000, written);
  }

  const written = await new MailStore(dir.path).lastWrite();

  assert.equal(written.getTime(), 1_800_000_300_000);
});

test('a store whose index is missing is unavailable, not a time', async () => {
  await using dir = await new TemporaryFiles().directory('mail-store-');
  await writeFile(
    join(dir.path, 'PersistenceInfo.plist'),
    '<?xml version="1.0" encoding="UTF-8"?><plist version="1.0"><dict><key>LastUsedVersionDirectoryName</key><string>V10</string></dict></plist>',
  );

  await assert.rejects(
    new MailStore(dir.path).lastWrite(),
    StoreUnavailableError,
  );
  await assert.rejects(new MailStore(dir.path).lastWrite(), {
    message: `Mail's store at ${join(dir.path, 'V10/MailData/Envelope Index')} is not there.`,
  });
  await assert.rejects(new MailStore(dir.path).open(), {
    name: 'StoreUnavailableError',
    message: `Mail's store at ${dir.path} is not there.`,
  });
});

test('a store whose version file is not there says so and names no grant, when it opens and for its last write', async () => {
  await using dir = await new TemporaryFiles().directory('mail-store-');
  const unavailable = {
    name: 'StoreUnavailableError',
    message: `Mail's store at ${dir.path} is not there.`,
  };

  await assert.rejects(new MailStore(dir.path).open(), unavailable);
  await assert.rejects(new MailStore(dir.path).lastWrite(), unavailable);
});

test('a store reached through a file says that it is not there and names no grant', async () => {
  await using dir = await new TemporaryFiles().directory('mail-store-');
  await writeFile(join(dir.path, 'Library'), '');
  // A path through a file fails with ENOTDIR: a folder on it is not there.
  const root = join(dir.path, 'Library/Mail');

  await assert.rejects(new MailStore(root).open(), {
    name: 'StoreUnavailableError',
    message: `Mail's store at ${root} is not there.`,
  });
});

void test.each(
  [
    { name: 'open', read: (store: MailStore) => store.open() },
    { name: 'lastWrite', read: (store: MailStore) => store.lastWrite() },
  ],
  ({ name, read }) =>
    test(`a store with a folder where its version file belongs fails with the file system error itself, not as unavailable: ${name}`, async () => {
      await using dir = await new TemporaryFiles().directory('mail-store-');
      await mkdir(join(dir.path, 'PersistenceInfo.plist'));
      const store = new MailStore(dir.path);

      await assert.rejects(read(store), (error: unknown) => {
        assert.ok(!(error instanceof StoreUnavailableError));
        assert.ok(Error.isError(error));
        assert.ok('code' in error);
        assert.equal(error.code, 'EISDIR');
        return true;
      });
    }),
);

test(
  'a store whose version file or index the system keeps from this process says that it cannot be read and names the grant',
  {
    // chmod denies nothing on Windows, and nothing to root.
    skip: process.platform === 'win32' || process.getuid?.() === 0,
  },
  async () => {
    await using dir = await new TemporaryFiles().directory('mail-store-');
    const version = join(dir.path, 'PersistenceInfo.plist');
    await writeFile(
      version,
      '<?xml version="1.0" encoding="UTF-8"?><plist version="1.0"><dict><key>LastUsedVersionDirectoryName</key><string>V10</string></dict></plist>',
    );
    await mkdir(join(dir.path, 'V10/MailData'), { recursive: true });
    const index = join(dir.path, 'V10/MailData/Envelope Index');
    open(index, { journal: new RollbackJournal() }).close();
    const grant = `cannot be read. ${fullDiskAccess}`;
    const store = new MailStore(dir.path);

    // chmod stands in for a privacy denial of macOS: the file is there in
    // both.
    await chmod(index, 0o000);
    try {
      // A last write is a stat of the index, which a file mode does not
      // refuse.
      await assert.rejects(store.open(), {
        message: `Mail's store at ${dir.path} ${grant}`,
      });
    } finally {
      await chmod(index, 0o644);
    }
    await chmod(version, 0o000);
    try {
      await assert.rejects(store.open(), {
        message: `Mail's store at ${dir.path} ${grant}`,
      });
      await assert.rejects(store.lastWrite(), {
        message: `Mail's store at ${dir.path} ${grant}`,
      });
    } finally {
      await chmod(version, 0o644);
    }
  },
);

test('a version that its watch stops during its first read leaves no watch of the store open', async (t) => {
  await using dir = await new TemporaryFiles().directory('mail-store-');
  await writeFile(
    join(dir.path, 'PersistenceInfo.plist'),
    '<?xml version="1.0" encoding="UTF-8"?><plist version="1.0"><dict><key>LastUsedVersionDirectoryName</key><string>V10</string></dict></plist>',
  );
  await mkdir(join(dir.path, 'V10/MailData'), { recursive: true });
  open(join(dir.path, 'V10/MailData/Envelope Index'), {
    journal: new RollbackJournal(),
  }).close();

  // The first check reads the version file, and the watch stops meanwhile:
  // it abandons the read and disposes the version, as a pipeline does. The
  // process ends by itself only when no watch of the store stays open.
  const script = `
    const { ChangeWatcher } = await import(${JSON.stringify(import.meta.resolve('@zukhruf/async'))});
    const { MailStore } = await import(${JSON.stringify(import.meta.resolve('./index.ts'))});
    const version = new MailStore(${JSON.stringify(dir.path)}).version();
    const controller = new AbortController();
    const first = new ChangeWatcher([version], {
      interval: 1000,
      timeout: 1000,
      clock: globalThis,
    }).watch(controller.signal).next();
    controller.abort();
    version[Symbol.dispose]();
    await first;
  `;
  const run = await new Command(
    process.execPath,
    ['--no-warnings', '--input-type=module', '--eval', script],
    { env: process.env, clock: globalThis },
  ).run({ signal: t.signal });
  assert.equal(run.exitCode, 0, run.stderr);
});

test('a version whose watch of the store fails rejects the next read with the error, and the read after it watches the store again', async () => {
  await using dir = await new TemporaryFiles().directory('mail-store-');
  await writeFile(
    join(dir.path, 'PersistenceInfo.plist'),
    '<?xml version="1.0" encoding="UTF-8"?><plist version="1.0"><dict><key>LastUsedVersionDirectoryName</key><string>V10</string></dict></plist>',
  );
  await mkdir(join(dir.path, 'V10/MailData'), { recursive: true });
  open(join(dir.path, 'V10/MailData/Envelope Index'), {
    journal: new RollbackJournal(),
  }).close();
  const watches = new Set<object>();
  watchesOfTest.enterWith(watches);
  using version = new MailStore(dir.path).version();
  const controller = new AbortController();
  const checks = new ChangeWatcher([version], {
    interval: 50,
    timeout: 1000,
    clock: globalThis,
  }).watch(controller.signal);
  try {
    const outcome = async () => {
      const { value } = await checks.next();
      assert.ok(value);
      return value.get(version);
    };
    assert.deepEqual(await outcome(), { state: 'changed' });

    // FSEvents fails a watch only when the process's one FSEvents stream
    // passes 4096 paths, a refusal of the machine-wide fseventsd whose
    // restarts stalled this process and every other watch of the Mac for
    // minutes (#7130); a removed, renamed, unmounted or unreadable store
    // fails no watch (a9dd7ccc). So the test reports the errno that libuv's
    // FSEvents thread reports then, through the callback of the store's own
    // watch handle, and Node closes the watch and emits its error.
    const [watch] = watches;
    assert.strictEqual(watches.size, 1);
    assert.ok(watch);
    assert.ok('onchange' in watch);
    assert.ok(watch.onchange instanceof Function);
    Reflect.apply(watch.onchange, watch, [
      -constants.errno.EMFILE,
      'change',
      null,
    ]);

    const failed = await outcome();
    assert.strictEqual(failed?.state, 'failed');
    assert.ok(Error.isError(failed.error));
    assert.equal(failed.error.message, 'EMFILE: too many open files, watch');
    assert.notEqual((await outcome())?.state, 'failed');
    // fs.watch starts its FSEvents stream on libuv's FSEvents thread and says
    // nothing when it runs, so a write right after the read can land before
    // the stream does. Each check writes again, until the store's new watch
    // sees one or the writes run out.
    let later;
    for (let writes = 0; writes < 40; writes += 1) {
      await writeFile(join(dir.path, 'V10/MailData/attachment'), 'downloaded');
      later = await outcome();
      if (later?.state !== 'unchanged') break;
    }
    assert.deepEqual(later, { state: 'changed' });
  } finally {
    controller.abort();
    await checks.return();
  }
});

test('an index without a column the reader needs fails with MissingColumnsError naming each missing table.column', async () => {
  await using dir = await new TemporaryFiles().directory('mail-store-');
  await writeFile(
    join(dir.path, 'PersistenceInfo.plist'),
    '<?xml version="1.0" encoding="UTF-8"?><plist version="1.0"><dict><key>LastUsedVersionDirectoryName</key><string>V10</string></dict></plist>',
  );
  await mkdir(join(dir.path, 'V10/MailData'), { recursive: true });
  const index = join(dir.path, 'V10/MailData/Envelope Index');
  // An index from a Mail whose messages table lacks columns this reader
  // loads and whose other tables are missing entirely.
  using app = open(index, { journal: new RollbackJournal() });
  app.exec(
    'CREATE TABLE messages (ROWID INTEGER PRIMARY KEY, message_id INTEGER, subject INTEGER)',
  );

  await assert.rejects(new MailStore(dir.path).open(), (error: unknown) => {
    assert.ok(error instanceof MissingColumnsError);
    assert.equal(error.name, 'MissingColumnsError');
    assert.equal(error.path, index);
    assert.ok(
      error.message.startsWith(
        `The database at ${JSON.stringify(index)} lacks the columns messages.global_message_id, messages.remote_id, `,
      ),
    );
    assert.match(error.message, /\bmailboxes\.url\b/);
    assert.match(error.message, /\bserver_labels\.label\b/);
    assert.match(error.message, /\bevents\.is_response_requested: /);
    assert.doesNotMatch(
      error.message,
      /[ (]messages\.(ROWID|message_id|subject)\b/,
    );
    return true;
  });
});
